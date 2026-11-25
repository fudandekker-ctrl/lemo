#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/physical.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "query_internal.hpp"
#include "fixed_source.hpp"
#include "row_domains.hpp"
#include "cte_scopes.hpp"
#include "evaluation_demand.hpp"
#include "region_copy.hpp"
#include "window_limit.hpp"
#include "physical_builder.hpp"
#include "physical_closed.hpp"
#include "physical_window.hpp"
#include <duckdb/storage/statistics/numeric_stats.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/function/scalar/compressed_materialization_utils.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <lemo/native_planning/state.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/optimizer/optimizer.hpp>
#include <duckdb/optimizer/aggregate_rewrite_helper.hpp>
#include <duckdb/optimizer/multi_stage_aggregate_rewriter.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
namespace {
namespace d = duckdb;
bool native_scalar_input(const d::LogicalOperator &op) {
    using K = d::LogicalOperatorType;
    switch (op.type) {
    case K::LOGICAL_DUMMY_SCAN:
    case K::LOGICAL_EMPTY_RESULT:
        return true;
    case K::LOGICAL_AGGREGATE_AND_GROUP_BY: {
        const auto &aggregate = op.Cast<d::LogicalAggregate>();
        return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
    }
    case K::LOGICAL_LIMIT: {
        const auto &limit = op.Cast<d::LogicalLimit>();
        if (limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
            limit.limit_val.GetConstantValue() <= 1) return true;
        break;
    }
    default:
        break;
    }
    return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_LIMIT) &&
        op.children.size() == 1 && native_scalar_input(*op.children.front());
}
namespace p = physical;
#include "independent_grouping.inc"
using namespace native_physical;
template <class Id> Id allocate_id(uint64_t &next) {
    require(next && next < std::numeric_limits<uint64_t>::max(), "physical identity exhausted");
    return Id(next++);
}
} // namespace

struct NativePlanningSession::Impl {
    struct Region {
        NativeRegionInfo info;
        NativeLogicalPlan plan;
        p::PhysicalNodePtr frozen_node = {};
    };
    // Compiler-owned, typed Task body. Wire adapters are never composed.
    struct TaskProgram {
        NativeLogicalPlan body;
        std::vector<NativeTaskSource> sources;
        Schema output_schema;
        bool hash_lineage = false, complete_aggregate = false, single_domain = false, ordered_distinct = false;
        bool nested_loop = false, partitioned_subquery = false, local_pipeline = false, local_sort_lineage = false, seeded_generator = false;
        bool window_group_limit = false, composite_window_keys = false, composite_distinct_keys = false, composite_set_keys = false;
        bool partial_groups = false, composite_join_keys = false, aggregate_lineage = false, window_lineage = false, composite_aggregate_lineage = false, dedup_lineage = false;
        std::optional<NativeBroadcastJoin> broadcast;
        std::optional<NativeRangeContract> range;
        std::optional<NativeOffsetContract> offset;
        std::optional<NativeRankContract> rank;
        std::optional<NativeTopNRole> topn;
        bool partition_pairs = false;
        uint32_t probe = 0;
        std::vector<uint32_t> builds;
    };

    d::LogicalType computational_type(const p::PhysicalColumn &column) const {
        if (column.role != p::ValueRole::AggregateState && column.role != p::ValueRole::NativeValue && !column.comparison.decoded_type)
            return column.type;
        const auto cached = computational_types.find(column.value);
        const auto prove = [&](const d::LogicalType &type) {
            if (column.role == p::ValueRole::AggregateState) return type;
            require(column.comparison.domain == comparison(type).domain &&
                (!column.comparison.decoded_type || column.comparison.decoded_type->EqualsIncludingCollation(type)) &&
                (column.role == boundary_role(type) || column.role == p::ValueRole::BoundsMetadata),
                "private value computational type proof differs for " + column.name + ": " + type.ToString());
            return type;
        };
        if (cached != computational_types.end()) return prove(cached->second);
        std::optional<d::LogicalType> result;
        for (const auto &entry : regions) {
            const auto &region = entry.second;
            for (const auto &binding : region.info.bindings) {
                if (binding.direction != NativeBindingDirection::Output || binding.value.value != column.value) continue;
                const auto &type = region.plan.types.at(binding.ordinal);
                require(native_value_codec_type(type), "private value lost its computational type");
                require(!result || result->EqualsIncludingCollation(type), "ValueId has conflicting computational types");
                result = type;
            }
        }
        require(bool(result), "private value has no frozen computational type");
        return prove(*result);
    }

    d::shared_ptr<const d::ScalarFunction> bigint_add_definition;
    d::shared_ptr<const d::ScalarFunction> count_finalizer;

    bool builtin_bigint_add(const d::Expression &expression) const {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
            expression.GetReturnType() != d::LogicalType::BIGINT) return false;
        const auto &call = expression.Cast<d::BoundFunctionExpression>();
        // DuckDB can replace the execution callback during statistics propagation.
        if (!bigint_add_definition || call.Function().GetDefinition() != bigint_add_definition ||
            call.GetChildren().size() != 2)
            return false;
        for (const auto &child : call.GetChildren())
            if (child->GetReturnType() != d::LogicalType::BIGINT) return false;
        return true;
    }

    std::shared_ptr<const TaskComputationBase> materialize(std::unique_ptr<TaskProgram> program, d::Connection &encoding) {
        // The task-local body is owned by this one encoding attempt. Retain the
        // frozen region template, but do not clone this disposable plan again.
        auto body = std::move(program->body);
        // Computation payloads retain native types. Shuffle owns column storage;
        // never inject scalar codecs into this plan.
        // encode() already registered the fragment-local sources on this
        // connection before rebinding. Keep that same source authority through
        // serialization instead of creating and registering a second context.

        body.types = body.root->types;
        NativeFragment fragment;
        if(program->rank) fragment=serialize_native_rank_fragment(encoding,body,*program->rank);
        else if(program->offset) fragment=serialize_native_offset_fragment(encoding,body,*program->offset);
        else if (program->range) fragment = serialize_native_range_fragment(encoding, body, *program->range);
        else if (program->partial_groups) fragment = serialize_native_partial_groups_fragment(encoding, body);
        else if(program->composite_set_keys) fragment=serialize_native_composite_set_fragment(encoding,body);
        else if(program->composite_distinct_keys && !program->ordered_distinct) fragment=serialize_native_composite_distinct_fragment(encoding,body);
        else if(program->composite_window_keys) fragment=serialize_native_composite_window_fragment(encoding,body);
        else if (program->window_group_limit) fragment = serialize_native_window_group_limit_fragment(encoding, body);
        else if (program->seeded_generator) fragment = serialize_native_seeded_generator_fragment(encoding,body);
        else if (program->local_sort_lineage) fragment = serialize_native_local_sort_lineage_fragment(encoding, body);
        else if (program->local_pipeline) fragment = serialize_native_local_pipeline_fragment(encoding, body);
        else if (program->topn) fragment = serialize_native_topn_fragment(encoding, body, *program->topn);
        else if(program->partitioned_subquery) fragment=serialize_native_partitioned_subquery_fragment(encoding,body,program->probe,program->builds);
        else if (!program->builds.empty()) fragment = serialize_native_map_fragment(encoding, body, program->probe, program->builds);
        else if (program->composite_join_keys) fragment = serialize_native_composite_join_fragment(encoding,body,program->broadcast,program->hash_lineage);
        else if (program->broadcast) fragment = program->nested_loop ?
            serialize_native_partitioned_nested_loop_fragment(encoding, body, *program->broadcast) :
            serialize_native_broadcast_fragment(encoding, body, *program->broadcast, program->hash_lineage);
        else if (program->ordered_distinct) fragment = serialize_native_ordered_distinct_fragment(encoding, body,program->composite_distinct_keys);
        else if (program->hash_lineage) fragment = serialize_native_hash_lineage_fragment(encoding, body);
        else if (program->complete_aggregate) fragment = serialize_native_complete_aggregate_fragment(encoding, body);
        else fragment = serialize_native_fragment(encoding, body);
        if(program->aggregate_lineage) attach_native_aggregate_lineage(fragment,body,program->composite_aggregate_lineage);
        if(program->window_lineage) attach_native_window_lineage(fragment,body);
        if(program->dedup_lineage) attach_native_dedup_lineage(fragment,body);
        if (program->single_domain) fragment.partitioning = NativePartitionContract{};
        if(program->partition_pairs) fragment.partition_pairs=true;
        return finalize_native_task_fragment(fragment, std::move(program->sources), std::move(program->output_schema));
    }
    native_physical::WindowLimitSelections window_limits;
    p::WindowGroupLimitSelector window_group_limit_selector;
    void select_window_limits(d::LogicalOperator &op) {
        window_limits = native_physical::select_window_limits(op, window_group_limit_selector, &Impl::same_window_spec);
    }
    p::OutputRef window_candidates(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                                  const std::vector<uint32_t> &path, const native_physical::WindowLimitCandidate &candidate) {
        native_physical::WindowBuildContext context{*connection,
            [this] { return allocate_id<p::ValueId>(next_value); },
            [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, p::Columns columns, p::DraftPhysicalPlan &draft) {
                return describe(op, parents, std::move(columns), draft);
            },
            [this](d::LogicalOperator &op, const p::NodeDescription &description, const std::vector<uint32_t> &path) {
                cut_region(op, description, path);
            },
            [this](p::RegionRef ref, const std::function<void(NativeRegionInfo &, NativeLogicalPlan &)> &edit) {
                auto &region = regions.at(ref.region);
                require(ref.session == session && !region.frozen_node, "cannot edit a foreign or frozen native Region");
                edit(region.info, region.plan);
            },
            [this](const p::PhysicalNode &node) { freeze_computation(node); },
            [this](const d::Expression &expression, d::LogicalOperator &child, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
                return value_ref(expression, child, parent, draft);
            }};
        return native_physical::build_window_candidates(context, op, parent, draft, path, candidate);
    }
    p::PlanIdentity identity{p::PlanId(compilation_identity()), 0};
    p::SessionId session{compilation_identity()};
    // Destruction order: regions/logical plan, connection, then database.
    std::shared_ptr<NativePlanningRuntime> runtime;
    d::DuckDB *database = nullptr;
    std::unique_ptr<d::Connection> connection;
    NativeLogicalPlan logical;
    std::map<p::RegionId, Region> regions;
    std::map<p::ValueId, d::LogicalType> computational_types;
    std::map<p::NodeId, p::PhysicalNodePtr> shared_snapshots;
    std::map<uint32_t, NativeTaskSource> proxies;
    std::map<uint32_t, TableDefinition> fixed_sources;
    std::vector<NativePhysicalSource> source_bindings;
    uint64_t next_region = 1, next_node = 1, next_dataset = 1, next_value = 1, next_source = 1;
    uint32_t next_proxy = 1;
    mutable std::mutex copy_mutex;
    std::unique_ptr<native_physical::ClosedRegionBuilder> closed_regions_;
    std::unique_ptr<native_physical::SharedRegionBuilder> shared_regions_;
    uint32_t buckets = 2;
    bool range_sort = false;
    bool distributed_topn = true;
    bool state_aggregates = true;
    bool global_windows = true;
    bool independent_grouping_sets = true;
    bool closed_input_pushdown = true;
    std::optional<NativeQueryBlock> closed_grouping;
    d::vector<d::ColumnBinding> closed_grouping_outputs;
    bool building_closed_grouping = false;
    detail::RowWitnesses row_witnesses;
    std::set<const d::LogicalOperator *> order_stops;
    std::map<p::OutputRef, p::SortKeys> semantic_order;
    native_query_detail::EvaluationDemands evaluation;
    std::set<p::NodeId> finite_global_windows;
    std::set<const d::LogicalOperator *> separable_scalar_ancestors;
    std::set<const d::LogicalOperator *> complete_scalar_guards;
    std::vector<std::pair<const d::LogicalOperator *,const d::LogicalOperator *>> native_inline_dependencies;
    std::map<const d::LogicalOperator *,p::OutputRef> built_outputs;
    std::set<p::OutputRef> scalar_outputs;
    bool scalar_boundary_separation = true;
    NativeJoinConstruction join_construction;
    std::map<p::NodeId, p::BroadcastSelection> join_choices;

    std::optional<NativeLogicalPlan> build_logical_plan(const NativeQuery &, const TableCatalog &,
                                                       const PhysicalBuildOptions &);
    p::DraftPhysicalPlan build_physical_plan(NativeLogicalPlan, const Schema &, std::optional<NativeQueryBlock>);

    explicit Impl(const PhysicalBuildOptions &options, const NativeJoinConstruction &joins) : buckets(options.buckets), range_sort(options.range_sort), state_aggregates(options.state_aggregates), global_windows(options.global_windows) {
        scalar_boundary_separation = options.scalar_boundary_separation;
        window_group_limit_selector = options.window_group_limit_selector;
        join_construction = joins;
        require(buckets > 0 && buckets <= 4096, "invalid physical build bucket count");
        const auto closed_input = options.optimizer.rules.find(NativeOptimizerRule::ClosedInputPushdown);
        closed_input_pushdown = closed_input == options.optimizer.rules.end() || closed_input->second;
        const auto topn = options.optimizer.rules.find(NativeOptimizerRule::DistributedTopN);
        distributed_topn = topn == options.optimizer.rules.end() || topn->second;
        const auto grouping = options.optimizer.rules.find(NativeOptimizerRule::DistributedGroupingSets);
        independent_grouping_sets = grouping == options.optimizer.rules.end() || grouping->second;
        runtime = options.runtime ? options.runtime : std::make_shared<NativePlanningRuntime>(options.optimizer);
        runtime->require_options(options.optimizer);
        database = &runtime->database();
        connection = std::make_unique<d::Connection>(*database);
    }
    void import_source(const NativeTaskSource &source, const TableDefinition &fixed) {
        require(source.port && proxies.emplace(source.port, source).second, "duplicate native source port");
        fixed_sources.emplace(source.port, fixed);
        require(source.port < std::numeric_limits<uint32_t>::max(), "native source port exhausted");
        next_proxy = std::max(next_proxy, source.port + 1);
    }
    p::RegionRef region_id() { return {session, allocate_id<p::RegionId>(next_region)}; }
    p::PhysicalOutput output(p::Columns columns) {
        return {0, allocate_id<p::DatasetId>(next_dataset), std::move(columns)};
    }
    NativeLogicalPlan copy(const NativeLogicalPlan &plan) const {
        require(bool(plan.root), "missing native logical plan");
        NativeLogicalPlan result;
        connection->context->RunFunctionInTransaction([&] {
            result.root = plan.root->Copy(*connection->context);
            result.root->ResolveOperatorTypes();
        });
        result.names = plan.names;
        result.types = plan.types;
        return result;
    }
    const Region &get(p::RegionRef ref) const {
        require(ref.session == session && bool(ref.region), "RegionRef belongs to a different native session");
        const auto found = regions.find(ref.region);
        require(found != regions.end(), "unknown native RegionId");
        return found->second;
    }
    void remember(NativeRegionInfo info, NativeLogicalPlan plan,
                  const d::vector<d::ColumnBinding> &logical_bindings) {
        const auto &columns = info.outputs.front().columns;
        const auto bindings = plan.root->GetColumnBindings();
        require(bindings.size() == columns.size() && logical_bindings.size() == columns.size(),
            "native region output binding dimensions");
        for (size_t i = 0; i < columns.size(); ++i) {
            const p::PhysicalValueRef value{{info.node, info.outputs.front().port},
                static_cast<uint32_t>(i), columns[i].value};
            info.bindings.push_back({info.ref, value, bindings[i],
                NativeBindingDirection::Output, info.outputs.front().port, static_cast<uint32_t>(i)});
        }
        const auto id = info.ref.region;
        require(regions.emplace(id, Region{std::move(info), std::move(plan)}).second, "duplicate native region");
    }
    p::OutputRef source(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                        const std::vector<uint32_t> &path) {
        auto &get = op.Cast<d::LogicalGet>();
        if (!get.children.empty() || get.dynamic_filters || get.table_filters.HasFilters())
            unavailable("scan-dependent/dynamic-filter source regions are not connected");
        const auto actual = native_fragment_sources(op);
        require(actual.size() == 1, "Source region must have exactly one registered source proxy");
        const auto port = actual.front().port;
        const auto found = proxies.find(port);
        require(found != proxies.end(), "logical Get references an undeclared source proxy");
        const auto &definition = found->second;
        const auto &fixed = fixed_sources.at(port);
        const auto bindings = op.GetColumnBindings();
        const auto types = op.types;
        require(types.size() == bindings.size(), "Source native output dimensions");
        p::Columns columns;
        std::vector<uint32_t> positions;
        for (size_t i = 0; i < bindings.size(); ++i) {
            const auto &index = get.GetColumnIndex(bindings[i]);
            if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren())
                unavailable("virtual/nested source columns are not connected");
            const auto position = index.GetPrimaryIndex();
            require(position < definition.schema.size(), "native source column outside fixed schema");
            const auto &field = definition.schema[position];
            require(types[i].EqualsIncludingCollation(decode_duckdb_type(field.type)), "native source output type differs from fixed schema");
            auto value = allocate_id<p::ValueId>(next_value);
            for (size_t previous = 0; previous < i; ++previous)
                if (bindings[previous] == bindings[i]) { value = columns[previous].value; break; }
            columns.push_back({value, field.name, types[i], field.nullable,
                p::ValueRole::Business, comparison(op.types[i])});
            positions.push_back(static_cast<uint32_t>(position));
        }
        const auto id = allocate_id<p::NodeId>(next_node);
        const auto source_id = allocate_id<p::SourceId>(next_source);
        const auto ref = region_id();
        p::NodeDescription description{id, {}, {output(columns)}, {ref}, {{}, "native fixed-source occurrence"}};
        p::FixedSource binding;
        binding.id = source_id;
        binding.identity = definition.identity;
        binding.snapshot = fixed.snapshot;
        binding.columns = columns;
        binding.empty = fixed.empty_source;
        binding.parquet_read_schema=fixed.parquet_read_schema;
        binding.ranges = native_query_detail::fixed_source_ranges(fixed, definition.schema);
        draft.add_source(std::move(binding));
        draft.add_node(std::make_unique<p::SourceNode>(description, p::SourceSpec{source_id}));
        p::PhysicalEstimate estimate;
        estimate.origin = "fixed-source";
        if (fixed.statistics) {
            if (fixed.statistics->rows_known) {
                estimate.rows = fixed.statistics->rows;
                estimate.row_upper = fixed.statistics->rows;
            }
            if (fixed.statistics->data_bytes_known) {
                estimate.bytes = fixed.statistics->data_bytes;
                estimate.stored_bytes = fixed.statistics->data_bytes;
            }
        }
        // Source columns may already have been pruned by DuckDB. Scale using
        // the complete physical source schema, not a SQL alias or source count.
        p::Columns full_columns;
        for (size_t position = 0; position < definition.schema.size(); ++position) {
            const auto &field = definition.schema[position];
            p::PhysicalColumn column; column.type = decode_duckdb_type(field.type);
            const auto projected = std::find(positions.begin(), positions.end(), position);
            column.value = projected == positions.end() ? allocate_id<p::ValueId>(next_value) :
                columns[static_cast<size_t>(projected - positions.begin())].value;
            column.nullable = field.nullable;
            column.comparison = comparison(column.type);
            if (fixed.statistics) {
                const auto statistics = fixed.statistics->columns.find(field.id);
                if (statistics != fixed.statistics->columns.end() && statistics->second.type == field.type &&
                    statistics->second.average_width)
                    estimate.average_widths[column.value] = *statistics->second.average_width;
            }
            full_columns.push_back(std::move(column));
        }
        estimate = p::project_physical_estimate(estimate, full_columns, columns, false);
        estimate.origin = "fixed-source/" + estimate.origin;
        log_planning_decision("source_statistics","physical_source_estimate",[&](LogRecord &record) {
            record.field("node_id",id.value).field("source_id",source_id.value)
                .field("source_port",uint64_t(definition.port)).field("estimate_origin",estimate.origin);
            if(estimate.bytes)record.field("bytes",*estimate.bytes);
            else record.field("bytes_unavailable",estimate.bytes_unavailable);
        });
        draft.set_estimate({id, 0}, std::move(estimate));
        source_bindings.push_back({source_id, definition, std::move(positions)});
        NativeLogicalPlan body;
        connection->context->RunFunctionInTransaction([&] {
            body = native_plan(op.Copy(*connection->context), columns);
        });
        NativeRegionInfo info{ref, id, description.outputs, {}, {}};
        remember(std::move(info), std::move(body), bindings);
        return {id, 0};
    }
    void freeze_computation(const p::PhysicalNode &node) {
        if (node.kind() == p::PhysicalNodeKind::SharedBoundary || node.kind() == p::PhysicalNodeKind::SharedRead) {
            require(shared_snapshots.emplace(node.id(),node.with_inputs(node.inputs())).second, "duplicate shared computation snapshot");
            return;
        }
        if (node.kind() != p::PhysicalNodeKind::Sort && node.kind() != p::PhysicalNodeKind::Limit && node.kind() != p::PhysicalNodeKind::TopN &&
            node.kind() != p::PhysicalNodeKind::WindowGroupLimit && node.kind() != p::PhysicalNodeKind::Window && node.kind() != p::PhysicalNodeKind::Distinct &&
            node.kind() != p::PhysicalNodeKind::OrderedDistinct && node.kind() != p::PhysicalNodeKind::SetOperation &&
            node.kind() != p::PhysicalNodeKind::PartitionLocal && node.kind() != p::PhysicalNodeKind::HashPartitionedJoin &&
            node.kind() != p::PhysicalNodeKind::BroadcastJoin && node.kind() != p::PhysicalNodeKind::PartitionedNestedLoopJoin && node.kind() != p::PhysicalNodeKind::SingleJoin &&
            node.kind() != p::PhysicalNodeKind::CompleteAggregate && node.kind() != p::PhysicalNodeKind::Values &&
            node.kind() != p::PhysicalNodeKind::Empty &&
            node.kind() != p::PhysicalNodeKind::Generator && node.kind() != p::PhysicalNodeKind::SingleRegion &&
            node.kind() != p::PhysicalNodeKind::PartialAggregate && node.kind() != p::PhysicalNodeKind::MergeAggregate &&
            node.kind() != p::PhysicalNodeKind::FinalAggregate && node.kind() != p::PhysicalNodeKind::ClosedSubquery &&
            node.kind() != p::PhysicalNodeKind::GlobalRank && node.kind() != p::PhysicalNodeKind::Offset && node.kind() != p::PhysicalNodeKind::RangeBounds && node.kind() != p::PhysicalNodeKind::RangeSummary && node.kind() != p::PhysicalNodeKind::RangeRoute) return;
        require(node.description().regions.size() == 1, "computation snapshot requires one region");
        regions.at(node.description().regions.front().region).frozen_node = node.with_inputs(node.inputs());
    }
    void cut_region(d::LogicalOperator &op, const p::NodeDescription &description,
                    const std::vector<uint32_t> &path) {
        const auto ref = description.regions.front();
        NativeRegionInfo info{ref, description.id, description.outputs, {}, {}};
        for (size_t side = 0; side < description.inputs.size(); ++side) {
            const auto &input = description.inputs[side];
            require(!input.columns.empty(), "zero-width region input is not connected");
            require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "native region port exhausted");
            NativeFragmentSource proxy; proxy.port = next_proxy++;
            proxy.identity = "physical-region-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
            for (size_t i = 0; i < input.columns.size(); ++i) {
                proxy.names.push_back("__physical_input_" + std::to_string(i));
                proxy.types.push_back(op.children.at(side)->types.at(i));
            }
            register_native_fragment_source(*connection, proxy);
            info.inputs.push_back({input.port, input.producer, std::move(proxy)});
        }
        // Relation construction binds its columns and locks ClientContext.
        // Build parsed proxies before entering the transaction's context lock.
        d::vector<d::unique_ptr<d::QueryNode>> proxy_queries;
        for (const auto &input : info.inputs)
            proxy_queries.push_back(connection->TableFunction(native_source_function(input.proxy.port))->GetQueryNode());
        NativeLogicalPlan body;
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(copy_region_node(op, *connection->context));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
            auto copied = std::move(bound.plan);
            require(copied && copied->children.size() == description.inputs.size(), "native region input arity");
            for (size_t side = 0; side < description.inputs.size(); ++side) {
                const auto &input = description.inputs[side];
                const auto before = op.children[side]->GetColumnBindings();
                auto &query = proxy_queries[side];
                auto child_binder = d::Binder::CreateBinder(*connection->context, binder.get());
                auto child = child_binder->Bind(*query); child.plan->ResolveOperatorTypes();
                const auto bindings = child.plan->GetColumnBindings();
                require(before.size() == bindings.size() && bindings.size() == input.columns.size(),
                    "native region boundary binding dimensions");
                d::BindingReplacementGraph replacements;
                for (size_t i = 0; i < before.size(); ++i) {
                    bool repeated = false;
                    for (size_t j = 0; j < i; ++j) repeated |= before[j] == before[i];
                    if (!repeated) replacements.Add(before[i], bindings[i]);
                    info.bindings.push_back({ref, {input.producer, static_cast<uint32_t>(i), input.columns[i].value},
                        bindings[i], NativeBindingDirection::Input, input.port, static_cast<uint32_t>(i)});
                }
                copied->children[side] = std::move(child.plan);
                d::ColumnBindingRewrite::ApplyToChild(copied, side, before, replacements);
            }
            copied->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, copied);
            require(copied->types == op.types, "native region cut changed output types");
            body = native_plan(std::move(copied), description.outputs.front().columns);
        });
        remember(std::move(info), std::move(body), op.GetColumnBindings());
    }
    p::NodeDescription describe(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                p::Columns columns, p::DraftPhysicalPlan &draft) {
        p::NodeDescription description;
        description.id = allocate_id<p::NodeId>(next_node);
        description.outputs = {output(std::move(columns))}; description.regions = {region_id()};
        description.logical.reason = "native " + op.GetName();
        for (size_t side = 0; side < parents.size(); ++side) {
            p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
            input.columns = draft.plan().output(parents[side]).columns;
            for (size_t i = 0; i < input.columns.size(); ++i)
                input.bindings.push_back({static_cast<uint32_t>(i), static_cast<uint32_t>(i), input.columns[i].value});
            description.inputs.push_back(std::move(input));
        }
        const auto bindings=op.GetColumnBindings();
        for (size_t i=0;i<bindings.size();++i)
            if (row_witnesses.count(bindings[i])) description.outputs.front().columns[i].role=p::ValueRole::RowWitness;
        return description;
    }
    p::PhysicalValueRef value_ref(const d::Expression &expression, d::LogicalOperator &child,
                                 p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF)
            unavailable("physical key requires a materialized direct column");
        const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
        if (ref.Depth()) unavailable("correlated physical key");
        const auto bindings = child.GetColumnBindings();
        const auto &columns = draft.plan().output(parent).columns;
        for (size_t i = 0; i < bindings.size(); ++i) if (bindings[i] == ref.Binding())
            return {parent, static_cast<uint32_t>(i), columns.at(i).value};
        throw p::InvalidPhysicalPlan("key outside native child domain");
    }
    p::Columns inherited_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                                 const p::DraftPhysicalPlan &draft) {
        p::Columns columns;
        for (auto binding : op.GetColumnBindings()) {
            const p::PhysicalColumn *found = nullptr;
            for (size_t side = 0; side < parents.size(); ++side) {
                const auto bindings = op.children[side]->GetColumnBindings();
                const auto &source = draft.plan().output(parents[side]).columns;
                for (size_t i = 0; i < bindings.size(); ++i)
                    if (bindings[i] == binding) { require(!found, "ambiguous native output binding"); found = &source.at(i); break; }
            }
            require(found != nullptr, "native output is not inherited"); columns.push_back(*found);
        }
        return columns;
    }
    p::JoinType physical_join_type(d::JoinType type) {
        switch (type) {
        case d::JoinType::INNER: return p::JoinType::Inner;
        case d::JoinType::LEFT: return p::JoinType::Left;
        case d::JoinType::RIGHT: return p::JoinType::Right;
        case d::JoinType::OUTER: return p::JoinType::Full;
        case d::JoinType::SEMI: return p::JoinType::LeftSemi;
        case d::JoinType::ANTI: return p::JoinType::LeftAnti;
        case d::JoinType::RIGHT_SEMI: return p::JoinType::RightSemi;
        case d::JoinType::RIGHT_ANTI: return p::JoinType::RightAnti;
        default: unavailable("Join closure requires ClosedSubquery");
        }
    }
    p::Columns join_columns(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            const p::DraftPhysicalPlan &draft, d::JoinType type) {
        auto columns = inherited_columns(op, parents, draft);
        const auto bindings = op.GetColumnBindings();
        const auto left = op.children[0]->GetColumnBindings();
        const auto right = op.children[1]->GetColumnBindings();
        std::vector<std::pair<d::ColumnBinding, p::ValueId>> extended;
        for (size_t i = 0; i < bindings.size(); ++i) {
            const bool from_left = std::find(left.begin(), left.end(), bindings[i]) != left.end();
            const bool from_right = std::find(right.begin(), right.end(), bindings[i]) != right.end();
            require(from_left != from_right, "Join output has no unique input binding");
            const bool null_extended = (from_left && (type == d::JoinType::RIGHT || type == d::JoinType::OUTER)) ||
                (from_right && (type == d::JoinType::LEFT || type == d::JoinType::OUTER));
            if (!null_extended) continue;
            auto found = std::find_if(extended.begin(), extended.end(),
                [&](const auto &entry) { return entry.first == bindings[i]; });
            if (found == extended.end()) {
                extended.emplace_back(bindings[i], allocate_id<p::ValueId>(next_value));
                found = extended.end() - 1;
            }
            // NULL extension is a new bound value, including when the source
            // column was nullable already. Preserved/semi/anti outputs retain
            // their original value identity and nullability.
            columns[i].value = found->second;
            columns[i].nullable = true;
        }
        return columns;
    }
    p::HashContract hash(const p::PhysicalColumn &column) {
        return {"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {column.type}, {column.comparison}};
    }
    p::SortKeys remap_order(p::SortKeys keys, p::OutputRef target, const p::Columns &columns) {
        for (auto &key : keys) {
            auto found = std::find_if(columns.begin(), columns.end(), [&](const p::PhysicalColumn &column) {
                return column.value == key.value.value;
            });
            if (found == columns.end()) unavailable("hidden order key must be retained through the physical boundary");
            key.value = {target, static_cast<uint32_t>(found - columns.begin()), key.value.value};
        }
        return keys;
    }
    p::JoinInputEstimates join_input_estimates(const p::NodeDescription &node, const p::PhysicalPlan &plan) const {
        p::JoinInputEstimates estimates{};
        for (size_t side = 0; side < estimates.size(); ++side) {
            const auto found = plan.estimates().find(node.inputs.at(side).producer);
            if (found != plan.estimates().end()) estimates[side] = &found->second;
        }
        return estimates;
    }
    p::PhysicalNodePtr build_nested_loop_join(p::NodeDescription description, p::JoinType type,
        p::RegionRef predicate, const p::PhysicalPlan &plan) {
        require(bool(join_construction.non_equi), "non-equi Join requires a planning selector");
        auto choice = join_construction.non_equi(description, type, join_input_estimates(description, plan));
        const auto build = choice.selection.build_port;
        if (choice.record_diagnostic) join_choices.emplace(description.id, std::move(choice.selection));
        return p::make_partitioned_nested_loop_join(std::move(description), type, predicate, build);
    }
    p::OutputRef relational(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
        const auto type = op.type;
        p::Columns columns;
        p::AggregateSpec aggregate_spec;
        if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            auto &aggregate = op.Cast<d::LogicalAggregate>();
            const bool grouping_sets = !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1 ||
                (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size());
            if (!grouping_sets && !aggregate.grouping_sets.empty()) {
                const auto &set = aggregate.grouping_sets.front();
                if (set.size() != aggregate.groups.size()) unavailable("partial grouping set");
                for (size_t i = 0; i < aggregate.groups.size(); ++i)
                    if (!set.count(d::ProjectionIndex(i))) unavailable("nonordinary grouping set");
            }
            for (auto &group : aggregate.groups) {
                auto key = value_ref(*group, *op.children.front(), parents.front(), draft);
                aggregate_spec.groups.push_back(key);
                auto column = draft.plan().output(key.output).columns[key.ordinal];
                if (grouping_sets) column.nullable = true;
                columns.push_back(std::move(column));
            }
            const auto types = boundary_types(op);
            for (size_t i = 0; i < aggregate.expressions.size(); ++i) {
                auto &expression = *aggregate.expressions[i];
                if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
                    unavailable("aggregate expression class");
                const auto nonnull = aggregate_nonnull(expression.Cast<d::BoundAggregateExpression>());
                const auto ordinal = columns.size();
                columns.push_back({allocate_id<p::ValueId>(next_value), "__aggregate_" + std::to_string(i),
                    types.at(ordinal), !nonnull, boundary_role(op.types[ordinal]), comparison(op.types[ordinal])});
            }
            for (size_t i = columns.size(); i < types.size(); ++i)
                columns.push_back({allocate_id<p::ValueId>(next_value), "__grouping_" + std::to_string(i),
                    types[i], false, boundary_role(op.types[i]), comparison(op.types[i])});
            for (size_t i = 0; i < columns.size(); ++i) if (op.types[i].IsAggregateState())
                aggregate_spec.states.push_back({"v2.0.0", native_state_type_identity(op.types[i]),
                    std::string("CSPARK_NATIVE_IO_1:") + native_fragment_build_id, {}, {columns[i]}});
            aggregate_spec.buckets = buckets;
            if (!grouping_sets && !aggregate_spec.groups.empty()) {
                p::HashContract contract{"v2.0.0", "duckdb_hash", "unsigned_hash_modulo", {}, {}};
                for (const auto &key : aggregate_spec.groups) {
                    const auto &native_type = op.children.front()->types[key.ordinal];
                    if (!native_join_hash_type(native_type, true) &&
                        !(native_value_codec_type(native_type) && !native_type.IsAggregateState())) unavailable("group hash type: " + native_type.ToString());
                    const auto &column = draft.plan().output(key.output).columns[key.ordinal];
                    contract.key_types.push_back(column.type);
                    contract.comparisons.push_back(column.comparison);
                }
                aggregate_spec.hash = std::move(contract);
            }
        } else columns = inherited_columns(op, parents, draft);
        auto description = describe(op, parents, std::move(columns), draft);
        const auto ref = description.regions.front(); const p::OutputRef result{description.id, 0};
        p::SortKeys order;
        p::PhysicalNodePtr node;
        if (type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto &join = op.Cast<d::LogicalComparisonJoin>();
            p::JoinSpec spec;
            spec.type = physical_join_type(join.join_type);
            description.outputs.front().columns = join_columns(op, parents, draft, join.join_type);
            spec.predicate = ref; spec.buckets = buckets;
            for (auto &condition : join.conditions) {
                if (!condition.IsComparison() || (condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL &&
                    condition.GetComparisonType() != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)) continue;
                const auto &lhs = condition.GetLHS();
                const auto &rhs = condition.GetRHS();
                if (lhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                    rhs.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                    lhs.GetReturnType() != rhs.GetReturnType() ||
                    !native_join_hash_type(lhs.GetReturnType(), true)) continue;
                auto left = value_ref(lhs, *op.children[0], parents[0], draft);
                auto right = value_ref(rhs, *op.children[1], parents[1], draft);
                spec.keys.push_back({left, right, condition.GetComparisonType() == d::ExpressionType::COMPARE_EQUAL ? p::EqualityMode::Ordinary : p::EqualityMode::NotDistinct});
                const auto &column=draft.plan().output(left.output).columns[left.ordinal];
                if(spec.keys.size()==1) spec.hash=hash(column);
                else { spec.hash.key_types.push_back(column.type); spec.hash.comparisons.push_back(column.comparison); }
            }
            if(spec.keys.empty() && join.join_type==d::JoinType::OUTER && !join.conditions.empty() &&
                // The decomposition depends on complete native predicate evaluation,
                // not on inequality: an equality without an admitted Hash key
                // has the same unmatched-row ownership requirements.
                std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
                !op.HasSideEffects() && !op.HasVolatileExpressions()) return partitioned_full_join(op,parents,draft,path);
            const bool partitioned_non_equi = spec.keys.empty() && !join.conditions.empty() &&
                std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
                (join.join_type==d::JoinType::INNER || join.join_type==d::JoinType::LEFT || join.join_type==d::JoinType::RIGHT ||
                 join.join_type==d::JoinType::SEMI || join.join_type==d::JoinType::ANTI) && !op.HasSideEffects() &&
                // A proven scalar boundary retains its cardinality guard in a
                // separate input. The Join's own predicate was checked by the
                // selector and the fragment will recheck the cut computation.
                (!op.HasVolatileExpressions() || separable_scalar_ancestors.count(&op));
            if (partitioned_non_equi) {
                node = build_nested_loop_join(std::move(description), spec.type, ref, draft.plan());
            } else if (spec.keys.empty()) {
                if (spec.type == p::JoinType::Full)
                    unavailable("FULL JOIN has no safe distributed plan: unsupported comparison domain");
                unavailable("JOIN has no safe distributed plan: unsupported comparison domain");
            } else {
                require(bool(join_construction.equi), "equi Join requires a planning selector");
                auto choice = join_construction.equi(description, spec, join_input_estimates(description, draft.plan()));
                const auto build_port = choice.selection.build_port;
                if (choice.record_diagnostic) join_choices.emplace(description.id, std::move(choice.selection));
                if (build_port) {
                    node = p::make_broadcast_join(std::move(description), std::move(spec), *build_port);
                } else {
                    for (auto &input : description.inputs) input.domain = p::ConsumptionDomain::CoPartitioned;
                    node = std::make_unique<p::HashPartitionedJoinNode>(description, std::move(spec));
                }
            }
        } else if (type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            aggregate_spec.computation = ref;
            auto &aggregate = op.Cast<d::LogicalAggregate>();
            const bool grouped_sets = !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size() > 1 ||
                (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size());
            if (grouped_sets) {
                description.inputs.front().domain = p::ConsumptionDomain::Complete;
                p::GroupingSetsSpec spec; spec.aggregate = std::move(aggregate_spec);
                for (const auto &set : aggregate.grouping_sets) {
                    std::vector<uint32_t> keys; for (auto index : set) keys.push_back(index.GetIndexUnsafe());
                    spec.sets.push_back(std::move(keys));
                }
                // DuckDB's PhysicalHashAggregate expands an implicit ordinary
                // GROUP BY into the full key set before executing GROUPING().
                if (spec.sets.empty()) {
                    spec.sets.emplace_back();
                    for (uint32_t i = 0; i < aggregate.groups.size(); ++i) spec.sets.back().push_back(i);
                }
                for (const auto &function : aggregate.grouping_functions) {
                    std::vector<uint32_t> keys; for (auto index : function) keys.push_back(index.GetIndexUnsafe());
                    spec.grouping_functions.push_back(std::move(keys));
                }
                for (size_t i = 0; i < aggregate.groups.size(); ++i)
                    spec.synthetic_null_outputs.push_back(description.outputs.front().columns[i].value);
                node = std::make_unique<p::GroupingSetsAggregateNode>(description, std::move(spec));
            } else {
                description.inputs.front().domain = aggregate_spec.groups.empty() ?
                    p::ConsumptionDomain::Complete : p::ConsumptionDomain::CoPartitioned;
                node = std::make_unique<p::CompleteAggregateNode>(description, std::move(aggregate_spec));
            }
        } else if (type == d::LogicalOperatorType::LOGICAL_ORDER_BY || type == d::LogicalOperatorType::LOGICAL_TOP_N) {
            const auto &native_order = type == d::LogicalOperatorType::LOGICAL_ORDER_BY ?
                op.Cast<d::LogicalOrder>().orders : op.Cast<d::LogicalTopN>().orders;
            for (const auto &key : native_order) {
                if ((key.type != d::OrderType::ASCENDING && key.type != d::OrderType::DESCENDING) ||
                    (key.null_order != d::OrderByNullType::NULLS_FIRST && key.null_order != d::OrderByNullType::NULLS_LAST))
                    unavailable("unresolved ordering policy");
                auto value = value_ref(*key.expression, *op.children.front(), parents.front(), draft);
                const auto &column = draft.plan().output(value.output).columns[value.ordinal];
                order.push_back({value, key.type == d::OrderType::DESCENDING,
                    key.null_order == d::OrderByNullType::NULLS_FIRST, column.comparison});
            }
            description.inputs.front().domain = p::ConsumptionDomain::Complete;
            if (type == d::LogicalOperatorType::LOGICAL_TOP_N) {
                const auto &top = op.Cast<d::LogicalTopN>();
                p::TopNSpec spec; spec.order = {order, p::OrderScope::Global};
                spec.slice.limit = top.limit; spec.slice.offset = top.offset; spec.slice.required_order = order;
                node = std::make_unique<p::TopNNode>(description, std::move(spec));
            } else node = std::make_unique<p::SortNode>(description, p::OrderSpec{order, p::OrderScope::Global});
        } else if (type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            auto &limit = op.Cast<d::LogicalLimit>();
            if (limit.unpruned_offset.IsValid()) unavailable("scan-pruned offset");
            p::SliceSpec spec;
            auto constant = [&](const d::BoundLimitNode &value) -> std::optional<uint64_t> {
                if (value.Type() == d::LimitNodeType::UNSET) return {};
                if (value.Type() != d::LimitNodeType::CONSTANT_VALUE) unavailable("dynamic/percentage Limit");
                return value.GetConstantValue();
            };
            spec.limit = constant(limit.limit_val); spec.offset = constant(limit.offset_val).value_or(0);
            order = semantic_order[parents.front()]; spec.required_order = order;
            description.inputs.front().domain = p::ConsumptionDomain::Complete;
            node = std::make_unique<p::LimitNode>(description, std::move(spec));
        } else unavailable("unconnected relational constructor");
        semantic_order[result] = remap_order(std::move(order), result, node->outputs().front().columns);
        cut_region(op, node->description(), path);
        if (node->kind() == p::PhysicalNodeKind::CompleteAggregate)
            regions.at(ref.region).info.state_signatures =
                dynamic_cast<const p::CompleteAggregateNode &>(*node).parameters().states;
        if (node->kind() == p::PhysicalNodeKind::PartialAggregate) {
            regions.at(ref.region).info.state_signatures =
                dynamic_cast<const p::PartialAggregateNode &>(*node).parameters().states;
            regions.at(ref.region).info.aggregate_phase = p::PhysicalNodeKind::PartialAggregate;
        }
        freeze_computation(*node);
        if (node->kind() == p::PhysicalNodeKind::GroupingSetsAggregate)
            regions.at(node->description().regions.front().region).info.grouping_sets =
                dynamic_cast<const p::GroupingSetsAggregateNode &>(*node).parameters();
        draft.add_node(std::move(node));
        if (type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            const auto join_type = op.Cast<d::LogicalComparisonJoin>().join_type;
            if (join_type == d::JoinType::INNER) {
                p::PhysicalEstimate estimate;
                bool supported_inputs = true;
                for (const auto &parent : parents) {
                    const auto input = draft.plan().estimates().find(parent);
                    supported_inputs &= input != draft.plan().estimates().end() &&
                        (input->second.rows || input->second.row_upper || input->second.estimated_rows);
                    if (input != draft.plan().estimates().end())
                        estimate.average_widths.insert(input->second.average_widths.begin(),input->second.average_widths.end());
                }
                if (supported_inputs && op.has_estimated_cardinality)
                    estimate = p::with_physical_cardinality(std::move(estimate),op.estimated_cardinality,
                        draft.plan().output(result).columns,"duckdb-2.0.0/optimized-inner-join");
                else estimate.bytes_unavailable = supported_inputs ? "missing-native-cardinality" : "missing-input-cardinality";
                draft.set_estimate(result,std::move(estimate));
            }
            // Spark SizeInBytesOnlyStatsPlanVisitor.visitJoin: Semi/Anti cannot
            // multiply the preserved side. Keep its size estimate, not its exact count.
            if (join_type == d::JoinType::SEMI || join_type == d::JoinType::ANTI ||
                join_type == d::JoinType::RIGHT_SEMI || join_type == d::JoinType::RIGHT_ANTI) {
                const size_t side = join_type == d::JoinType::RIGHT_SEMI || join_type == d::JoinType::RIGHT_ANTI ? 1 : 0;
                const auto estimate = draft.plan().estimates().find(parents[side]);
                if (estimate != draft.plan().estimates().end())
                    draft.set_estimate(result, p::project_physical_estimate(estimate->second,
                        draft.plan().output(parents[side]).columns, draft.plan().output(result).columns, true));
            }
        }
        return result;
    }
    p::OutputRef local(d::LogicalOperator &op, p::OutputRef parent, p::DraftPhysicalPlan &draft,
                       const std::vector<uint32_t> &path) {
        const auto &parent_output = draft.plan().output(parent);
        const auto child_bindings = op.children.front()->GetColumnBindings();
        const auto direct_input_nonnull = [&](const d::Expression &expression) -> std::optional<bool> {
            if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return std::nullopt;
            const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
            if (ref.Depth()) return std::nullopt;
            return !bound_column(child_bindings, ref.Binding(), parent_output.columns).nullable;
        };
        const auto original_bindings = op.GetColumnBindings();
        const auto types = boundary_types(op);
        require(types.size() == original_bindings.size(), "local native output dimensions");
        p::Columns columns;
        for (size_t i = 0; i < types.size(); ++i) {
            const p::PhysicalColumn *inherited = nullptr;
            if (op.type == d::LogicalOperatorType::LOGICAL_FILTER) {
                inherited = &bound_column(child_bindings, original_bindings[i], parent_output.columns);
            } else {
                require(i < op.expressions.size(), "projection output has no expression");
                const auto &expression = *op.expressions[i];
                if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
                    const auto &column = expression.Cast<d::BoundColumnRefExpression>();
                    if (column.Depth()) unavailable("unclosed correlated projection");
                    inherited = &bound_column(child_bindings, column.Binding(), parent_output.columns);
                }
            }
            if (inherited) {
                require(inherited->type == types[i], "direct native reference changes its type");
                columns.push_back(*inherited);
            } else {
                const auto &expression = *op.expressions[i];
                bool nonnull = intrinsic_nonnull(expression);
                if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_OPERATOR &&
                    expression.GetExpressionType() == d::ExpressionType::OPERATOR_COALESCE) {
                    for (const auto &argument : expression.Cast<d::BoundOperatorExpression>().GetChildren()) {
                        if (argument->GetReturnType() != expression.GetReturnType()) continue;
                        if (intrinsic_nonnull(*argument) || direct_input_nonnull(*argument).value_or(false)) {
                            nonnull = true;
                            break;
                        }
                    }
                }
                if (builtin_bigint_add(expression)) {
                    nonnull = true;
                    for (const auto &argument : expression.Cast<d::BoundFunctionExpression>().GetChildren()) {
                        if (!intrinsic_nonnull(*argument) && !direct_input_nonnull(*argument).value_or(false)) {
                            nonnull = false;
                            break;
                        }
                    }
                }
                if (builtin_count_state_finalize(expression, count_finalizer)) {
                    const auto &child = *expression.Cast<d::BoundFunctionExpression>().GetChildren()[0];
                    nonnull = direct_input_nonnull(child).value_or(nonnull);
                }
                if (builtin_integer_narrowing(expression)) {
                    const auto &child = d::BoundCastExpression::Child(expression.Cast<d::BoundFunctionExpression>());
                    nonnull = direct_input_nonnull(child).value_or(nonnull);
                }
                columns.push_back({allocate_id<p::ValueId>(next_value), "__physical_" + std::to_string(i),
                    types[i], !nonnull,
                    boundary_role(op.types[i]), comparison(op.types[i])});
            }
        }
        for (size_t i=0;i<original_bindings.size();++i)
            if (row_witnesses.count(original_bindings[i])) columns[i].role=p::ValueRole::RowWitness;
        auto description = describe(op, {parent}, columns, draft);
        const auto ref = description.regions.front();
        const p::OutputRef result{description.id, 0};
        const auto step = op.type == d::LogicalOperatorType::LOGICAL_FILTER ?
            p::LocalStepKind::Filter : p::LocalStepKind::Project;
        p::LocalRegionSpec spec; spec.steps = {{step, ref}};
        const auto &input_order = semantic_order[parent];
        if (!order_stops.count(&op) && !input_order.empty()) {
            spec.input_order = input_order;
            spec.partitioned_order = true;
            description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
            semantic_order[result] = remap_order(input_order, result, columns);
        } else semantic_order[result] = {};
        auto node = std::make_unique<p::PartitionLocalNode>(description, std::move(spec));
        cut_region(op, description, path); freeze_computation(*node); draft.add_node(std::move(node));
        const auto estimate = draft.plan().estimates().find(parent);
        if (estimate != draft.plan().estimates().end()) {
            auto output_estimate = p::project_physical_estimate(estimate->second,parent_output.columns,
                columns,op.type == d::LogicalOperatorType::LOGICAL_FILTER);
            if (op.type == d::LogicalOperatorType::LOGICAL_FILTER && estimate->second.estimated_rows &&
                op.has_estimated_cardinality)
                output_estimate = p::with_physical_cardinality(std::move(output_estimate),op.estimated_cardinality,
                    columns,"duckdb-2.0.0/optimized-filter");
            draft.set_estimate(result,std::move(output_estimate));
        }
        return result;
    }
    p::OutputRef extended(d::LogicalOperator &op, const std::vector<p::OutputRef> &parents,
                          p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
        const auto type = op.type;
        p::Columns columns;
        if (type == d::LogicalOperatorType::LOGICAL_DISTINCT) columns = inherited_columns(op, parents, draft);
        else if (type == d::LogicalOperatorType::LOGICAL_ANY_JOIN)
            columns = join_columns(op, parents, draft, op.Cast<d::LogicalAnyJoin>().join_type);
        else if (type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT) columns = inherited_columns(op, parents, draft);
        else {
            const auto types = boundary_types(op);
            for (size_t i = 0; i < types.size(); ++i) {
                if (type == d::LogicalOperatorType::LOGICAL_WINDOW && i < op.children[0]->types.size())
                    columns.push_back(draft.plan().output(parents[0]).columns.at(i));
                else {
                    bool nullable = true;
                    if (type == d::LogicalOperatorType::LOGICAL_UNION) {
                        nullable = false;
                        for (const auto parent : parents)
                            nullable = nullable || draft.plan().output(parent).columns.at(i).nullable;
                    }
                    if(type==d::LogicalOperatorType::LOGICAL_EXCEPT || type==d::LogicalOperatorType::LOGICAL_INTERSECT) {
                        const auto left=draft.plan().output(parents.at(0)).columns.at(i).nullable;
                        const auto right=draft.plan().output(parents.at(1)).columns.at(i).nullable;
                        nullable=type==d::LogicalOperatorType::LOGICAL_EXCEPT?left:left && right;
                    }
                    if (type == d::LogicalOperatorType::LOGICAL_GET)
                        nullable = !native_generator_output_nonnull(op, i);
                    if (type == d::LogicalOperatorType::LOGICAL_WINDOW) {
                        const auto index = i - op.children[0]->types.size();
                        const auto &window = op.expressions.at(index)->Cast<d::BoundWindowExpression>();
                        nullable = !window_nonnull(window);
                    }
                    columns.push_back({allocate_id<p::ValueId>(next_value), "__physical_" + std::to_string(i),
                        types[i], nullable, boundary_role(op.types[i]), comparison(op.types[i])});
                }
            }
        }
        auto description = describe(op, parents, std::move(columns), draft);
        for (auto &input : description.inputs) input.domain = p::ConsumptionDomain::Complete;
        const auto ref = description.regions.front();
        const p::OutputRef result{description.id, 0};
        auto key = [&](const d::Expression &expression) {
            return value_ref(expression, *op.children[0], parents[0], draft);
        };
        auto orders = [&](const d::vector<d::BoundOrderByNode> &native) {
            p::SortKeys keys;
            for (const auto &item : native) {
                auto value = key(*item.expression);
                const auto &column = draft.plan().output(value.output).columns[value.ordinal];
                require(item.type == d::OrderType::ASCENDING || item.type == d::OrderType::DESCENDING, "unresolved extended order");
                require(item.null_order == d::OrderByNullType::NULLS_FIRST || item.null_order == d::OrderByNullType::NULLS_LAST, "unresolved extended NULL order");
                keys.push_back({value, item.type == d::OrderType::DESCENDING,
                    item.null_order == d::OrderByNullType::NULLS_FIRST, column.comparison});
            }
            return keys;
        };
        // The first physical key identifies routing; all logical keys remain
        // in the native computation and the physical key list. Reordering this
        // metadata does not reorder output columns or DISTINCT ON selection.
        const auto select_routing_key=[&](p::PhysicalKey &keys,uint32_t ordinal) {
            const auto selected=std::find_if(keys.begin(),keys.end(),[&](const auto &value){
                return value.output==parents.front() && value.ordinal==ordinal;
            });
            require(selected!=keys.end(),"routing key is outside the complete logical key set");
            std::rotate(keys.begin(),selected,selected+1);
        };
        p::PhysicalNodePtr node;
        if (type == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
            p::ValuesSpec spec{ref, parents.empty() ? p::SeedMode::Independent : p::SeedMode::PerSeedRow,
                op.Cast<d::LogicalExpressionGet>().expressions.size()};
            node = std::make_unique<p::ValuesNode>(description, std::move(spec));
        } else if (type == d::LogicalOperatorType::LOGICAL_GET) {
            auto &get = op.Cast<d::LogicalGet>();
            p::GeneratorSpec spec; spec.function = get.function.GetName().GetIdentifierName(); spec.parameters = ref;
            spec.seed = parents.empty() ? p::SeedMode::Independent : p::SeedMode::PerSeedRow;
            spec.partitioned_seed = !parents.empty() && (!get.ordinality_idx.IsValid() || !get.projected_input.empty());
            if (spec.partitioned_seed) description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
            require(!description.outputs.front().columns.empty(), "generator output width");
            spec.result_type = description.outputs.front().columns.front().type;
            if (get.ordinality_idx.IsValid()) {
                const auto ordinal = get.ordinality_idx.GetIndex();
                if (ordinal < description.outputs.front().columns.size()) spec.ordinality = description.outputs.front().columns[ordinal].value;
            }
            node = std::make_unique<p::GeneratorNode>(description, std::move(spec));
        } else if (type == d::LogicalOperatorType::LOGICAL_DISTINCT) {
            auto &distinct = op.Cast<d::LogicalDistinct>();
            p::PhysicalKey keys;
            for (const auto &target : distinct.distinct_targets) keys.push_back(key(*target));
            if (distinct.distinct_type == d::DistinctType::DISTINCT_ON) {
                p::OrderedDistinctSpec spec; spec.keys = std::move(keys); spec.computation = ref;
                if (distinct.order_by) spec.selection_order = orders(distinct.order_by->orders);
                const auto requirement=native_distribution_requirements(op,buckets,false,false,false,true).front().children.front();
                if(requirement.kind==NativeDistributionKind::Hash && requirement.key_field) {
                    if(requirement.key_fields.size()>1) {
                        const auto &columns=draft.plan().output(parents.front()).columns;
                        spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                        for(auto field:requirement.key_fields) {
                            spec.hash->key_types.push_back(columns.at(field).type);
                            spec.hash->comparisons.push_back(columns.at(field).comparison);
                        }
                    } else {
                        select_routing_key(spec.keys,*requirement.key_field);
                        spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirement.key_field));
                    }
                    spec.buckets=buckets;description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
                }
                node = std::make_unique<p::OrderedDistinctNode>(description, std::move(spec));
            } else {
                p::DistinctSpec spec{std::move(keys),ref};
                const auto requirement=native_distribution_requirements(op,buckets,false,false,false,true).front().children.front();
                if (requirement.kind==NativeDistributionKind::Hash && requirement.key_field) {
                    if(requirement.key_fields.size()>1) {
                        const auto &columns=draft.plan().output(parents.front()).columns;
                        spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                        for(auto field:requirement.key_fields) {
                            spec.hash->key_types.push_back(columns.at(field).type);
                            spec.hash->comparisons.push_back(columns.at(field).comparison);
                        }
                    } else {
                        select_routing_key(spec.keys,*requirement.key_field);
                        spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirement.key_field));
                    }
                    spec.buckets=buckets;description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
                }
                node=std::make_unique<p::DistinctNode>(description,std::move(spec));
            }
        } else if (type == d::LogicalOperatorType::LOGICAL_UNION) {
            // No native set-operation region is evaluated: each branch is
            // materialized once into a newly numbered concatenated partition domain.
            description.regions.clear();
            draft.add_node(std::make_unique<p::UnionAllNode>(description, p::UnionAllSpec{}));
            return result;
        } else if (type == d::LogicalOperatorType::LOGICAL_EXCEPT || type == d::LogicalOperatorType::LOGICAL_INTERSECT) {
            auto &set = op.Cast<d::LogicalSetOperation>();
            p::SetSpec spec{type==d::LogicalOperatorType::LOGICAL_EXCEPT?p::SetMode::Except:p::SetMode::Intersect,set.setop_all,ref};
            const auto requirements=native_distribution_requirements(op,buckets,false,false,false,false,true).front().children;
            if (requirements.size()==2 && requirements[0].kind==NativeDistributionKind::Hash &&
                requirements[1].kind==NativeDistributionKind::Hash) {
                for(size_t side=0;side<2;++side) {
                    require(requirements[side].key_field && requirements[side].key_field==requirements[0].key_field,
                        "Set routing key differs between branches");
                    const auto fields=requirements[side].key_fields.empty()?std::vector<uint32_t>{*requirements[side].key_field}:requirements[side].key_fields;
                    require(fields==(requirements[0].key_fields.empty()?std::vector<uint32_t>{*requirements[0].key_field}:requirements[0].key_fields),"Set routing tuples differ between branches");
                    for(auto ordinal:fields) {
                        const auto &column=draft.plan().output(parents[side]).columns.at(ordinal);
                        spec.keys.push_back({parents[side],ordinal,column.value});
                    }
                    description.inputs[side].domain=p::ConsumptionDomain::CoPartitioned;
                }
                const auto width=spec.keys.size()/2;const auto &columns=draft.plan().output(parents.front()).columns;
                spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                for(size_t i=0;i<width;++i) {
                    spec.hash->key_types.push_back(columns.at(spec.keys[i].ordinal).type);
                    spec.hash->comparisons.push_back(columns.at(spec.keys[i].ordinal).comparison);
                }
                spec.buckets=buckets;
            }
            node=std::make_unique<p::SetOperationNode>(description,std::move(spec));
        } else if (type == d::LogicalOperatorType::LOGICAL_WINDOW) {
            require(!op.expressions.empty(), "empty window region");
            auto &window = op.expressions.front()->Cast<d::BoundWindowExpression>();
            p::WindowSpec spec; spec.functions = ref;
            for (const auto &partition : window.Partitions()) spec.partition_keys.push_back(key(*partition));
            spec.order = orders(window.OrderBy());
            auto bound = [&](d::WindowBoundary boundary, p::FrameBound &out) {
                using B = d::WindowBoundary;
                switch (boundary) {
                case B::UNBOUNDED_PRECEDING: out.kind = p::FrameBoundary::UnboundedPreceding; break;
                case B::UNBOUNDED_FOLLOWING: out.kind = p::FrameBoundary::UnboundedFollowing; break;
                case B::CURRENT_ROW_ROWS: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Rows; break;
                case B::CURRENT_ROW_RANGE: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Range; break;
                case B::CURRENT_ROW_GROUPS: out.kind = p::FrameBoundary::CurrentRow; spec.mode = p::WindowFrameMode::Groups; break;
                default:
                    out.kind = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_PRECEDING_RANGE || boundary == B::EXPR_PRECEDING_GROUPS ?
                        p::FrameBoundary::Preceding : p::FrameBoundary::Following;
                    out.offset = ref;
                    spec.mode = boundary == B::EXPR_PRECEDING_ROWS || boundary == B::EXPR_FOLLOWING_ROWS ? p::WindowFrameMode::Rows :
                        boundary == B::EXPR_PRECEDING_GROUPS || boundary == B::EXPR_FOLLOWING_GROUPS ? p::WindowFrameMode::Groups : p::WindowFrameMode::Range;
                }
            };
            bound(window.WindowStart(), spec.start); bound(window.WindowEnd(), spec.end);
            spec.exclusion = static_cast<p::FrameExclusion>(window.WindowExclude());
            for (const auto &expression : op.expressions) {
                const auto &other = expression->Cast<d::BoundWindowExpression>();
                require(same_window_spec(window, other), "Window region contains unsplit specifications");
            }
            const auto requirements=native_distribution_requirements(op,buckets,false,false,true).front().children.front();
            if (requirements.kind==NativeDistributionKind::Hash && requirements.key_field) {
                if(requirements.key_fields.size()>1) {
                    const auto &columns=draft.plan().output(parents.front()).columns;
                    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{}, {}};
                    for(auto field:requirements.key_fields) {
                        spec.hash->key_types.push_back(columns.at(field).type);
                        spec.hash->comparisons.push_back(columns.at(field).comparison);
                    }
                } else {
                    select_routing_key(spec.partition_keys,*requirements.key_field);
                    spec.hash=hash(draft.plan().output(parents.front()).columns.at(*requirements.key_field));
                }
                spec.buckets=buckets;
                description.inputs.front().domain=p::ConsumptionDomain::CoPartitioned;
            }
            const auto demand = evaluation.outputs.find(&op);
            if (spec.partition_keys.empty() && demand != evaluation.outputs.end() &&
                native_query_detail::finite_demand(demand->second))
                finite_global_windows.insert(description.id);
            node = std::make_unique<p::WindowNode>(description, std::move(spec));
        } else {
            const auto join_type = type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ?
                p::JoinType::Cross : physical_join_type(op.Cast<d::LogicalAnyJoin>().join_type);
            if (join_type == p::JoinType::Full) {
                if (op.HasSideEffects() || op.HasVolatileExpressions())
                    unavailable("FULL JOIN has no safe distributed plan: volatile or side-effecting condition");
                return partitioned_full_join(op,parents,draft,path);
            }
            const bool cross = type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
            const bool allowed = cross || join_type==p::JoinType::Inner || join_type==p::JoinType::Left ||
                join_type==p::JoinType::Right || join_type==p::JoinType::LeftSemi || join_type==p::JoinType::LeftAnti;
            const bool stable = (!op.HasSideEffects() && !op.HasVolatileExpressions()) ||
                (separable_scalar_ancestors.count(&op) && native_subquery_graph(op) &&
                 native_subquery_repeatable(*connection->context, op));
            if (!allowed || !stable)
                unavailable("JOIN has no safe distributed plan: unsupported or volatile join domain");
            node = build_nested_loop_join(std::move(description), join_type, ref, draft.plan());
        }
        cut_region(op, node->description(), path); freeze_computation(*node);
        draft.add_node(std::move(node)); return result;
    }
    static bool same_window_spec(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right) {
        return left.PartitionsAreEquivalent(right) && left.OrderBy().size() == right.OrderBy().size() &&
            left.GetSharedOrders(right) == left.OrderBy().size() &&
            left.WindowStart() == right.WindowStart() && left.WindowEnd() == right.WindowEnd() &&
            left.WindowExclude() == right.WindowExclude() &&
            d::Expression::Equals(left.StartExpr(), right.StartExpr()) &&
            d::Expression::Equals(left.EndExpr(), right.EndExpr());
    }
    static bool dynamic_ntile(const d::BoundWindowExpression &window) {
        if (!window.WindowFunction() || window.WindowFunction()->window_enum != d::ExpressionType::WINDOW_NTILE ||
            window.GetChildren().size() != 1) return false;
        const auto &arg = *window.GetChildren()[0];
        if (arg.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT || arg.GetReturnType() != d::LogicalType::BIGINT) return true;
        const auto &value = arg.Cast<d::BoundConstantExpression>().GetValue();
        return value.IsNull() || value.GetValue<int64_t>() <= 0;
    }
    static unsigned window_execution_family(const d::BoundWindowExpression &w,bool complete) {
        const auto safe=[](const d::Expression &e){return !e.CanThrow() && !e.IsVolatile() && e.IsConsistent();};
        for(const auto &arg:w.GetChildren())if(!safe(*arg))return 0;
        for(const auto &key:w.OrderBy())if(!safe(*key.expression))return 0;
        const bool ignores_frame=w.WindowFunction() &&
            w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_FIRST_VALUE &&
            w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_LAST_VALUE &&
            w.WindowFunction()->window_enum!=d::ExpressionType::WINDOW_NTH_VALUE;
        const auto boundary_safe=[&](const d::Expression &e){return ((complete && !ignores_frame) || !e.CanThrow()) && !e.IsVolatile() && e.IsConsistent();};
        if((w.StartExpr() && !boundary_safe(*w.StartExpr())) || (w.EndExpr() && !boundary_safe(*w.EndExpr())) ||
            (w.Filter() && !safe(*w.Filter())) || w.IgnoreNulls() || !w.ArgOrders().empty())return 0;
        if(w.AggregateFunction())return 1;
        if(!w.WindowFunction())return 0;
        using E=d::ExpressionType;
        switch(w.WindowFunction()->window_enum) {
        case E::WINDOW_ROW_NUMBER:case E::WINDOW_RANK:case E::WINDOW_RANK_DENSE:
        case E::WINDOW_PERCENT_RANK:case E::WINDOW_CUME_DIST:return 2;
        case E::WINDOW_NTILE:return dynamic_ntile(w)?5:2;
        case E::WINDOW_LEAD:case E::WINDOW_LAG:return 3;
        case E::WINDOW_FIRST_VALUE:case E::WINDOW_LAST_VALUE:case E::WINDOW_NTH_VALUE:return 4;
        default:return 0;
        }
    }
    static bool same_window_execution_group(const d::BoundWindowExpression &left, const d::BoundWindowExpression &right,bool families,bool complete) {
        return same_window_spec(left,right) && dynamic_ntile(left) == dynamic_ntile(right) &&
            (!families || window_execution_family(left,complete)==window_execution_family(right,complete));
    }
    static bool shared_bounded_window_strategy(d::LogicalOperator &op) {
        using B=d::WindowBoundary;using E=d::ExpressionType;
        for(const auto &expression:op.expressions) {
            const auto &w=expression->Cast<d::BoundWindowExpression>();
            if(w.WindowStart()==B::UNBOUNDED_PRECEDING || w.WindowEnd()==B::UNBOUNDED_FOLLOWING)return false;
            if(!w.WindowFunction())continue;
            const auto kind=w.WindowFunction()->window_enum;
            if(kind!=E::WINDOW_FIRST_VALUE && kind!=E::WINDOW_LAST_VALUE && kind!=E::WINDOW_NTH_VALUE &&
                kind!=E::WINDOW_LEAD && kind!=E::WINDOW_LAG)return false;
            const bool range=w.WindowStart()==B::EXPR_PRECEDING_RANGE || w.WindowStart()==B::EXPR_FOLLOWING_RANGE ||
                w.WindowEnd()==B::EXPR_PRECEDING_RANGE || w.WindowEnd()==B::EXPR_FOLLOWING_RANGE;
            if(range && (kind==E::WINDOW_LEAD || kind==E::WINDOW_LAG))return false;
        }
        return true;
    }
    bool complete_window_output(const d::LogicalOperator &op) const {
        const auto found=evaluation.outputs.find(&op);
        return found!=evaluation.outputs.end() && found->second.kind==native_query_detail::DemandKind::Complete &&
            !found->second.finite_origin && !found->second.may_skip;
    }
    bool needs_window_split(d::LogicalOperator &op) {
        if (op.type == d::LogicalOperatorType::LOGICAL_WINDOW && op.expressions.size() > 1) {
            const auto &first = op.expressions.front()->Cast<d::BoundWindowExpression>();
            const bool complete=complete_window_output(op);
            const bool families=!shared_bounded_window_strategy(op) && std::all_of(op.expressions.begin(),op.expressions.end(),[&](const auto &e){return window_execution_family(e->template Cast<d::BoundWindowExpression>(),complete)!=0;});
            for (const auto &expression : op.expressions)
                if (!same_window_execution_group(first, expression->Cast<d::BoundWindowExpression>(),families,complete)) return true;
        }
        for (auto &child : op.children) if (needs_window_split(*child)) return true;
        return false;
    }
    d::BindingReplacementGraph split_windows(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
        const auto before = op->GetColumnBindings();
        for (size_t side = 0; side < op->children.size(); ++side) {
            const auto child_before = op->children[side]->GetColumnBindings();
            const auto replacements = split_windows(op->children[side], binder);
            if (!replacements.Empty()) d::ColumnBindingRewrite::ApplyToChild(op, side, child_before, replacements);
        }
        if (op->type == d::LogicalOperatorType::LOGICAL_WINDOW && op->expressions.size() > 1) {
            std::vector<std::vector<size_t>> groups;
            const bool complete=complete_window_output(*op);
            const bool families=!shared_bounded_window_strategy(*op) && std::all_of(op->expressions.begin(),op->expressions.end(),[&](const auto &e){return window_execution_family(e->template Cast<d::BoundWindowExpression>(),complete)!=0;});
            for (size_t i = 0; i < op->expressions.size(); ++i) {
                const auto &window = op->expressions[i]->Cast<d::BoundWindowExpression>();
                auto group = std::find_if(groups.begin(), groups.end(), [&](const auto &indices) {
                    return same_window_execution_group(window, op->expressions[indices.front()]->template Cast<d::BoundWindowExpression>(),families,complete);
                });
                if (group == groups.end()) groups.push_back({i}); else group->push_back(i);
            }
            if (groups.size() > 1) {
                require(op->children.size() == 1, "Window split requires one input");
                const auto inputs = op->children.front()->GetColumnBindings();
                const auto input_types = op->children.front()->types;
                auto expressions = std::move(op->expressions);
                std::vector<d::ColumnBinding> results(expressions.size());
                d::vector<d::LogicalType> result_types;
                for (const auto &expression : expressions) result_types.push_back(expression->GetReturnType());
                auto chain = std::move(op->children.front());
                for (const auto &indices : groups) {
                    auto window = d::make_uniq<d::LogicalWindow>(binder.GenerateTableIndex());
                    for (auto index : indices) {
                        results[index] = {window->window_index, d::ProjectionIndex(window->expressions.size())};
                        window->expressions.push_back(std::move(expressions[index]));
                    }
                    window->children.push_back(std::move(chain));
                    window->ResolveOperatorTypes(); chain = std::move(window);
                }
                d::vector<d::unique_ptr<d::Expression>> projection;
                for (size_t i = 0; i < inputs.size(); ++i)
                    projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(input_types[i], inputs[i]));
                for (size_t i = 0; i < results.size(); ++i)
                    projection.push_back(d::make_uniq<d::BoundColumnRefExpression>(result_types[i], results[i]));
                auto restore = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(projection));
                restore->children.push_back(std::move(chain)); restore->ResolveOperatorTypes();
                op = std::move(restore);
            }
        }
        const auto after = op->GetColumnBindings();
        require(before.size() == after.size(), "Window split changes output width");
        d::BindingReplacementGraph replacements;
        for (size_t i = 0; i < before.size(); ++i) {
            if (before[i] == after[i] || std::find(before.begin(), before.begin() + i, before[i]) != before.begin() + i) continue;
            replacements.Add(before[i], after[i]);
        }
        return replacements;
    }
    // Move only terminal identity projections into the bucket-local Sort.
    // RetainOrderFields has already retained every hidden key. This preserves
    // the original result binding domain and avoids an unordered trailing Stage.
    void normalize_terminal_order(d::unique_ptr<d::LogicalOperator> &op) {
        if (op->type != d::LogicalOperatorType::LOGICAL_PROJECTION || op->children.size()!=1) return;
        normalize_terminal_order(op->children[0]);
        if (op->children[0]->type!=d::LogicalOperatorType::LOGICAL_ORDER_BY) return;
        for (const auto &expression:op->expressions)
            if (expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF ||
                expression->Cast<d::BoundColumnRefExpression>().Depth()) return;
        auto &order=op->children[0]->Cast<d::LogicalOrder>();
        const auto bindings=op->GetColumnBindings();
        d::ColumnBindingReplacer replace;
        for (const auto &item:order.orders) {
            if (item.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF) return;
            const auto key=item.expression->Cast<d::BoundColumnRefExpression>().Binding();
            size_t slot=0;
            for (;slot<op->expressions.size();++slot)
                if (op->expressions[slot]->Cast<d::BoundColumnRefExpression>().Binding()==key) break;
            if(slot==op->expressions.size()) return;
            replace.replacement_bindings.emplace_back(key,bindings[slot]);
        }
        auto projection=std::move(op);
        auto sorted=std::move(projection->children[0]);
        projection->children[0]=std::move(sorted->children[0]);
        projection->ResolveOperatorTypes();
        replace.VisitOperatorBindings(*sorted);
        sorted->Cast<d::LogicalOrder>().projection_map.clear();
        sorted->children[0]=std::move(projection);
        sorted->ResolveOperatorTypes();op=std::move(sorted);
        require(op->GetColumnBindings()==bindings,"terminal Order normalization changed result bindings");
    }
    // Like TakeOrderedAndProjectExec, keep key computation before selection and
    // evaluate independent payload only on selected rows. Preserve the original
    // projection bindings above TopN; no expression CSE or key duplication.
    void defer_topn_payload(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
        for (auto &child : op->children) defer_topn_payload(child, binder);
        d::LogicalOperator *ordered = op.get();
        if (op->type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            const auto &limit = op->Cast<d::LogicalLimit>();
            if (limit.limit_val.Type() != d::LimitNodeType::CONSTANT_VALUE ||
                (limit.offset_val.Type() != d::LimitNodeType::CONSTANT_VALUE &&
                 limit.offset_val.Type() != d::LimitNodeType::UNSET)) return;
            // The same placement remains necessary with the optional kernel
            // TopN rewrite disabled. Follow DuckDB LimitPushdown's row-local
            // transpose, conservatively retaining every volatile projection.
            if (op->children[0]->type == d::LogicalOperatorType::LOGICAL_PROJECTION) {
                auto &project = *op->children[0];
                bool safe = true;
                for (auto &expression : project.expressions)
                    d::ExpressionIterator::EnumerateExpression(expression, [&](d::Expression &value) {
                        if (value.IsVolatile() || value.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY ||
                            (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                             value.Cast<d::BoundColumnRefExpression>().Depth())) safe = false;
                    });
                if (!safe) return;
                auto outer = std::move(op->children[0]);
                op->children[0] = std::move(outer->children[0]);
                defer_topn_payload(op, binder);
                outer->children[0] = std::move(op);
                outer->ResolveOperatorTypes();
                op = std::move(outer);
                return;
            }
            ordered = op->children[0].get();
            if (ordered->type != d::LogicalOperatorType::LOGICAL_ORDER_BY ||
                !ordered->Cast<d::LogicalOrder>().projection_map.empty()) return;
        } else if (op->type != d::LogicalOperatorType::LOGICAL_TOP_N) return;
        if (ordered->children.size() != 1 ||
            ordered->children[0]->type != d::LogicalOperatorType::LOGICAL_PROJECTION) return;
        auto &projection = ordered->children[0]->Cast<d::LogicalProjection>();
        if (projection.children.size() != 1) return;
        const auto outputs = projection.GetColumnBindings();
        std::set<size_t> early;
        bool valid = true, deferred = false;
        auto &orders = ordered->type == d::LogicalOperatorType::LOGICAL_TOP_N ?
            ordered->Cast<d::LogicalTopN>().orders : ordered->Cast<d::LogicalOrder>().orders;
        for (auto &order : orders)
            d::ExpressionIterator::EnumerateExpression(order.expression, [&](d::Expression &expression) {
                if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return;
                const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
                const auto found = std::find(outputs.begin(), outputs.end(), ref.Binding());
                if (ref.Depth() || found == outputs.end()) valid = false;
                else early.insert(found - outputs.begin());
            });
        for (size_t i = 0; i < projection.expressions.size(); ++i) {
            const auto &expression = *projection.expressions[i];
            // Preserve pinned DuckDB's volatile evaluation/offset semantics.
            if (expression.IsVolatile()) early.insert(i);
            deferred |= !early.count(i) && expression.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF;
            d::ExpressionIterator::EnumerateExpression(projection.expressions[i], [&](const d::Expression &value) {
                if (value.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY ||
                    (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                        value.Cast<d::BoundColumnRefExpression>().Depth())) valid = false;
            });
        }
        if (!valid) return;
        const bool direct_keys = std::all_of(early.begin(), early.end(), [&](size_t i) {
            return projection.expressions[i]->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF;
        });
        if (direct_keys) {
            // Bubble through alias/projection chains without creating another
            // carrier layer that would hide deferred expressions below it.
            d::ColumnBindingReplacer keys;
            for (const auto i : early)
                keys.replacement_bindings.emplace_back(outputs[i],
                    projection.expressions[i]->Cast<d::BoundColumnRefExpression>().Binding());
            auto outer = std::move(ordered->children[0]);
            ordered->children[0] = std::move(outer->children[0]);
            keys.VisitOperatorBindings(*ordered);
            op->ResolveOperatorTypes();
            defer_topn_payload(op, binder);
            outer->children[0] = std::move(op);
            outer->ResolveOperatorTypes();
            op = std::move(outer);
            return;
        }
        if (!deferred) return;
        auto outer = std::move(ordered->children[0]);
        auto input = std::move(outer->children[0]);
        input->ResolveOperatorTypes();
        const auto bindings = input->GetColumnBindings();
        const auto table = binder.GenerateTableIndex();
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for (size_t i = 0; i < bindings.size(); ++i)
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(input->types[i], bindings[i]));
        d::ColumnBindingReplacer keys, payload;
        for (size_t i = 0; i < bindings.size(); ++i)
            payload.replacement_bindings.emplace_back(bindings[i], d::ColumnBinding(table, d::ProjectionIndex(i)));
        for (const auto i : early) {
            const auto type = outer->expressions[i]->GetReturnType();
            const d::ColumnBinding binding(table, d::ProjectionIndex(expressions.size()));
            expressions.push_back(std::move(outer->expressions[i]));
            outer->expressions[i] = d::make_uniq<d::BoundColumnRefExpression>(type, binding);
            keys.replacement_bindings.emplace_back(outputs[i], binding);
        }
        payload.VisitOperatorBindings(*outer);
        keys.VisitOperatorBindings(*ordered);
        auto inner = d::make_uniq<d::LogicalProjection>(table, std::move(expressions));
        inner->children.push_back(std::move(input));
        inner->ResolveOperatorTypes();
        ordered->children[0] = std::move(inner);
        op->ResolveOperatorTypes();
        outer->children[0] = std::move(op);
        outer->ResolveOperatorTypes();
        op = std::move(outer);
    }
    bool proven_integral_join_key(const d::Expression &expression, d::LogicalOperator &input) const {
        const auto column_stats = [&](const auto &self, d::ColumnBinding binding,
                                      d::LogicalOperator &node) -> d::unique_ptr<d::BaseStatistics> {
            using K = d::LogicalOperatorType;
            if (node.children.size() == 1 && (node.type == K::LOGICAL_FILTER || node.type == K::LOGICAL_PROJECTION)) {
                if (node.HasSideEffects() || native_query_detail::evaluation_sensitive(node)) return nullptr;
                if (node.type == K::LOGICAL_PROJECTION) {
                    const auto bindings = node.GetColumnBindings();
                    const auto found = std::find(bindings.begin(), bindings.end(), binding);
                    if (found == bindings.end()) return nullptr;
                    const auto &value = *node.expressions.at(found - bindings.begin());
                    if (value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return nullptr;
                    const auto &column = value.Cast<d::BoundColumnRefExpression>();
                    if (column.Depth()) return nullptr;
                    binding = column.Binding();
                }
                return self(self, binding, *node.children.front());
            }
            if (node.type != K::LOGICAL_GET || !node.children.empty()) return nullptr;
            auto &get = node.Cast<d::LogicalGet>();
            const auto sources = native_fragment_sources(node);
            if (sources.size() != 1 || !fixed_sources.count(sources[0].port) ||
                !get.function.statistics || get.dynamic_filters || get.table_filters.HasFilters()) return nullptr;
            const auto bindings = get.GetColumnBindings();
            if (std::find(bindings.begin(), bindings.end(), binding) == bindings.end()) return nullptr;
            const auto &column = get.GetColumnIndex(binding);
            if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.HasChildren()) return nullptr;
            return get.function.statistics(*connection->context, get.bind_data.get(), column.GetPrimaryIndex());
        };
        const auto prove = [&](const auto &self, d::unique_ptr<d::Expression> &value) -> d::unique_ptr<d::BaseStatistics> {
            if (!value->GetReturnType().IsIntegral() || value->GetReturnType().HasAlias() ||
                value->IsVolatile() || value->HasSubquery()) return nullptr;
            if (value->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT)
                return d::BaseStatistics::FromConstant(value->Cast<d::BoundConstantExpression>().GetValue()).ToUnique();
            if (value->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
                const auto &column = value->Cast<d::BoundColumnRefExpression>();
                return column.Depth() ? nullptr : column_stats(column_stats, column.Binding(), input);
            }
            if (value->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return nullptr;
            auto &call = value->Cast<d::BoundFunctionExpression>();
            if (d::BoundCastExpression::IsCast(*value)) {
                if (!d::BoundCastExpression::HasValidBindData(call) || call.GetChildren().size() != 1 ||
                    !call.GetChildren()[0]->GetReturnType().IsIntegral() ||
                    call.GetChildren()[0]->GetReturnType().HasAlias()) return nullptr;
                auto bounds = self(self, call.GetChildrenMutable()[0]);
                if (!bounds || !d::NumericStats::HasMinMax(*bounds)) return nullptr;
                d::CastFunctionSet casts; d::GetCastFunctionInput cast_input;
                if (!d::BoundCastExpression::GetBoundCast(call).Equals(casts.GetCastFunction(
                        call.GetChildren()[0]->GetReturnType(), value->GetReturnType(), cast_input))) return nullptr;
                const auto lower = d::NumericStats::Min(*bounds).TryCastAs(*connection->context, value->GetReturnType());
                const auto upper = d::NumericStats::Max(*bounds).TryCastAs(*connection->context, value->GetReturnType());
                if (!lower || !upper) return nullptr;
                auto result = d::NumericStats::CreateUnknown(value->GetReturnType());
                d::NumericStats::SetMin(result, *lower); d::NumericStats::SetMax(result, *upper);
                return result.ToUnique();
            }
            const auto &function = call.Function();
            const auto name = function.GetName().GetIdentifierName();
            if ((name != "+" && name != "-" && name != "*") || call.GetChildren().size() != 2 ||
                function.GetCatalogName() != d::Identifier("system") ||
                function.GetSchemaName() != d::Identifier("main") || !function.HasStatisticsCallback()) return nullptr;
            d::vector<d::LogicalType> types;
            d::vector<d::BaseStatistics> stats;
            for (auto &child : call.GetChildrenMutable()) {
                if (child->GetReturnType() != value->GetReturnType()) return nullptr;
                auto bounded = self(self, child);
                if (!bounded || !d::NumericStats::HasMinMax(*bounded)) return nullptr;
                types.push_back(child->GetReturnType()); stats.push_back(bounded->Copy());
            }
            auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
                d::QualifiedName("system", "main", function.GetName()));
            const auto builtin = entry.functions.GetFunctionByArguments(*connection->context, types);
            if (function.GetDefinition() != builtin || function.HasInitStateCallback() || call.BindInfo() ||
                function.GetStatisticsCallback() != builtin->GetStatisticsCallback()) return nullptr;
            d::FunctionStatisticsInput statistics(call, call.BindInfo().get(), stats, &value);
            auto result = function.GetStatisticsCallback()(*connection->context, statistics);
            // This exact pinned callback returns NULL bounds on possible
            // overflow. Full result bounds are the safety proof; its private
            // execution specialization is not a portable cross-DSO RTTI key.
            // Keep the original checked Worker expression unchanged.
            if (!result || !d::NumericStats::HasMinMax(*result)) return nullptr;
            return result;
        };
        auto copy = expression.Copy();
        return bool(prove(prove, copy));
    }
    bool proven_join_key_cast(const d::Expression &expression, d::LogicalOperator &input) const {
        using K = d::LogicalOperatorType;
        if (!d::BoundCastExpression::IsCast(expression)) return false;
        const auto &cast = expression.Cast<d::BoundFunctionExpression>();
        if (!d::BoundCastExpression::HasValidBindData(cast)) return false;
        const auto &operand = d::BoundCastExpression::Child(cast);
        const auto &source_type = operand.GetReturnType();
        const auto &target_type = expression.GetReturnType();
        // DuckDB conservatively marks every cast to DECIMAL as fallible.
        // Its invertibility proof is sufficient for numeric widening only;
        // verify the bound default implementation and preserve the operand's
        // demand before allowing this key to be materialized independently.
        if (!source_type.HasAlias() && !target_type.HasAlias() &&
            target_type.id() == d::LogicalTypeId::DECIMAL &&
            (source_type.IsIntegral() || source_type.id() == d::LogicalTypeId::DECIMAL) &&
            !operand.CanThrow() && !operand.IsVolatile() && !operand.HasSubquery() &&
            d::BoundCastExpression::CastIsInvertible(source_type, target_type)) {
            d::CastFunctionSet casts;
            d::GetCastFunctionInput cast_input;
            if (d::BoundCastExpression::GetBoundCast(cast).Equals(
                    casts.GetCastFunction(source_type, target_type, cast_input))) return true;
        }
        const bool decimal = source_type.id() == d::LogicalTypeId::DECIMAL &&
            target_type.id() == d::LogicalTypeId::DECIMAL;
        const bool date = source_type == d::LogicalType::DATE && target_type == d::LogicalType::TIMESTAMP;
        if ((!decimal && !date) || source_type.HasAlias() || target_type.HasAlias() ||
            operand.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
        auto binding = operand.Cast<d::BoundColumnRefExpression>().Binding();
        auto *node = &input;
        bool aggregate_key = false;
        bool has_count = false;
        auto input_type = source_type;
        while (node->children.size() == 1 && (node->type == K::LOGICAL_FILTER || node->type == K::LOGICAL_PROJECTION ||
                (!aggregate_key && node->type == K::LOGICAL_AGGREGATE_AND_GROUP_BY))) {
            // A safe key does not make a skipped payload or filter safe to run.
            if (node->HasSideEffects()) return false;
            if (native_query_detail::evaluation_sensitive(*node) &&
                (node->type != K::LOGICAL_PROJECTION ||
                 std::any_of(node->expressions.begin(), node->expressions.end(), [](const auto &value) {
                     return value->IsVolatile() || (value->CanThrow() && !proven_integral_compression_cast(*value));
                 }))) return false;
            if (node->type == K::LOGICAL_PROJECTION) {
                const auto bindings = node->GetColumnBindings();
                const auto it = std::find(bindings.begin(), bindings.end(), binding);
                if (it == bindings.end()) return false;
                const auto &value = *node->expressions.at(it - bindings.begin());
                if (value.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
                const auto &reference = value.Cast<d::BoundColumnRefExpression>();
                if (reference.Depth()) return false;
                binding = reference.Binding();
            } else if (node->type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                const auto &aggregate = node->Cast<d::LogicalAggregate>();
                if (aggregate.groups.empty() || aggregate.grouping_sets.size() > 1 ||
                    !aggregate.grouping_functions.empty() || binding.table_index != aggregate.aggregate_index)
                    return false;
                const auto outputs = node->GetColumnBindings();
                const auto output = std::find(outputs.begin(), outputs.end(), binding);
                if (output == outputs.end()) return false;
                const auto ordinal = static_cast<size_t>(output - outputs.begin()) - aggregate.groups.size();
                if (ordinal >= aggregate.expressions.size()) return false;
                // The entire aggregate moves with the key. Its siblings
                // may only be safe native extrema or bounded COUNT over direct columns.
                for (size_t i = 0; i < aggregate.expressions.size(); ++i) {
                    const auto &call = aggregate.expressions[i]->Cast<d::BoundAggregateExpression>();
                    const auto &name = call.Function().GetName();
                    if (call.GetFilter() || call.GetOrderBys() || call.IsDistinct() || call.GetChildren().size() != 1)
                        return false;
                    const bool sum_key = decimal && i == ordinal;
                    const bool count = decimal && i != ordinal && name == d::Identifier("count");
                    if (sum_key) {
                        if (name != d::Identifier("sum") || call.GetReturnType() != source_type ||
                            d::DecimalType::GetWidth(source_type) != 38) return false;
                    } else if (!count && name != d::Identifier("min") && name != d::Identifier("max")) {
                        return false;
                    }
                    auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(
                        *connection->context, d::QualifiedName("system", "main", name));
                    const auto signature = sum_key ? d::LogicalType(d::LogicalTypeId::DECIMAL) : d::LogicalType::ANY;
                    const auto builtin = entry.functions.GetFunctionByArguments(*connection->context, {signature});
                    const auto &child = *call.GetChildren().front();
                    const auto &child_type = child.GetReturnType();
                    if (call.Function().GetDefinition() != builtin ||
                        child.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return false;
                    if (sum_key) {
                        if (child_type.id() != d::LogicalTypeId::DECIMAL || child_type.HasAlias() ||
                            d::DecimalType::GetScale(child_type) != d::DecimalType::GetScale(source_type)) return false;
                    } else if (count) {
                        if (call.GetReturnType() != d::LogicalType::BIGINT) return false;
                        has_count = true;
                    } else if ((date ? child_type != d::LogicalType::DATE : child_type.id() != d::LogicalTypeId::DECIMAL) ||
                               child_type.HasAlias() || child_type != call.GetReturnType()) {
                        return false;
                    }
                    const auto &reference = child.Cast<d::BoundColumnRefExpression>();
                    if (reference.Depth()) return false;
                    if (i == ordinal) {
                        binding = reference.Binding();
                        input_type = child_type;
                    }
                }
                aggregate_key = true;
            }
            node = node->children.front().get();
        }
        if (node->type != K::LOGICAL_GET || !node->children.empty()) return false;
        const auto bindings = node->GetColumnBindings();
        if (std::find(bindings.begin(), bindings.end(), binding) == bindings.end()) return false;
        const auto &get = node->Cast<d::LogicalGet>();
        if (get.dynamic_filters || get.table_filters.HasFilters()) return false;
        const auto &index = get.GetColumnIndex(binding);
        if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren()) return false;
        const auto sources = native_fragment_sources(*node);
        if (sources.size() != 1) return false;
        const auto port = sources.front().port;
        const auto fixed = fixed_sources.find(port);
        const auto proxy = proxies.find(port);
        const auto ordinal = index.GetPrimaryIndex();
        if (fixed == fixed_sources.end() || proxy == proxies.end() || ordinal >= proxy->second.schema.size() ||
            !fixed->second.statistics || !fixed->second.statistics->rows_known) return false;
        const auto &field = proxy->second.schema[ordinal];
        const auto &schema = fixed->second.schema;
        const auto logical = std::find_if(schema.begin(), schema.end(), [&](const auto &column) {
            return column.name == field.name && column.type == field.type;
        });
        if (logical == schema.end() || decode_duckdb_type(field.type) != input_type) return false;
        const auto &columns = fixed->second.statistics->columns;
        const auto stats = columns.find(logical->id);
        if (stats == columns.end()) return false;
        if (date) {
            if (!statistics_has_exact_range(stats->second, field.type)) return false;
            const auto fits_date = [&](int64_t day) {
                return bool(d::Value::DATE(d::date_t(static_cast<int32_t>(day))).TryCastAs(*connection->context, target_type));
            };
            // An extremum is NULL or an input date. Finite dates map
            // monotonically to midnight over the representable interval.
            return fits_date(*stats->second.minimum) && fits_date(*stats->second.maximum);
        }
        if (!statistics_has_exact_decimal_range(stats->second, field.type)) return false;
        auto lower = stats->second.decimal_range->minimum;
        auto upper = stats->second.decimal_range->maximum;
        if (aggregate_key) {
            const auto &table = fixed->second;
            uint64_t rows = 0;
            const auto count_file = [&](const std::string &location) {
                const auto file = table.file_statistics.find(location);
                if (file == table.file_statistics.end() || !file->second.rows_known ||
                    file->second.rows > UINT64_MAX - rows) return false;
                rows += file->second.rows;
                return true;
            };
            for (const auto &file : table.files)
                if (!count_file(file.string())) return false;
            for (const auto &uri : table.object_uris)
                if (!count_file(uri)) return false;
            if (!rows || rows != table.statistics->rows || (has_count && rows > uint64_t(INT64_MAX))) return false;

            // Bound every partial as well as final sum, regardless of grouping,
            // NULLs or accumulation order. Divide before multiplying.
            lower = std::min<__int128>(lower, 0);
            upper = std::max<__int128>(upper, 0);
            __int128 limit = 1;
            for (int digit = 0; digit < 38; ++digit) limit *= 10;
            --limit;
            if (input_type.InternalType() == d::PhysicalType::INT16)
                limit = INT64_MAX;
            if (-lower > limit / rows || upper > limit / rows) return false;
            lower *= rows;
            upper *= rows;
        }
        const auto fits = [&](const __int128 endpoint) {
            const auto bits = static_cast<unsigned __int128>(endpoint);
            const d::hugeint_t native(static_cast<int64_t>(bits >> 64), static_cast<uint64_t>(bits));
            const auto decimal = d::Value::DECIMAL(native, d::DecimalType::GetWidth(source_type), d::DecimalType::GetScale(source_type));
            return bool(decimal.TryCastAs(*connection->context, target_type));
        };
        // DuckDB decimal rescaling (including rounding when reducing scale)
        // has a contiguous accepted value interval. Use the native checked
        // cast on the endpoints and retain that same cast on the Worker.
        return fits(lower) && fits(upper);
    }

    // Mandatory input construction: each remaining key occurrence becomes an
    // explicit column at its consumer boundary, without expression CSE/pushdown.
    d::BindingReplacementGraph materialize_keys(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder,bool windows_only=false) {
        const auto before = op->GetColumnBindings();
        for (size_t side=0;side<op->children.size();++side) {
            const auto child_before=op->children[side]->GetColumnBindings();
            const auto replacements=materialize_keys(op->children[side],binder,windows_only);
            if (!replacements.Empty()) d::ColumnBindingRewrite::ApplyToChild(op,side,child_before,replacements);
        }
        op->ResolveOperatorTypes();
        std::vector<d::unique_ptr<d::Expression> *> keys;
        const auto orders=[&](d::vector<d::BoundOrderByNode> &items) {
            for (auto &item : items) keys.push_back(&item.expression);
        };
        if (!windows_only && op->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
            op->Cast<d::LogicalComparisonJoin>().conditions.empty()) {
            const auto type = op->Cast<d::LogicalComparisonJoin>().join_type;
            if (type == d::JoinType::INNER || type == d::JoinType::LEFT ||
                type == d::JoinType::RIGHT || type == d::JoinType::OUTER) {
                // The pinned native physical planner executes a zero-condition
                // comparison Join as CrossProduct. Preserve its visible maps
                // explicitly while exposing that same relational domain to PP.
                const auto visible = op->GetColumnBindings();
                const auto types = op->types;
                auto cross = d::make_uniq<d::LogicalCrossProduct>(std::move(op->children[0]), std::move(op->children[1]));
                cross->ResolveOperatorTypes();
                d::vector<d::unique_ptr<d::Expression>> fields;
                for (size_t i = 0; i < visible.size(); ++i)
                    fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i], visible[i]));
                auto restore = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(), std::move(fields));
                restore->children.push_back(std::move(cross)); restore->ResolveOperatorTypes();
                op = std::move(restore);
                const auto after = op->GetColumnBindings();
                require(before.size() == after.size(), "zero-condition Join changed visible width");
                d::BindingReplacementGraph replacements;
                for (size_t i = 0; i < before.size(); ++i)
                    if (std::find(before.begin(), before.begin() + i, before[i]) == before.begin() + i)
                        replacements.Add(before[i], after[i]);
                return replacements;
            }
        }
        const auto kind=op->type;
        if (!windows_only && kind == d::LogicalOperatorType::LOGICAL_ANY_JOIN &&
            op->Cast<d::LogicalAnyJoin>().join_type == d::JoinType::OUTER &&
            !full_join_predicate_can_partition(*op))
            unavailable("FULL JOIN has no safe distributed plan: condition cannot be partitioned safely");
        if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto &join=op->Cast<d::LogicalComparisonJoin>();
            const auto visible=op->GetColumnBindings(); const auto visible_types=op->types;
            std::vector<std::vector<d::unique_ptr<d::Expression> *>> join_keys(2);
            bool proven_full_key = join.join_type == d::JoinType::OUTER &&
                join_construction.prepare_full_join_keys;
            const auto local_key=[&](const d::Expression &expression,d::LogicalOperator &child,
                                    bool eager_native_build_key) {
                if (expression.IsVolatile() || expression.HasSubquery() ||
                    (expression.CanThrow() && (!expression.IsConsistent() ||
                     (!eager_native_build_key &&
                      ((join.join_type != d::JoinType::INNER && !proven_full_key) ||
                       !(proven_join_key_cast(expression, child) || proven_integral_join_key(expression, child))))))) return false;
                const auto bindings=child.GetColumnBindings();
                bool local=true,referenced=false;
                d::ExpressionIterator::VisitExpressionClass(expression,d::ExpressionClass::BOUND_COLUMN_REF,[&](const d::Expression &value) {
                    const auto &ref=value.Cast<d::BoundColumnRefExpression>(); referenced=true;
                    local &= !ref.Depth() && std::find(bindings.begin(),bindings.end(),ref.Binding())!=bindings.end();
                });
                return local && referenced;
            };
            if (proven_full_key) {
                // Individual buckets can have an empty build. Every operand
                // that could fail must be proven total before adding a route.
                // Non-key comparisons stay in the native Join.
                proven_full_key = std::all_of(join.conditions.begin(), join.conditions.end(), [&](const auto &condition) {
                    if (!condition.IsComparison()) {
                        const auto &predicate = condition.GetJoinExpression();
                        return !predicate.CanThrow() && predicate.IsConsistent() && !predicate.IsVolatile() &&
                            !predicate.HasSubquery();
                    }
                    const auto &left = condition.GetLHS();
                    const auto &right = condition.GetRHS();
                    if (!left.IsConsistent() || !right.IsConsistent() || left.IsVolatile() || right.IsVolatile() ||
                        left.HasSubquery() || right.HasSubquery()) return false;
                    if (left.CanThrow() && !local_key(left, *op->children[0], false)) return false;
                    if (right.CanThrow() && !local_key(right, *op->children[1], false)) return false;
                    return true;
                });
            }
            // Materialize every safe local equality in its existing order.
            // Residual predicates remain native; no expression CSE or predicate pushdown.
            for (auto &condition:join.conditions) {
                if (join.join_type==d::JoinType::MARK || join.join_type==d::JoinType::SINGLE) break;
                if (!condition.IsComparison() ||
                    (condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                     condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)) continue;
                auto &left=condition.LeftReference(); auto &right=condition.RightReference();
                if (!left->GetReturnType().EqualsIncludingCollation(right->GetReturnType()) ||
                    !native_join_hash_type(left->GetReturnType(),true) ||
                    !local_key(*left,*op->children[0],false) ||
                    // DuckDB v2.0.0 builds RHS keys before probing LHS. For an
                    // ordinary Inner equijoin this preserves the original eager
                    // key domain, including errors when the probe is empty.
                    // Probe keys can be skipped for an empty build: keep their
                    // CanThrow guard. FULL requires a proof on either side.
                    !local_key(*right,*op->children[1],join.join_type==d::JoinType::INNER)) continue;
                join_keys[0].push_back(&left); join_keys[1].push_back(&right);
            }
            const bool ordinary = join.join_type == d::JoinType::INNER || join.join_type == d::JoinType::LEFT ||
                join.join_type == d::JoinType::RIGHT || join.join_type == d::JoinType::OUTER ||
                join.join_type == d::JoinType::SEMI || join.join_type == d::JoinType::ANTI;
            const bool arbitrary = std::any_of(join.conditions.begin(), join.conditions.end(),
                [](const auto &condition) { return !condition.IsComparison(); });
            if (ordinary && join_keys[0].empty() && arbitrary && join.left_projection_map.empty() &&
                join.right_projection_map.empty() && full_join_predicate_can_partition(*op)) {
                // Keep the original bound conjunction. The Any Join route
                // already preserves a partitioned stream and complete build.
                auto any = d::make_uniq<d::LogicalAnyJoin>(join.join_type);
                any->condition = d::JoinCondition::CreateExpression(std::move(join.conditions));
                any->children = std::move(join.children);
                any->ResolveOperatorTypes();
                require(any->GetColumnBindings() == visible && any->types == visible_types,
                        "comparison to Any Join changed visible columns");
                op = std::move(any);
                return {};
            }
            // Check before any ancestor can retain a closed native region
            // and bypass ordinary Join lowering.
            if (join.join_type == d::JoinType::OUTER && join_keys[0].empty() &&
                !full_join_predicate_can_partition(*op))
                unavailable("FULL JOIN has no safe distributed plan: no usable Hash key and predicate safety is unproven");
            d::BindingReplacementGraph inputs;
            bool changed=false;
            for (size_t side=0;side<2;++side) {
                if(std::none_of(join_keys[side].begin(),join_keys[side].end(),[](const auto *selected){
                    return (*selected)->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF;
                })) continue;
                const auto original=op->children[side]->GetColumnBindings();
                const auto types=op->children[side]->types;
                const auto table=binder.GenerateTableIndex();
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (size_t i=0;i<original.size();++i)
                    expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[i],original[i]));
                for(auto *selected:join_keys[side]) {
                    auto &key=*selected;
                    if(key->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF) continue;
                    const auto type=key->GetReturnType();
                    const d::ColumnBinding slot(table,d::ProjectionIndex(expressions.size()));
                    expressions.push_back(std::move(key));
                    key=d::make_uniq<d::BoundColumnRefExpression>(type,slot);
                }
                auto projection=d::make_uniq<d::LogicalProjection>(table,std::move(expressions));
                projection->children.push_back(std::move(op->children[side]));projection->ResolveOperatorTypes();
                const auto projected=projection->GetColumnBindings();
                d::BindingReplacementGraph replacements;
                for (size_t i=0;i<original.size();++i)
                    if (std::find(original.begin(),original.begin()+i,original[i])==original.begin()+i) {
                        replacements.Add(original[i],projected[i]);inputs.Add(original[i],projected[i]);
                    }
                op->children[side]=std::move(projection);
                d::ColumnBindingRewrite::ApplyToChild(op,side,original,replacements);changed=true;
            }
            if (changed) {
                op->ResolveOperatorTypes();
                d::vector<d::unique_ptr<d::Expression>> restore;
                for (size_t i=0;i<visible.size();++i)
                    restore.push_back(d::make_uniq<d::BoundColumnRefExpression>(visible_types[i],inputs.Resolve(visible[i])));
                auto projection=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(restore));
                projection->children.push_back(std::move(op));projection->ResolveOperatorTypes();op=std::move(projection);
            }
        }
        if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            for (auto &group : op->Cast<d::LogicalAggregate>().groups) keys.push_back(&group);
        } else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_ORDER_BY) orders(op->Cast<d::LogicalOrder>().orders);
        else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_TOP_N) orders(op->Cast<d::LogicalTopN>().orders);
        else if (!windows_only && kind==d::LogicalOperatorType::LOGICAL_DISTINCT) {
            auto &distinct=op->Cast<d::LogicalDistinct>();
            for (auto &target : distinct.distinct_targets) keys.push_back(&target);
            if (distinct.order_by) orders(distinct.order_by->orders);
        } else if (kind==d::LogicalOperatorType::LOGICAL_WINDOW && !op->expressions.empty() &&
            (!windows_only || std::all_of(op->expressions.begin(),op->expressions.end(),[&](const auto &e) {
                return same_window_spec(op->expressions.front()->template Cast<d::BoundWindowExpression>(),
                    e->template Cast<d::BoundWindowExpression>());
            }))) {
            auto &window=op->expressions.front()->Cast<d::BoundWindowExpression>();
            for (auto &partition : window.PartitionsMutable()) keys.push_back(&partition);
            orders(window.OrderByMutable());
        }
        const auto direct=[](const d::Expression &expression) {
            return expression.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF;
        };
        const bool needs=std::any_of(keys.begin(),keys.end(),[&](const auto *key) { return !direct(**key); });
        if (needs) {
            require(op->children.size()==1,"key materialization requires one input");
            const auto visible=op->GetColumnBindings(); const auto visible_types=op->types;
            const auto child_before=op->children[0]->GetColumnBindings();
            const auto input_types=op->children[0]->types;
            const auto table=binder.GenerateTableIndex();
            d::vector<d::unique_ptr<d::Expression>> window_partitions;
            if (kind==d::LogicalOperatorType::LOGICAL_WINDOW)
                for (const auto &partition : op->expressions.front()->Cast<d::BoundWindowExpression>().Partitions())
                    window_partitions.push_back(partition->Copy());
            d::vector<d::unique_ptr<d::Expression>> expressions;
            for (size_t i=0;i<child_before.size();++i)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(input_types[i],child_before[i]));
            for (auto *key : keys) {
                if (direct(**key)) continue;
                if ((kind==d::LogicalOperatorType::LOGICAL_WINDOW || kind==d::LogicalOperatorType::LOGICAL_DISTINCT) &&
                    (*key)->IsVolatile())
                    unavailable("volatile Window/Distinct key materialization is not connected");
                const auto type=(*key)->GetReturnType();
                const d::ColumnBinding binding(table,d::ProjectionIndex(expressions.size()));
                // RANGE endpoints embed their ORDER operand. Keep the live
                // endpoint bound to the same materialized value, not a second AST.
                const bool window_order=kind==d::LogicalOperatorType::LOGICAL_WINDOW &&
                    std::any_of(op->expressions.front()->Cast<d::BoundWindowExpression>().OrderBy().begin(),
                        op->expressions.front()->Cast<d::BoundWindowExpression>().OrderBy().end(),
                        [&](const d::BoundOrderByNode &order) { return &order.expression==key; });
                if (window_order) {
                    for (auto &item : op->expressions) {
                        auto &window=item->Cast<d::BoundWindowExpression>();
                        const auto range=[](d::WindowBoundary bound) {
                            return bound==d::WindowBoundary::EXPR_PRECEDING_RANGE ||
                                bound==d::WindowBoundary::EXPR_FOLLOWING_RANGE;
                        };
                        const d::BoundColumnRefExpression value(type,binding);
                        const d::Expression *operand = key->get();
                        // Binder may widen ORDER (e.g. DECIMAL) while endpoint
                        // arithmetic still consumes its original type. Reuse the
                        // one materialized value only when every cast is invertible.
                        while (d::BoundCastExpression::IsCast(*operand)) {
                            const auto &cast = operand->Cast<d::BoundFunctionExpression>();
                            const auto &child = d::BoundCastExpression::Child(cast);
                            if (d::BoundCastExpression::IsTryCast(cast) ||
                                !d::BoundCastExpression::CastIsInvertible(child.GetReturnType(), cast.GetReturnType())) {
                                operand = key->get(); break;
                            }
                            operand = &child;
                        }
                        const auto replace_order = [&](d::unique_ptr<d::Expression> &endpoint) {
                            auto replaced = d::ExpressionIterator::ReplaceExpression(*endpoint, **key, value);
                            if (operand != key->get()) {
                                auto original_type = d::BoundCastExpression::AddCastToType(
                                    *connection->context, value.Copy(), operand->GetReturnType());
                                replaced = d::ExpressionIterator::ReplaceExpression(*replaced, *operand, *original_type);
                            }
                            endpoint = std::move(replaced);
                        };
                        if (range(window.WindowStart()) && window.StartExpr()) replace_order(window.StartExprMutable());
                        if (range(window.WindowEnd()) && window.EndExpr()) replace_order(window.EndExprMutable());
                    }
                }
                expressions.push_back(std::move(*key));
                *key=d::make_uniq<d::BoundColumnRefExpression>(type,binding);
            }
            // split_windows already formed identical non-volatile key specs.
            // Their shared sort/partition definition uses the same computed slots.
            if (kind==d::LogicalOperatorType::LOGICAL_WINDOW) {
                const auto &first=op->expressions.front()->Cast<d::BoundWindowExpression>();
                for (size_t i=1;i<op->expressions.size();++i) {
                    auto &window=op->expressions[i]->Cast<d::BoundWindowExpression>();
                    require(window.OrderBy().size()==first.OrderBy().size(),"Window order group width changed");
                    // Partition equivalence ignores order and duplicate counts.
                    for (auto &partition : window.PartitionsMutable()) {
                        const auto found=std::find_if(window_partitions.begin(),window_partitions.end(),
                            [&](const auto &original) { return d::Expression::Equals(*partition,*original); });
                        require(found!=window_partitions.end(),"Window partition group changed");
                        partition=first.Partitions()[found-window_partitions.begin()]->Copy();
                    }
                    for (size_t j=0;j<first.OrderBy().size();++j)
                        window.OrderByMutable()[j].expression=first.OrderBy()[j].expression->Copy();
                }
            }
            auto projection=d::make_uniq<d::LogicalProjection>(table,std::move(expressions));
            projection->children.push_back(std::move(op->children[0]));projection->ResolveOperatorTypes();
            d::BindingReplacementGraph inputs;
            const auto projected=projection->GetColumnBindings();
            for (size_t i=0;i<child_before.size();++i)
                if (std::find(child_before.begin(),child_before.begin()+i,child_before[i])==child_before.begin()+i)
                    inputs.Add(child_before[i],projected[i]);
            op->children[0]=std::move(projection);
            d::ColumnBindingRewrite::ApplyToChild(op,0,child_before,inputs);
            op->ResolveOperatorTypes();
            // Only the consumer's original columns escape this construction.
            // Hidden keys remain available within its native region.
            d::vector<d::unique_ptr<d::Expression>> restore;
            for (size_t i=0;i<visible.size();++i)
                restore.push_back(d::make_uniq<d::BoundColumnRefExpression>(visible_types[i],inputs.Resolve(visible[i])));
            auto result=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(restore));
            result->children.push_back(std::move(op));result->ResolveOperatorTypes();op=std::move(result);
        }
        const auto after=op->GetColumnBindings();
        require(before.size()==after.size(),"key materialization changes output width");
        d::BindingReplacementGraph replacements;
        for (size_t i=0;i<before.size();++i)
            if (!(before[i]==after[i]) && std::find(before.begin(),before.begin()+i,before[i])==before.begin()+i)
                replacements.Add(before[i],after[i]);
        return replacements;
    }
    struct OrderDemand {
        d::BindingReplacementGraph replacements;
        d::vector<d::BoundOrderByNode> order;
    };
    static bool has_order(d::LogicalOperator &op) {
        if (op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_TOP_N) return true;
        for (auto &child : op.children) if (has_order(*child)) return true;
        return false;
    }
    OrderDemand retain_order_fields(d::unique_ptr<d::LogicalOperator> &op, d::Binder &binder) {
        const auto before = op->GetColumnBindings();
        const auto kind = op->type;
        const bool row_local = kind == d::LogicalOperatorType::LOGICAL_PROJECTION ||
            kind == d::LogicalOperatorType::LOGICAL_FILTER || kind == d::LogicalOperatorType::LOGICAL_LIMIT;
        d::vector<d::BoundOrderByNode> inherited;
        for (size_t side = 0; side < op->children.size(); ++side) {
            const auto public_bindings = op->children[side]->GetColumnBindings();
            auto demand = retain_order_fields(op->children[side],binder);
            const bool continuation = kind == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && side == 1;
            if (!row_local && !continuation) {
                // A new relational domain consumes a bag, not its input's SQL
                // order. Restore its original input signature before crossing it.
                auto &child = op->children[side];
                const auto actual = child->GetColumnBindings();
                d::vector<d::ColumnBinding> selected;
                for (const auto &binding : public_bindings) selected.push_back(demand.replacements.Resolve(binding));
                if (selected != actual) {
                    d::vector<d::unique_ptr<d::Expression>> expressions;
                    for (const auto &binding : selected) {
                        const auto found = std::find(actual.begin(),actual.end(),binding);
                        require(found != actual.end(), "order demand lost an original input column");
                        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[found-actual.begin()],binding));
                    }
                    auto prune = d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(expressions));
                    prune->children.push_back(std::move(child)); prune->ResolveOperatorTypes();
                    const auto restored = prune->GetColumnBindings();
                    order_stops.insert(prune.get()); child = std::move(prune);
                    demand.replacements = {};
                    for (size_t i = 0; i < public_bindings.size(); ++i) {
                        if (std::find(public_bindings.begin(),public_bindings.begin()+i,public_bindings[i]) == public_bindings.begin()+i)
                            demand.replacements.Add(public_bindings[i],restored[i]);
                    }
                }
                demand.order.clear();
            }
            d::ColumnBindingRewrite::ApplyToChild(op,side,public_bindings,demand.replacements);
            if ((row_local && side == 0) || continuation) inherited = std::move(demand.order);
        }
        op->ResolveOperatorTypes();
        OrderDemand result;
        if (kind == d::LogicalOperatorType::LOGICAL_ORDER_BY || kind == d::LogicalOperatorType::LOGICAL_TOP_N) {
            const auto &orders = kind == d::LogicalOperatorType::LOGICAL_ORDER_BY ?
                op->Cast<d::LogicalOrder>().orders : op->Cast<d::LogicalTopN>().orders;
            for (const auto &key : orders) result.order.push_back(key.Copy());
        } else result.order = std::move(inherited);
        if (!result.order.empty() && (kind == d::LogicalOperatorType::LOGICAL_FILTER || kind == d::LogicalOperatorType::LOGICAL_ORDER_BY)) {
            auto &map = kind == d::LogicalOperatorType::LOGICAL_FILTER ?
                op->Cast<d::LogicalFilter>().projection_map : op->Cast<d::LogicalOrder>().projection_map;
            const auto inputs = op->children.front()->GetColumnBindings();
            auto outputs = op->GetColumnBindings();
            for (const auto &key : result.order) {
                require(key.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                    "order demand requires a materialized key");
                const auto binding = key.expression->Cast<d::BoundColumnRefExpression>().Binding();
                if (std::find(outputs.begin(),outputs.end(),binding) != outputs.end()) continue;
                const auto found = std::find(inputs.begin(),inputs.end(),binding);
                require(found != inputs.end() && !map.empty(), "order key absent from its input selection");
                map.emplace_back(found-inputs.begin()); outputs.push_back(binding);
            }
        } else if (!result.order.empty() && kind == d::LogicalOperatorType::LOGICAL_PROJECTION) {
            const auto inputs = op->children.front()->GetColumnBindings();
            auto &projection = op->Cast<d::LogicalProjection>();
            for (auto &key : result.order) {
                require(key.expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
                    "order demand requires a materialized key");
                const auto binding = key.expression->Cast<d::BoundColumnRefExpression>().Binding();
                size_t slot = 0;
                for (; slot < projection.expressions.size(); ++slot) {
                    const auto &expression = projection.expressions[slot];
                    if (expression->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
                        expression->Cast<d::BoundColumnRefExpression>().Binding() == binding) break;
                }
                if (slot == projection.expressions.size()) {
                    const auto found = std::find(inputs.begin(),inputs.end(),binding);
                    require(found != inputs.end(), "projection order key absent from child");
                    projection.expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                        op->children.front()->types[found-inputs.begin()],binding));
                }
                key.expression = d::make_uniq<d::BoundColumnRefExpression>(key.expression->GetReturnType(),
                    d::ColumnBinding(projection.table_index,d::ProjectionIndex(slot)));
            }
        }
        op->ResolveOperatorTypes();
        const auto after = op->GetColumnBindings();
        require(after.size() >= before.size(), "order demand changed original output width");
        for (size_t i = 0; i < before.size(); ++i) {
            if (before[i] == after[i] || std::find(before.begin(),before.begin()+i,before[i]) != before.begin()+i) continue;
            result.replacements.Add(before[i],after[i]);
        }
        return result;
    }
    void normalize(d::unique_ptr<d::LogicalOperator> &op, bool keys_materialized=false) {
        for (auto &child : op->children) normalize(child,keys_materialized);
        if(op->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            auto &join=op->Cast<d::LogicalComparisonJoin>();
            const auto &right_input = *join.children[1];
            // DuckDB's correlated aggregate fallback carries its empty-input
            // value in a predicate-free LEFT join. The RHS always emits one row.
            if (join.join_type == d::JoinType::LEFT && join.conditions.empty() &&
                join.left_projection_map.empty() && join.right_projection_map.empty() && !join.filter_pushdown &&
                right_input.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
                right_input.children.size() == 1 &&
                right_input.children.front()->type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT &&
                native_query_detail::one_row_aggregate_product(right_input) &&
                !join.HasSideEffects() && !join.HasVolatileExpressions()) {
                const auto bindings = join.GetColumnBindings();
                const auto types = join.types;
                auto cross = d::make_uniq<d::LogicalCrossProduct>(
                    std::move(join.children[0]), std::move(join.children[1]));
                cross->ResolveOperatorTypes();
                require(cross->GetColumnBindings() == bindings && cross->types == types,
                    "scalar aggregate cross product changed output bindings/types");
                op = std::move(cross);
                return;
            }
            const bool right=join.join_type==d::JoinType::RIGHT_SEMI || join.join_type==d::JoinType::RIGHT_ANTI;
            const bool non_equi=!join.conditions.empty() && std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){
                return condition.IsComparison() && condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                    condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
            });
            // Before key materialization only pure inequalities are known to
            // need nested-loop execution. Afterwards mirror the actual Hash
            // key admission, so safe equality expressions retain their Hash plan.
            const bool unhashable=right && keys_materialized && !join.conditions.empty() &&
                std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}) &&
                std::none_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){
                    if(condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL &&
                        condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM)return false;
                    const auto &lhs=condition.GetLHS(),&rhs=condition.GetRHS();
                    return lhs.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                        rhs.GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF &&
                        lhs.GetReturnType()==rhs.GetReturnType() && native_join_hash_type(lhs.GetReturnType(),true);
                });
            if(right && (non_equi || unhashable) && !join.HasSideEffects() && !join.HasVolatileExpressions()) {
                const auto before=join.GetColumnBindings();const auto types=join.types;
                std::swap(join.children[0],join.children[1]);
                std::swap(join.left_projection_map,join.right_projection_map);
                for(auto &condition:join.conditions)condition.Swap();
                join.join_type=join.join_type==d::JoinType::RIGHT_SEMI?d::JoinType::SEMI:d::JoinType::ANTI;
                join.ResolveOperatorTypes();
                require(join.GetColumnBindings()==before && join.types==types,"right existence Join normalization changed output bindings/types");
            }
        }
        if (op->type != d::LogicalOperatorType::LOGICAL_TOP_N) return;
        const auto &top = op->Cast<d::LogicalTopN>();
        if (top.unpruned_offset.IsValid() || top.dynamic_filter ||
            top.limit > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
            top.offset > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
            unavailable("TopN scan pruning/dynamic filter or oversized slice");
    }
    native_physical::SharedRegionBuilder &shared_builder() {
        if (!shared_regions_) shared_regions_ = std::make_unique<native_physical::SharedRegionBuilder>(
            native_physical::SharedBuildContext{region_build_services(),
                [this](p::ValueId value, const d::LogicalType &type) {
                    const auto inserted = computational_types.emplace(value, type);
                    require(inserted.second || inserted.first->second.EqualsIncludingCollation(type),
                        "CTE occurrence changes computational type");
                }});
        return *shared_regions_;
    }
    std::optional<p::OutputRef> build_shared(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                           const std::vector<uint32_t> &path) {
        return shared_builder().build(op, draft, path);
    }

    native_physical::ClosedRegionBuilder &closed_builder() {
        if (!closed_regions_) closed_regions_ = std::make_unique<native_physical::ClosedRegionBuilder>(
            native_physical::ClosedBuildContext{*connection, buckets, closed_input_pushdown,
            evaluation, closed_grouping_outputs, count_finalizer, region_build_services(),
            [this](uint64_t index) { return shared_builder().contains(index); },
            [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
                return source(op, draft, path);
            },
            [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
                return build_shared(op, draft, path);
            },
            [this](d::LogicalOperator &op) {
                require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), "closed subquery proxy identity exhausted");
                NativeFragmentSource proxy;
                proxy.port = next_proxy++;
                proxy.identity = "physical-closed-input-" + std::to_string(session.value) + "-" + std::to_string(proxy.port);
                for (size_t i = 0; i < op.types.size(); ++i) {
                    proxy.names.push_back("__physical_input_" + std::to_string(i));
                    proxy.types.push_back(op.types[i]);
                }
                register_native_fragment_source(*connection, proxy);
                return proxy;
            },
            [this](p::RegionRef ref, p::GroupingSetsSpec spec) { regions.at(ref.region).info.grouping_sets = std::move(spec); },
            [this](d::LogicalOperator &op) -> std::optional<uint64_t> {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return {};
                const auto fixed = fixed_sources.find(sources.front().port);
                if (fixed == fixed_sources.end() || !fixed->second.statistics ||
                    !fixed->second.statistics->rows_known) return {};
                return fixed->second.statistics->rows;
            }});
        return *closed_regions_;
    }

    bool owns_subquery_expression(d::LogicalOperator &op) {
        return closed_builder().owns_subquery_expression(op);
    }
    bool closed_input(d::LogicalOperator &root, bool full_input, bool private_intermediates = false,
                  bool preserve_scalar_guards = false, bool retain_evaluation = false) {
        return closed_builder().closed_input(root, full_input, private_intermediates, preserve_scalar_guards, retain_evaluation);
    }
    bool evaluation_closure(d::LogicalOperator &op) {
        return closed_builder().evaluation_closure(op);
    }
    bool independent_ordered(d::LogicalOperator &root) {
        return closed_builder().independent_ordered(root);
    }
    bool private_aggregate_family(d::LogicalOperator &op) {
        return closed_builder().private_aggregate_family(op);
    }
    bool compressed_aggregate_family(d::LogicalOperator &op) {
        return closed_builder().compressed_aggregate_family(op);
    }
    bool global_aggregate_finalize_family(d::LogicalOperator &op) {
        return closed_builder().global_aggregate_finalize_family(op);
    }
    bool grouped_aggregate_finalize_family(d::LogicalOperator &op) {
        return closed_builder().grouped_aggregate_finalize_family(op);
    }
    bool needs_aggregate_demand_closure(d::LogicalOperator &op) {
        return closed_builder().needs_aggregate_demand_closure(op);
    }
    bool normalize_aggregate_demand_scope(d::unique_ptr<d::LogicalOperator> &root) {
        return closed_builder().normalize_aggregate_demand_scope(root);
    }
    bool aggregate_demand_closure(d::LogicalOperator &op) {
        return closed_builder().aggregate_demand_closure(op);
    }
    p::OutputRef closed_subquery(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                             const std::vector<uint32_t> &path,
                             const NativeQueryBlock *grouping = nullptr,
                             native_physical::ClosedRegionKind kind = native_physical::ClosedRegionKind::Subquery) {
        return closed_builder().closed_subquery(op, draft, path, grouping, kind,
            kind == native_physical::ClosedRegionKind::Subquery && complete_scalar_guards.count(&op));
    }
    p::OutputRef build_closed_grouping(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                    const std::vector<uint32_t> &path, const NativeQueryBlock &block) {
        return closed_builder().build_closed_grouping(op, draft, path, block);
    }
    bool private_grouping_state_family(d::LogicalOperator &root) {
        return closed_builder().private_grouping_state_family(root);
    }


    NativeRegionInput register_region_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft,
            const char *identity_prefix, const char *exhausted_message) {
        // Encoding normalizes query-wide proxy identities to bounded Task-local ports.
        require(next_proxy && next_proxy < std::numeric_limits<uint32_t>::max(), exhausted_message);
        NativeTaskSource source{next_proxy++, identity_prefix + std::to_string(session.value) + "-" +
            std::to_string(next_region), p::physical_wire_schema(draft.plan().output(parent).columns)};
        auto proxy = native_source_definition(source);
        const auto &columns = draft.plan().output(parent).columns;
        for (size_t i = 0; i < columns.size(); ++i) proxy.types[i] = computational_type(columns[i]);
        register_native_fragment_source(*connection, proxy);
        return {port, parent, std::move(proxy)};
    }

    NativeRegionInput state_input(p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
        return register_region_input(0, parent, draft, "physical-state-input-", "state region proxy identity exhausted");
    }

    NativeRegionInput range_input(uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
        return register_region_input(port, parent, draft, "physical-range-input-", "Range proxy identity exhausted");
    }

p::NodeDescription range_description(const std::vector<p::OutputRef> &parents, p::Columns columns,
        const p::DraftPhysicalPlan &draft, bool computation) {
    p::NodeDescription description;
    description.id = allocate_id<p::NodeId>(next_node);
    description.outputs = {output(std::move(columns))};
    if (computation) description.regions = {region_id()};
    description.logical.reason = "explicit ExistingNativeRangeV1 phase";
    for (size_t side = 0; side < parents.size(); ++side) {
        p::InputPort input; input.port = static_cast<uint32_t>(side); input.producer = parents[side];
        input.columns = draft.plan().output(parents[side]).columns;
        for (size_t i = 0; i < input.columns.size(); ++i)
            input.bindings.push_back({static_cast<uint32_t>(i),static_cast<uint32_t>(i),input.columns[i].value});
        description.inputs.push_back(std::move(input));
    }
    return description;
}
void remember_range(const p::NodeDescription &description, NativeLogicalPlan body,
        std::vector<NativeRegionInput> inputs, const d::vector<d::ColumnBinding> &logical_bindings) {
    NativeRegionInfo info{description.regions.front(),description.id,
        description.outputs,std::move(inputs),{}};
    native_physical::bind_region_inputs(info, description, *body.root);
    remember(std::move(info),std::move(body),logical_bindings);
}

#include "physical_rewrite.inc"
#include "physical_offset.inc"
#include "physical_generator.inc"
    bool proven_window_parameter(const d::Expression &expression) const {
        if (expression.IsVolatile() || !expression.IsConsistent()) return false;
        if (!expression.CanThrow()) return true;
        if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION) return false;
        const auto &call = expression.Cast<d::BoundFunctionExpression>();
        const auto &function = call.Function();
        if (function.HasBindLambdaCallback()) return false;
        for (const auto &child : call.GetChildren()) if (!proven_window_parameter(*child)) return false;
        if (function.GetErrorMode() == d::FunctionErrors::CANNOT_ERROR) return true;
        // The pinned integral modulo wrapper can fail only for zero or
        // signed-minimum / -1. A fixed divisor excluding both is total;
        // retain the original native call and every finite-demand guard.
        const auto name = function.GetName().GetIdentifierName();
        if ((name != "%" && name != "mod") ||
            function.GetCatalogName() != d::Identifier("system") ||
            function.GetSchemaName() != d::Identifier("main") || call.GetChildren().size() != 2 || call.BindInfo()) return false;
        const auto &left = *call.GetChildren()[0], &right = *call.GetChildren()[1];
        const auto type = left.GetReturnType();
        if (type != right.GetReturnType() || type.HasAlias() ||
            (type != d::LogicalType::TINYINT && type != d::LogicalType::SMALLINT &&
             type != d::LogicalType::INTEGER && type != d::LogicalType::BIGINT) ||
            right.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT) return false;
        const auto &divisor = right.Cast<d::BoundConstantExpression>().GetValue();
        if (divisor.IsNull()) return false;
        const auto number = divisor.GetValue<int64_t>();
        if (!number || number == -1) return false;
        bool builtin = false;
        connection->context->RunFunctionInTransaction([&] {
            auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection->context,
                d::QualifiedName("system", "main", function.GetName()));
            builtin = function.GetDefinition() == entry.functions.GetFunctionByArguments(*connection->context, {type, type});
        });
        return builtin;
    }
#include "physical_global_window.inc"
    native_physical::RegionBuildServices region_build_services() {
        return {
            [this] { return allocate_id<p::NodeId>(next_node); },
            [this] { return allocate_id<p::ValueId>(next_value); },
            [this] { return region_id(); },
            [this](p::Columns columns) { return output(std::move(columns)); },
            [this](NativeRegionInfo info, NativeLogicalPlan plan, const d::vector<d::ColumnBinding> &bindings) {
                remember(std::move(info), std::move(plan), bindings);
            },
            [this](const p::PhysicalNode &node) { freeze_computation(node); },
            [this](d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path) {
                return build(op, draft, std::move(path));
            },
            [this](const d::Expression &expression, d::LogicalOperator &child, p::OutputRef parent,
                   const p::DraftPhysicalPlan &draft) { return value_ref(expression, child, parent, draft); },
            [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) { return relational(op, parents, draft, path); }
        };
    }
    std::optional<p::OutputRef> build_range_sort(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                               const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data={}) {
        native_physical::RangeBuildContext context{*connection, buckets, region_build_services(),
            [this](uint32_t port, p::OutputRef parent, const p::DraftPhysicalPlan &draft) {
                return range_input(port, parent, draft);
            },
            [this](d::LogicalOperator &op, const std::vector<p::OutputRef> &parents, const p::DraftPhysicalPlan &draft) {
                return inherited_columns(op, parents, draft);
            },
            [this](p::OutputRef output, p::SortKeys keys, const p::Columns &columns) {
                semantic_order[output] = remap_order(std::move(keys), output, columns);
            },
            [this](NativeRegionInfo info, NativeLogicalPlan plan) {
                require(info.ref.session == session, "foreign Range route region");
                const auto id = info.ref.region;
                require(regions.emplace(id, Region{std::move(info), std::move(plan)}).second,
                    "duplicate Range route region");
            }};
        return native_physical::build_range_sort(context, op, draft, path, existing_data);
    }
    void record_group_size(d::LogicalAggregate &aggregate, p::DraftPhysicalPlan &draft, p::OutputRef output) {
        if (aggregate.grouping_sets.size() > 1 || !aggregate.grouping_functions.empty() ||
            (!aggregate.grouping_sets.empty() && aggregate.grouping_sets.front().size() != aggregate.groups.size()) ||
            aggregate.group_stats.size() != aggregate.groups.size()) return;
        uint64_t groups = 1;
        for (const auto &stats : aggregate.group_stats) {
            if (!stats) return;
            using T = d::LogicalTypeId;
            switch (stats->GetType().id()) {
            case T::TINYINT: case T::SMALLINT: case T::INTEGER: case T::BIGINT:
            case T::UTINYINT: case T::USMALLINT: case T::UINTEGER: break;
            default: return;
            }
            if (!d::NumericStats::HasMinMax(*stats)) return;
            const auto low = d::NumericStats::Min(*stats).GetValue<int64_t>();
            const auto high = d::NumericStats::Max(*stats).GetValue<int64_t>();
            if (high < low) return;
            const auto span = static_cast<uint64_t>(high) - static_cast<uint64_t>(low);
            // Reserve a NULL group even when the input range is non-NULL.
            if (span > UINT64_MAX - 2 || groups > UINT64_MAX / (span + 2)) return;
            groups *= span + 2;
        }
        draft.set_estimate(output, p::with_physical_cardinality({}, groups,
            draft.plan().output(output).columns, "duckdb-2.0.0/group-key-range"));
    }
    native_physical::AggregateBuildContext aggregate_build_context() {
        return {*connection, buckets, region_build_services(),
            [this](p::OutputRef parent, const p::DraftPhysicalPlan &draft) { return state_input(parent, draft); }};
    }
    std::optional<p::OutputRef> build_state_aggregate(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
                                                    const std::vector<uint32_t> &path, std::optional<p::OutputRef> existing_data = {}, bool preserve_state = false) {
        auto context = aggregate_build_context();
        return native_physical::build_state_aggregate(context, op, draft, path, existing_data, preserve_state);
    }
    p::OutputRef local_set_candidates(d::LogicalOperator &child, p::OutputRef parent,
            p::DraftPhysicalPlan &draft, const std::vector<uint32_t> &path) {
        if (!state_aggregates || buckets <= 1 || child.types.empty() ||
            !std::all_of(child.types.begin(), child.types.end(), [](const auto &type) {
                return native_join_hash_type(type, true);
            })) return parent;
        d::unique_ptr<d::LogicalAggregate> groups;
        connection->context->RunFunctionInTransaction([&] {
            const auto group_index = rewrite_table_index(child);
            d::vector<d::unique_ptr<d::Expression>> aggregates;
            groups = d::make_uniq<d::LogicalAggregate>(group_index,
                d::TableIndex(group_index.index + 1), std::move(aggregates));
            const auto bindings = child.GetColumnBindings();
            for (size_t i = 0; i < child.types.size(); ++i)
                groups->groups.push_back(d::make_uniq<d::BoundColumnRefExpression>(child.types[i], bindings[i]));
            groups->children.push_back(child.Copy(*connection->context));
            groups->ResolveOperatorTypes();
        });
        if (!native_physical::local_groups_eligible(*groups)) return parent;
        auto context = aggregate_build_context();
        return native_physical::build_local_group_candidates(context, *groups, parent, draft, path);
    }
    static void validate_slice_bound(uint64_t limit, uint64_t offset) {
        constexpr auto max_bound = uint64_t(INT64_MAX);
        if (offset > max_bound || limit > max_bound - offset)
            unavailable("LIMIT + OFFSET exceeds INT64_MAX");
    }
    p::OutputRef build_distributed_topn(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path) {
        const auto &top=op.Cast<d::LogicalTopN>();
        auto child_path=path;child_path.push_back(0);
        const auto parent=build(*op.children.front(),draft,std::move(child_path));
        d::unique_ptr<d::LogicalOperator> local;
        connection->context->RunFunctionInTransaction([&] {
            local=op.Copy(*connection->context);
            auto &candidate=local->Cast<d::LogicalTopN>();candidate.limit=top.limit+top.offset;candidate.offset=0;
            local->ResolveOperatorTypes();
        });
        auto description=describe(*local,{parent},inherited_columns(*local,{parent},draft),draft);
        description.inputs.front().domain=p::ConsumptionDomain::PerPartition;
        p::TopNSpec spec;spec.order.scope=p::OrderScope::PartitionLocal;
        spec.slice.limit=top.limit+top.offset;spec.slice.role=p::SliceRole::LocalCandidate;
        for(const auto &key:local->Cast<d::LogicalTopN>().orders) {
            const auto value=value_ref(*key.expression,*local->children.front(),parent,draft);
            spec.order.keys.push_back({value,key.type==d::OrderType::DESCENDING,
                key.null_order==d::OrderByNullType::NULLS_FIRST,comparison(key.expression->GetReturnType())});
        }
        spec.slice.required_order=spec.order.keys;
        const p::OutputRef candidate{description.id,0};
        cut_region(*local,description,path);
        auto node=std::make_unique<p::TopNNode>(description,std::move(spec));
        freeze_computation(*node);draft.add_node(std::move(node));
        // Local candidates have one explicit, complete global consumer even
        // when the current input happens to have only one physical partition.
        auto gather=range_description({candidate},draft.plan().output(candidate).columns,draft,false);
        p::ExchangeSpec exchange;exchange.mode=p::ExchangeMode::Gather;exchange.buckets=1;
        const p::OutputRef gathered{gather.id,0};
        draft.add_node(std::make_unique<p::ExchangeNode>(std::move(gather),std::move(exchange)));
        // The final original TopN owns OFFSET and the full requested ordering.
        return relational(op,{gathered},draft,path);
    }
    p::OutputRef build_distributed_limit(d::LogicalOperator &op, p::DraftPhysicalPlan &draft,
            const std::vector<uint32_t> &path) {
        const auto &limit = op.Cast<d::LogicalLimit>();
        const auto count = limit.limit_val.GetConstantValue();
        const auto offset = limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE ?
            limit.offset_val.GetConstantValue() : 0;
        auto child_path = path; child_path.push_back(0);
        const auto parent = build(*op.children.front(), draft, std::move(child_path));
        d::unique_ptr<d::LogicalOperator> local;
        connection->context->RunFunctionInTransaction([&] {
            local = op.Copy(*connection->context);
            auto &candidate = local->Cast<d::LogicalLimit>();
            candidate.limit_val = d::BoundLimitNode::ConstantValue(count + offset);
            candidate.offset_val = d::BoundLimitNode::ConstantValue(0);
            local->ResolveOperatorTypes();
        });
        auto description = describe(*local, {parent}, inherited_columns(*local,{parent},draft), draft);
        description.inputs.front().domain = p::ConsumptionDomain::PerPartition;
        p::SliceSpec spec; spec.limit = count + offset; spec.role = p::SliceRole::LocalCandidate;
        spec.required_order = semantic_order[parent];
        const p::OutputRef candidate{description.id,0};
        semantic_order[candidate] = remap_order(spec.required_order,candidate,description.outputs.front().columns);
        cut_region(*local,description,path);
        auto node = std::make_unique<p::LimitNode>(description,std::move(spec));
        freeze_computation(*node); draft.add_node(std::move(node));
        // Global OFFSET is applied exactly once, after gathering bounded candidates.
        return relational(op,{candidate},draft,path);
    }
    p::OutputRef build(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path = {}) {
        const auto output = build_node(op,draft,std::move(path));
        built_outputs[&op] = output;
        if (native_scalar_input(op)) scalar_outputs.insert(output);
        return output;
    }
    p::OutputRef build_node(d::LogicalOperator &op, p::DraftPhysicalPlan &draft, std::vector<uint32_t> path) {
        if (path.size() > 256) unavailable("native region depth limit");
        if(op.type==d::LogicalOperatorType::LOGICAL_GET && op.children.empty()) {
            const auto sources=native_fragment_sources(op);
            if(sources.size()==1){const auto found=rewrite_inputs.find(sources[0].port);
                if(found!=rewrite_inputs.end())return rewritten_source(op,found->second,draft);}
        }
        // A self-contained subquery root owns its local CTE producers and
        // consumers. Do not materialize their dummy/VALUES seeds as external
        // shared inputs before selecting the independent evaluation domain.
        if (path.empty() && native_subquery_graph(op) && native_fragment_sources(op).empty() &&
            closed_input(op, true, true, true))
            return closed_subquery(op, draft, path);
        if (path.empty() && independent_ordered(op))
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::IndependentOrdered);
        if (range_sort && op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            auto ranged = build_range_sort(op, draft, path);
            if (ranged) return *ranged;
        }
        if (closed_grouping && !building_closed_grouping && op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY &&
            op.type != d::LogicalOperatorType::LOGICAL_TOP_N && op.type != d::LogicalOperatorType::LOGICAL_LIMIT) {
            building_closed_grouping = true;
            auto result = build_closed_grouping(op, draft, path, *closed_grouping);
            building_closed_grouping = false;
            return result;
        }
        // Optimizer-generated state cascades use ordinary typed PP boundaries.
        if (private_aggregate_family(op))
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::PrivateAggregate);
        const auto demand = evaluation.outputs.find(&op);
        if (demand != evaluation.outputs.end() &&
            demand->second.kind == native_query_detail::DemandKind::Complete &&
            needs_aggregate_demand_closure(op) && aggregate_demand_closure(op))
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::AggregateDemand);
        if (global_aggregate_finalize_family(op) && (!state_aggregates || !state_aggregate_subtree_eligible(op)))
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::GlobalAggregateFinalize);
        if (grouped_aggregate_finalize_family(op) && (!state_aggregates || !state_aggregate_subtree_eligible(op)))
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::GroupedAggregateFinalize);
        if (evaluation.closures.count(&op)) {
            if (!evaluation_closure(op))
                unavailable("evaluation demand cannot be closed at this materialization boundary");
            return closed_subquery(op, draft, path, nullptr, native_physical::ClosedRegionKind::Evaluation);
        }
        if (auto shared = build_shared(op, draft, path)) return *shared;
        // A downstream relational consumer does not own the child's Delim/
        // MARK/SINGLE evaluation domain. Cut the closed child at its output,
        // then give the consumer its ordinary distribution/state requirements.
        const auto ordinary_comparison_join=[&] {
            if(op.type!=d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)return false;
            switch(op.Cast<d::LogicalComparisonJoin>().join_type) {
            case d::JoinType::INNER: case d::JoinType::LEFT: case d::JoinType::RIGHT:
            case d::JoinType::OUTER: case d::JoinType::SEMI: case d::JoinType::ANTI:
            case d::JoinType::RIGHT_SEMI: case d::JoinType::RIGHT_ANTI:return true;
            default:return false;
            }
        };
        const bool subquery_consumer=!op.children.empty() &&
            (ordinary_comparison_join() ||
             (op.type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT &&
              !op.HasSideEffects() && !op.HasVolatileExpressions()) ||
             op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
             op.type==d::LogicalOperatorType::LOGICAL_WINDOW || op.type==d::LogicalOperatorType::LOGICAL_DISTINCT ||
             op.type==d::LogicalOperatorType::LOGICAL_UNION || op.type==d::LogicalOperatorType::LOGICAL_INTERSECT ||
             op.type==d::LogicalOperatorType::LOGICAL_EXCEPT) &&
            !owns_subquery_expression(op);
        if (!subquery_consumer && !separable_scalar_ancestors.count(&op) && native_subquery_graph(op) && op.type != d::LogicalOperatorType::LOGICAL_ORDER_BY &&
            op.type != d::LogicalOperatorType::LOGICAL_TOP_N && op.type != d::LogicalOperatorType::LOGICAL_LIMIT &&
            ((op.type != d::LogicalOperatorType::LOGICAL_PROJECTION && op.type != d::LogicalOperatorType::LOGICAL_FILTER) ||
                owns_subquery_expression(op)))
            return closed_subquery(op, draft, path);
        if (global_windows && op.type == d::LogicalOperatorType::LOGICAL_WINDOW) {
            if (auto aggregate = select_global_aggregate_window(op))
                return build_global_aggregate_window(op, *aggregate, draft, path);
            if (const auto rank = select_global_rank_window(op))
                return build_global_rank_window(op, *rank, draft, path);
            if (const auto *ntile = select_global_dynamic_ntile(op))
                return build_global_dynamic_ntile(op, *ntile, draft, path);
            if (const auto *navigation = select_global_navigation_window(op))
                return build_global_navigation_window(op, *navigation, draft, path);
            if (const auto bounded = select_global_bounded_window(op))
                return build_global_bounded_window(op, *bounded, draft, path);
            if (const auto state_frame = select_global_state_frame_window(op))
                return build_global_state_frame_window(op, *state_frame, draft, path);
            if (const auto framed_value = select_global_framed_value_window(op))
                return build_global_framed_value_window(op, *framed_value, draft, path);
            if (const auto cumulative = select_global_cumulative_window(op))
                return build_global_cumulative_window(op, *cumulative, draft, path);
        }
        if (state_aggregates && op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            auto &aggregate = op.Cast<d::LogicalAggregate>();
            if (aggregate.expressions.empty()) {
                if (native_physical::local_groups_eligible(aggregate)) {
                    auto context = aggregate_build_context();
                    const auto result = native_physical::build_local_group_phases(context, aggregate, draft, path);
                    record_group_size(aggregate, draft, result);
                    return result;
                }
            } else if (std::none_of(aggregate.expressions.begin(), aggregate.expressions.end(),
                    [](const auto &expression) { return expression->GetReturnType().IsAggregateState(); })) {
                // An ineligible state path falls through to the ordinary relational constructor.
                if (native_physical::state_aggregate_eligible(aggregate)) {
                    auto context = aggregate_build_context();
                    const auto result = native_physical::build_aggregate_state_phases(context, aggregate, draft, path);
                    record_group_size(aggregate, draft, result);
                    return result;
                }
            } else if (const auto phased = build_state_aggregate(op, draft, path)) {
                record_group_size(aggregate, draft, *phased);
                return *phased;
            }
        }
        if (op.type == d::LogicalOperatorType::LOGICAL_TOP_N) {
            const auto &top = op.Cast<d::LogicalTopN>();
            validate_slice_bound(top.limit, top.offset);
            if (distributed_topn && top.limit > 0) return build_distributed_topn(op, draft, path);
        }
        if (op.type == d::LogicalOperatorType::LOGICAL_LIMIT) {
            const auto &limit = op.Cast<d::LogicalLimit>();
            if (!limit.unpruned_offset.IsValid() && limit.limit_val.Type()==d::LimitNodeType::UNSET &&
                (limit.offset_val.Type()==d::LimitNodeType::UNSET || limit.offset_val.Type()==d::LimitNodeType::CONSTANT_VALUE))
                return build_distributed_offset(op,draft,path);
            if (!limit.unpruned_offset.IsValid() && limit.limit_val.Type() == d::LimitNodeType::CONSTANT_VALUE &&
                (limit.offset_val.Type() == d::LimitNodeType::UNSET || limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE)) {
                const auto count = limit.limit_val.GetConstantValue();
                const auto offset = limit.offset_val.Type() == d::LimitNodeType::CONSTANT_VALUE ? limit.offset_val.GetConstantValue() : 0;
                validate_slice_bound(count, offset);
                if (count > 0) return build_distributed_limit(op, draft, path);
            }
        }
        const bool generator = op.type == d::LogicalOperatorType::LOGICAL_GET && native_generator_graph(op);
        if (generator) {
            if (const auto selection = select_seeded_generator_slices(op))
                return build_seeded_generator_slices(op, *selection, draft, path);
        }
        if (op.type == d::LogicalOperatorType::LOGICAL_GET && !generator) return source(op, draft, path);
        if (op.type == d::LogicalOperatorType::LOGICAL_DUMMY_SCAN || op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
            require(op.children.empty(), "source-free leaf has children");
            p::Columns columns; const auto types = boundary_types(op);
            // An actual EmptyResult emits no values, including NULLs. DummyScan
            // still emits one seed row and must retain its conservative proof.
            const bool nullable = op.type != d::LogicalOperatorType::LOGICAL_EMPTY_RESULT;
            for (size_t i = 0; i < types.size(); ++i) columns.push_back({allocate_id<p::ValueId>(next_value),
                "__seed_" + std::to_string(i), types[i], nullable, op.type==d::LogicalOperatorType::LOGICAL_DUMMY_SCAN ?
                    p::ValueRole::RowWitness : (row_witnesses.count(op.GetColumnBindings()[i]) ?
                        p::ValueRole::RowWitness : boundary_role(op.types[i])), comparison(op.types[i])});
            auto description = describe(op, {}, std::move(columns), draft);
            const p::OutputRef result{description.id, 0};
            cut_region(op, description, path);
            p::PhysicalNodePtr node;
            if (op.type == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
                node = std::make_unique<p::EmptyNode>(description, p::EmptySpec{});
            } else {
                p::SingleRegionSpec spec; spec.computation = description.regions.front();
                node = std::make_unique<p::SingleRegionNode>(description, std::move(spec));
            }
            freeze_computation(*node);
            draft.add_node(std::move(node));
            return result;
        }
        const bool local_op = op.type == d::LogicalOperatorType::LOGICAL_FILTER ||
            op.type == d::LogicalOperatorType::LOGICAL_PROJECTION;
        const bool extended_op = generator || op.type == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET ||
            op.type == d::LogicalOperatorType::LOGICAL_DISTINCT || op.type == d::LogicalOperatorType::LOGICAL_WINDOW ||
            op.type == d::LogicalOperatorType::LOGICAL_UNION || op.type == d::LogicalOperatorType::LOGICAL_INTERSECT ||
            op.type == d::LogicalOperatorType::LOGICAL_EXCEPT || op.type == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
            op.type == d::LogicalOperatorType::LOGICAL_ANY_JOIN;
        const bool unary = op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
            op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY || op.type == d::LogicalOperatorType::LOGICAL_TOP_N || op.type == d::LogicalOperatorType::LOGICAL_LIMIT;
        const bool join = op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN;
        if (!extended_op && ((!local_op && !unary && !join) || op.children.size() != (join ? 2U : 1U)))
            unavailable(op.GetName() + " physical constructor is not connected");
        std::vector<p::OutputRef> parents;
        for (size_t i = 0; i < op.children.size(); ++i) {
            auto child_path = path; child_path.push_back(static_cast<uint32_t>(i));
            parents.push_back(build(*op.children[i], draft, std::move(child_path)));
        }
        // DISTINCT is duplicate-insensitive, but ALL set operations consume
        // multiplicities. Reuse the existing map grouping phase only before
        // complete final DISTINCT/set evaluation, after the producer was built.
        bool set_candidates = false;
        if (op.type == d::LogicalOperatorType::LOGICAL_DISTINCT) {
            const auto &distinct = op.Cast<d::LogicalDistinct>();
            set_candidates = distinct.distinct_type == d::DistinctType::DISTINCT && !distinct.order_by &&
                distinct.distinct_targets.size() == op.children.front()->types.size();
            d::vector<d::ColumnBinding> targets;
            for (const auto &target : distinct.distinct_targets) {
                if (target->GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
                    target->Cast<d::BoundColumnRefExpression>().Depth()) { set_candidates = false; break; }
                const auto binding = target->Cast<d::BoundColumnRefExpression>().Binding();
                if (std::find(targets.begin(), targets.end(), binding) == targets.end()) targets.push_back(binding);
            }
            const auto bindings = op.children.front()->GetColumnBindings();
            set_candidates = set_candidates && targets.size() == bindings.size() &&
                std::all_of(bindings.begin(), bindings.end(), [&](const auto &binding) { return std::find(targets.begin(), targets.end(), binding) != targets.end(); });
        } else if (op.type == d::LogicalOperatorType::LOGICAL_INTERSECT || op.type == d::LogicalOperatorType::LOGICAL_EXCEPT)
            set_candidates = !op.Cast<d::LogicalSetOperation>().setop_all;
        if (set_candidates) for (size_t i = 0; i < parents.size(); ++i) {
            auto child_path = path; child_path.push_back(static_cast<uint32_t>(i));
            parents[i] = local_set_candidates(*op.children[i], parents[i], draft, child_path);
        }
        if(op.type==d::LogicalOperatorType::LOGICAL_WINDOW) {
            const auto candidate=window_limits.find(&op);
            if(candidate!=window_limits.end())parents[0]=window_candidates(op,parents[0],draft,path,candidate->second);
        }
        if (extended_op) return extended(op, parents, draft, path);
        if (local_op) return local(op, parents.front(), draft, path);
        const auto result = relational(op, parents, draft, path);
        if (op.type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
            record_group_size(op.Cast<d::LogicalAggregate>(), draft, result);
        return result;
    }
    static bool same_columns(const p::Columns &a, const p::Columns &b) {
        if (a.size() != b.size()) return false;
        for (size_t i = 0; i < a.size(); ++i)
            if (a[i].value != b[i].value || !a[i].type.EqualsIncludingCollation(b[i].type) || a[i].nullable != b[i].nullable || a[i].role != b[i].role ||
                a[i].comparison.domain != b[i].comparison.domain || a[i].comparison.collation != b[i].comparison.collation ||
                a[i].comparison.nulls_equal != b[i].comparison.nulls_equal || a[i].comparison.nans_equal != b[i].comparison.nans_equal || a[i].comparison.decoded_type != b[i].comparison.decoded_type) return false;
        return true;
    }
    static bool same_slots(const std::vector<p::SlotBinding> &a, const std::vector<p::SlotBinding> &b) {
        if (a.size() != b.size()) return false;
        for (const auto &x : a) {
            const auto found = std::find_if(b.begin(),b.end(),[&](const p::SlotBinding &y) { return x.target_ordinal == y.target_ordinal; });
            if (found == b.end() || x.source_ordinal != found->source_ordinal || x.value != found->value) return false;
        }
        return true;
    }
    void check_shared_request(const p::FragmentRequest &request) const {
        const auto frozen = shared_snapshots.find(request.node.id);
        require(frozen != shared_snapshots.end() && request.selected_node && request.selected_node->id() == request.node.id &&
            request.selected_node->kind() == request.kind && p::same_region_computation(*frozen->second,*request.selected_node),
            "shared contract differs from frozen computation");
        p::PhysicalNodePtr actual;
        if (request.kind == p::PhysicalNodeKind::SharedBoundary)
            actual = std::make_unique<p::SharedBoundaryNode>(request.node,dynamic_cast<const p::SharedBoundaryNode &>(*request.selected_node).parameters());
        else actual = std::make_unique<p::SharedReadNode>(request.node,dynamic_cast<const p::SharedReadNode &>(*request.selected_node).parameters());
        require(p::same_region_computation(*frozen->second,*actual) && request.inputs.size() == 1,
            "shared descriptor differs from frozen computation");
        const auto &declared = request.selected_node->inputs().front();
        const auto &described = request.node.inputs.front(); const auto &input = request.inputs.front();
        require(declared.producer == described.producer && input.producer == declared.producer && input.port == declared.port &&
            same_slots(declared.bindings,described.bindings) && same_slots(input.bindings,declared.bindings) &&
            same_columns(input.columns,declared.columns) && same_columns(input.source_columns,declared.columns),
            "shared input view differs from selected slots");
    }
    void check_union_request(const p::FragmentRequest &request) const {
        if (request.kind != p::PhysicalNodeKind::UnionAll) {
            require(!request.union_phase,"Union phase attached to another computation"); return;
        }
        require(request.union_phase && request.selected_node && request.selected_node->kind() == request.kind &&
            request.selected_node->id() == request.node.id && request.inputs.size() == (*request.union_phase==p::UnionFragmentPhase::PartitionLocal?request.selected_node->inputs().size():1) && request.node.regions.empty(),
            "Union computation requires an explicit selected phase");
        const auto &selected = *request.selected_node;
        if(*request.union_phase==p::UnionFragmentPhase::PartitionLocal) {
            for(size_t i=0;i<request.inputs.size();++i) require(
                request.inputs[i].port==selected.inputs()[i].port &&
                request.inputs[i].producer==selected.inputs()[i].producer &&
                same_columns(request.inputs[i].columns,selected.inputs()[i].columns) &&
                same_slots(request.inputs[i].bindings,selected.inputs()[i].bindings),"local Union input differs");
            require(same_columns(request.node.outputs[0].columns,selected.outputs()[0].columns),"local Union output differs");
            return;
        }
        const auto &input = request.inputs.front();
        require(request.node.outputs[0].dataset == selected.outputs()[0].dataset &&
            same_columns(request.node.outputs[0].columns,selected.outputs()[0].columns),"Union output differs from selected computation");
        const auto branch = std::find_if(selected.inputs().begin(),selected.inputs().end(),
            [&](const p::InputPort &port) { return port.port == input.port && port.producer == input.producer; });
        require(branch != selected.inputs().end(),"Union phase has no declared branch anchor");
        if (*request.union_phase == p::UnionFragmentPhase::BranchProjection) {
            require(!request.public_result && same_columns(input.columns,branch->columns) && same_slots(input.bindings,branch->bindings),
                "Union branch projection differs from selected slots");
        } else {
            require(*request.union_phase == p::UnionFragmentPhase::Concatenate && input.ordering.empty() &&
                same_columns(input.columns,selected.outputs()[0].columns) && same_columns(input.source_columns,input.columns),
                "Union concatenation requires normalized intermediate columns");
            require(input.bindings.size() == input.columns.size(),"Union concatenation mapping width differs");
            for (size_t i = 0; i < input.columns.size(); ++i)
                require(input.bindings[i].source_ordinal == i && input.bindings[i].target_ordinal == i &&
                    input.bindings[i].value == input.columns[i].value,"Union concatenation mapping is not identity");
        }
    }
    static void check_range_request(const p::FragmentRequest &request) {
        if (request.kind != p::PhysicalNodeKind::RangeBounds && request.kind != p::PhysicalNodeKind::RangeSummary && request.kind != p::PhysicalNodeKind::RangeRoute) return;
        require(request.selected_node && request.range,"Range computation contract is missing");
        const auto &range = *request.range; p::SortKeys keys; uint32_t buckets;
        if (request.kind == p::PhysicalNodeKind::RangeBounds) {
            const auto &spec = dynamic_cast<const p::RangeBoundsNode &>(*request.selected_node).parameters();
            require(range.role == (spec.phase==p::BoundsPhase::Partial?NativeRangeRole::PartialBounds:
                spec.phase==p::BoundsPhase::Final?NativeRangeRole::FinalBounds:NativeRangeRole::Bounds) && range.data_port == request.node.inputs[0].port &&
                range.sampled==(spec.algorithm==p::BoundsAlgorithm::SampledRangeV1) && range.bounds_port == 0 && range.bucket_column == 0,"Range Bounds role differs from selected computation");
            keys = spec.order; buckets = spec.buckets;
        } else {
            const auto &spec = dynamic_cast<const p::RangeRouteNode &>(*request.selected_node).parameters();
            const auto &columns = request.node.outputs[0].columns;
            const auto bucket = std::find_if(columns.begin(),columns.end(),[&](const p::PhysicalColumn &c) { return c.value == spec.bucket_output; });
            require(bucket != columns.end() && range.role == NativeRangeRole::Route && range.data_port == request.node.inputs[0].port &&
                range.sampled==spec.sampled && range.bounds_port == request.node.inputs[1].port && range.bucket_column == static_cast<uint32_t>(bucket-columns.begin()),
                "Range Route role differs from selected computation");
            keys = spec.order; buckets = spec.buckets;
        }
        require(!keys.empty() && range.key_type_identity==keys.front().comparison.domain && range.buckets == buckets && range.keys.size() == keys.size(),"Range slice differs from selected computation");
        for (size_t i = 0; i < keys.size(); ++i)
            require(range.keys[i].column_index == keys[i].value.ordinal && range.keys[i].descending == keys[i].descending &&
                range.keys[i].nulls_first == keys[i].nulls_first,"Range key differs from selected computation");
    }
    p::EncodedPhysicalFragment encode(const p::FragmentRequest &request) {
        require(request.identity == identity && request.session == session, "fragment request belongs to another plan/session");
        require(request.node.outputs.size() == 1, "fragment request output arity differs");
        if (request.kind == p::PhysicalNodeKind::SharedBoundary || request.kind == p::PhysicalNodeKind::SharedRead)
            check_shared_request(request);
        require((request.kind==p::PhysicalNodeKind::GlobalRank)==bool(request.rank),"GlobalRank request capability differs from kind");
        require((request.kind==p::PhysicalNodeKind::Offset)==bool(request.offset),"Offset request capability differs from selected kind");
        if(request.range && request.range->role==NativeRangeRole::Sort) {
            require(request.selected_node && request.kind==p::PhysicalNodeKind::Sort,"Range output proof requires selected Sort");
            const auto &sort=dynamic_cast<const p::SortNode &>(*request.selected_node).parameters();
            std::vector<NativeTopNKey> expected;
            if(!request.public_result)for(const auto &key:sort.keys) {
                const auto &columns=request.selected_node->outputs()[0].columns;
                const auto found=std::find_if(columns.begin(),columns.end(),[&](const auto &column){return column.value==key.value.value;});
                if(found==columns.end()){expected.clear();break;}
                expected.push_back({static_cast<uint32_t>(found-columns.begin()),key.descending,key.nulls_first});
            }
            require(request.range->output_keys.empty() || request.range->output_keys==expected,"Range request changed retained output keys");
        }
        if(request.kind==p::PhysicalNodeKind::PartitionedNestedLoopJoin) {
            require(request.selected_node && request.partition_pairs==
                dynamic_cast<const p::PartitionedNestedLoopJoinNode &>(*request.selected_node).parameters().cartesian,
                "Cartesian request differs from selected distribution");
        }
        check_union_request(request);
        if (request.public_result) validate_schema(request.output_schema);
        else validate_storage_schema(request.output_schema);
        const auto expected_schema = p::physical_wire_schema(request.node.outputs.front().columns);
        std::vector<uint32_t> result_slots(request.output_schema.size());
        require(request.public_result ? request.result_bindings.size() == result_slots.size() :
            (request.result_bindings.empty() && expected_schema.size() == result_slots.size()),
            "fragment output slot/type/nullability differs");
        for (size_t target = 0; target < result_slots.size(); ++target) {
            uint32_t source = static_cast<uint32_t>(target);
            if (request.public_result) {
                const auto binding = std::find_if(request.result_bindings.begin(), request.result_bindings.end(),
                    [&](const p::SlotBinding &b) { return b.target_ordinal == target; });
                require(binding != request.result_bindings.end() && binding->source_ordinal < expected_schema.size() &&
                    binding->value == request.node.outputs.front().columns[binding->source_ordinal].value,
                    "fragment output slot/type/nullability differs");
                source = binding->source_ordinal;
            }
            const auto &actual = request.output_schema[target];
            require(source < expected_schema.size() && actual.id == target + 1 && expected_schema[source].type == actual.type &&
                (expected_schema[source].nullable == actual.nullable ||
                    (request.public_result && !expected_schema[source].nullable && actual.nullable)),
                "fragment output slot/type/nullability differs");
            result_slots[target] = source;
        }
        if (request.synthetic_order) {
            require(request.selected_node && request.kind == p::PhysicalNodeKind::Sort &&
                request.selected_node->id() == request.node.id, "synthetic Sort snapshot is missing");
            p::SortNode actual(request.node,*request.synthetic_order);
            require(p::same_region_computation(*request.selected_node,actual),
                "synthetic Sort differs from selected physical computation");
        }
        p::EncodedPhysicalFragment result;
        NativeLogicalPlan body;
        if (!request.node.regions.empty()) {
            require(request.node.regions.size() == 1, "only one native region per request is connected");
            const auto &region = get(request.node.regions.front());
            if (request.kind == p::PhysicalNodeKind::ClosedSubquery) {
                const auto *selected=request.selected_node ? dynamic_cast<const p::ClosedSubqueryNode *>(request.selected_node.get()) : nullptr;
                require(selected && selected->parameters().independent_evaluation==region.info.independent_evaluation &&
                    region.info.independent_evaluation==request.inputs.empty(),
                    "closed evaluation seed differs from native region");
            }
            if (region.info.aggregate_phase)
                require(*region.info.aggregate_phase == request.kind, "aggregate phase differs from native region");
            if (region.info.grouping_sets || request.grouping_sets) {
                require(region.info.grouping_sets && request.grouping_sets &&
                    request.kind == p::PhysicalNodeKind::GroupingSetsAggregate,
                    "GroupingSets contract differs from native region");
                const auto &frozen = *region.info.grouping_sets;
                const auto &selected = *request.grouping_sets;
                bool same = frozen.aggregate.computation == selected.aggregate.computation &&
                    frozen.sets == selected.sets && frozen.grouping_functions == selected.grouping_functions &&
                    frozen.synthetic_null_outputs == selected.synthetic_null_outputs &&
                    frozen.aggregate.groups.size() == selected.aggregate.groups.size() &&
                    frozen.aggregate.buckets == selected.aggregate.buckets &&
                    frozen.aggregate.states.empty() && selected.aggregate.states.empty() &&
                    !frozen.aggregate.hash && !selected.aggregate.hash;
                for (size_t i = 0; same && i < frozen.aggregate.groups.size(); ++i)
                    same = frozen.aggregate.groups[i].ordinal == selected.aggregate.groups[i].ordinal &&
                        frozen.aggregate.groups[i].value == selected.aggregate.groups[i].value;
                for(size_t i=0;same && i<frozen.aggregate.groups.size();++i) {
                    const auto old_input=std::find_if(region.info.inputs.begin(),region.info.inputs.end(),
                        [&](const NativeRegionInput &input){return input.producer==frozen.aggregate.groups[i].output;});
                    const auto new_input=std::find_if(request.inputs.begin(),request.inputs.end(),
                        [&](const p::FragmentInput &input){return input.producer==selected.aggregate.groups[i].output;});
                    same=old_input!=region.info.inputs.end() && new_input!=request.inputs.end() && old_input->port==new_input->port;
                }
                // Prepare may replace the producer with an explicit Gather;
                // the selected source slot and value identity must not change.
                require(same, "GroupingSets contract differs from native region");
            }
            const auto same_column = [](const p::PhysicalColumn &a, const p::PhysicalColumn &b) {
                return a.value == b.value && a.name == b.name && a.type.EqualsIncludingCollation(b.type) && a.nullable == b.nullable &&
                    a.role == b.role && a.comparison.domain == b.comparison.domain &&
                    a.comparison.collation == b.comparison.collation &&
                    a.comparison.nulls_equal == b.comparison.nulls_equal && a.comparison.nans_equal == b.comparison.nans_equal && a.comparison.decoded_type == b.comparison.decoded_type;
            };
            const auto same_state = [&](const p::AggregateStateSignature &a, const p::AggregateStateSignature &b) {
                if (a.engine_version != b.engine_version || a.function_identity != b.function_identity ||
                    a.codec != b.codec || !same_duckdb_types(a.arguments, b.arguments) || a.state_columns.size() != b.state_columns.size()) return false;
                for (size_t i = 0; i < a.state_columns.size(); ++i)
                    if (!same_column(a.state_columns[i], b.state_columns[i])) return false;
                return true;
            };
            require(region.info.state_signatures.size() == request.aggregate_states.size(),
                "aggregate state signature differs from native region");
            for (size_t i = 0; i < request.aggregate_states.size(); ++i)
                require(same_state(region.info.state_signatures[i], request.aggregate_states[i]),
                    "aggregate state signature differs from native region");
            if (region.frozen_node) {
                require(request.selected_node && request.selected_node->id() == request.node.id &&
                    request.selected_node->kind() == request.kind &&
                    p::same_region_computation(*region.frozen_node,*request.selected_node),
                    "physical computation differs from frozen native region");
            }
            if(request.rank) {
                require(bool(request.selected_node),"GlobalRank snapshot missing");
                const auto &s=dynamic_cast<const p::GlobalRankNode &>(*request.selected_node).parameters();
                NativeRankContract expected;expected.role=static_cast<NativeRankRole>(s.role);expected.data_columns=s.data_columns;
                expected.data_port=request.node.inputs[0].port;if(s.role==p::GlobalRankPhase::Apply)expected.metadata_port=request.node.inputs[1].port;
                for(const auto &key:s.order){expected.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});expected.key_types.push_back(key.comparison.domain);}
                for(const auto &f:s.functions)expected.functions.push_back({static_cast<NativeRankKind>(f.kind),f.tiles});
                require(expected==*request.rank,"GlobalRank request changed frozen computation");
            }
            if(request.offset) {
                require(bool(request.selected_node),"Offset computation snapshot missing");
                const auto &spec=dynamic_cast<const p::OffsetNode &>(*request.selected_node).parameters();
                NativeOffsetContract expected;expected.role=static_cast<NativeOffsetRole>(spec.role);expected.offset=spec.offset;
                expected.data_port=request.node.inputs[0].port;
                if(spec.role==p::OffsetPhase::Apply)expected.metadata_port=request.node.inputs[1].port;
                for(const auto &key:spec.order) {expected.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});expected.key_types.push_back(key.comparison.domain);}
                require(expected==*request.offset,"Offset request changed selected phase/formula/order");
            }
            check_range_request(request);
            require(region.info.node == request.node.id && region.info.outputs.front().dataset == request.node.outputs.front().dataset,
                "fragment request region/output identity differs");
            for (size_t i = 0; i < region.info.outputs.front().columns.size(); ++i)
                require(i < request.node.outputs.front().columns.size() &&
                    region.info.outputs.front().columns[i].value == request.node.outputs.front().columns[i].value,
                    "fragment output ValueId/slot differs from region");
            body = copy(region.plan);
            const auto actual = body.root->type;
            bool supported = false;
            switch (request.kind) {
            case p::PhysicalNodeKind::ClosedSubquery:
                supported = native_subquery_graph(*body.root) ||
                    (request.selected_node && dynamic_cast<const p::ClosedSubqueryNode &>(*request.selected_node).parameters().stream_port &&
                     (private_aggregate_family(*body.root) || aggregate_demand_closure(*body.root)));break;
            case p::PhysicalNodeKind::PartialAggregate: case p::PhysicalNodeKind::MergeAggregate: case p::PhysicalNodeKind::FinalAggregate: supported = true; break;
            case p::PhysicalNodeKind::TopN: supported = actual == d::LogicalOperatorType::LOGICAL_TOP_N; break;
            case p::PhysicalNodeKind::Values: {
                supported = actual == d::LogicalOperatorType::LOGICAL_EXPRESSION_GET;
                if(actual==d::LogicalOperatorType::LOGICAL_CHUNK_GET) {
                    const auto *selected=request.selected_node?dynamic_cast<const p::ValuesNode *>(request.selected_node.get()):nullptr;
                    require(selected,"constant collection Values snapshot is missing");
                    const auto &spec=selected->parameters();const auto &values=body.root->Cast<d::LogicalColumnDataGet>();
                    require(spec.seed==p::SeedMode::Independent && request.inputs.empty() && body.root->children.empty() &&
                        values.collection && !values.chunk_types.empty() && values.collection->Types()==values.chunk_types &&
                        values.collection->Count()==spec.template_rows && spec.template_rows>0 &&
                        values.chunk_types.size()==request.node.outputs.front().columns.size() &&
                        values.GetColumnIds().size()==values.chunk_types.size(),
                        "constant collection does not match its exact independent Values contract");
                    for(size_t i=0;i<values.chunk_types.size();++i) {
                        require(values.GetColumnIds()[i]==i,"constant collection Values requires its complete identity column slots");
                        require(values.chunk_types[i].EqualsIncludingCollation(request.node.outputs.front().columns[i].type),
                            "constant collection Values type differs from its actual output slot");
                    }
                    // The original native fragment validator/collection codec
                    // owns the shared cell budget and persisted payload checks.
                    supported=true;
                }
                break;
            }
            case p::PhysicalNodeKind::Generator: supported = actual == d::LogicalOperatorType::LOGICAL_GET && native_generator_graph(*body.root); break;
            case p::PhysicalNodeKind::Distinct: case p::PhysicalNodeKind::OrderedDistinct: supported = actual == d::LogicalOperatorType::LOGICAL_DISTINCT; break;
            case p::PhysicalNodeKind::Window: supported = actual == d::LogicalOperatorType::LOGICAL_WINDOW; break;
            case p::PhysicalNodeKind::RangeSummary: case p::PhysicalNodeKind::RangeBounds: case p::PhysicalNodeKind::RangeRoute: supported = request.range.has_value(); break;
            case p::PhysicalNodeKind::GroupingSetsAggregate: supported = true; break;
            case p::PhysicalNodeKind::SetOperation: supported = actual == d::LogicalOperatorType::LOGICAL_INTERSECT || actual == d::LogicalOperatorType::LOGICAL_EXCEPT; break;
            case p::PhysicalNodeKind::SingleJoin: supported = actual == d::LogicalOperatorType::LOGICAL_ANY_JOIN || actual == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT || actual == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN; break;
            case p::PhysicalNodeKind::Source: supported = actual == d::LogicalOperatorType::LOGICAL_GET; break;
            case p::PhysicalNodeKind::Empty: supported = actual == d::LogicalOperatorType::LOGICAL_EMPTY_RESULT; break;
            case p::PhysicalNodeKind::SingleRegion: {
                const auto *selected = request.selected_node ?
                    dynamic_cast<const p::SingleRegionNode *>(request.selected_node.get()) : nullptr;
                require(selected, "SingleRegion computation snapshot is missing");
                const auto &spec = selected->parameters();
                if (spec.reason == p::SingleRegionReason::SourceFree)
                    supported = spec.source_partitions==1 && request.inputs.empty() &&
                        ((spec.semantic_families.empty() && actual == d::LogicalOperatorType::LOGICAL_DUMMY_SCAN) ||
                         (spec.semantic_families == std::vector<std::string>{"source_free_ordered"} && independent_ordered(*body.root)));
                else if (spec.reason == p::SingleRegionReason::ClosedEvaluation) {
                    if (spec.semantic_families == std::vector<std::string>{"aggregate_demand"})
                        supported = aggregate_demand_closure(*body.root);
                    else supported = spec.semantic_families == std::vector<std::string>{"evaluation_demand"} &&
                        (actual == d::LogicalOperatorType::LOGICAL_LIMIT || actual == d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE);
                }
                else if (spec.reason == p::SingleRegionReason::ClosedNativeRegion) {
                    if (spec.semantic_families == std::vector<std::string>{"grouping_sets_state"})
                        supported = private_grouping_state_family(*body.root);
                    else if (spec.semantic_families == std::vector<std::string>{"grouping_sets_input"})
                        supported = closed_input(*body.root,true,true,true);
                    else if (spec.semantic_families == std::vector<std::string>{"compressed_aggregate"})
                        supported = compressed_aggregate_family(*body.root);
                    else if (spec.semantic_families == std::vector<std::string>{"global_aggregate_finalize"})
                        supported = global_aggregate_finalize_family(*body.root);
                    else if (spec.semantic_families == std::vector<std::string>{"private_aggregate"})
                        supported = private_aggregate_family(*body.root);
                }
                break;
            }
            case p::PhysicalNodeKind::GlobalRank:
            case p::PhysicalNodeKind::Offset: supported=actual==d::LogicalOperatorType::LOGICAL_PROJECTION;break;
            case p::PhysicalNodeKind::WindowGroupLimit: supported = actual == d::LogicalOperatorType::LOGICAL_PROJECTION; break;
            case p::PhysicalNodeKind::PartitionLocal: supported = actual == d::LogicalOperatorType::LOGICAL_FILTER ||
                actual == d::LogicalOperatorType::LOGICAL_PROJECTION; break;
            case p::PhysicalNodeKind::PartitionedNestedLoopJoin:
                supported = actual == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
                    actual == d::LogicalOperatorType::LOGICAL_ANY_JOIN || actual == d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT; break;
            case p::PhysicalNodeKind::BroadcastJoin:
            case p::PhysicalNodeKind::HashPartitionedJoin: supported = actual == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN; break;
            case p::PhysicalNodeKind::CompleteAggregate:
                supported = actual == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ||
                    grouped_aggregate_finalize_family(*body.root);
                break;
            case p::PhysicalNodeKind::Sort: supported = actual == d::LogicalOperatorType::LOGICAL_ORDER_BY ||
                (request.range && actual == d::LogicalOperatorType::LOGICAL_PROJECTION); break;
            case p::PhysicalNodeKind::Limit: supported = actual == d::LogicalOperatorType::LOGICAL_LIMIT; break;
            default: break;
            }
            if (!supported) unavailable("selected node/region kind is not connected: kind=" + std::to_string(static_cast<unsigned>(request.kind)) + " native=" + body.root->GetName());
        } else if (request.kind != p::PhysicalNodeKind::Exchange && request.kind != p::PhysicalNodeKind::UnionAll && request.kind != p::PhysicalNodeKind::SharedBoundary && request.kind != p::PhysicalNodeKind::SharedRead &&
                   !(request.kind == p::PhysicalNodeKind::Sort && request.synthetic_order))
            unavailable("fragment request has no connected computation region");
        d::Connection encoding_connection(*database);
        std::vector<NativeFragmentSource> final_sources;
        if (request.source) {
            require(request.kind == p::PhysicalNodeKind::Source && request.inputs.empty(), "invalid source fragment request");
            const auto found = std::find_if(source_bindings.begin(), source_bindings.end(),
                [&](const NativePhysicalSource &source) { return source.source == *request.source; });
            require(found != source_bindings.end(), "unknown physical SourceId");
            const auto native_sources = native_fragment_sources(*body.root);
            require(native_sources.size() == 1 && native_sources.front().port == found->proxy.port,
                "SourceId references another region proxy");
            result.fragment.sources = {found->proxy}; result.ports = {{0, found->proxy.port}};
        } else {
            require(request.inputs.size() == (request.kind == p::PhysicalNodeKind::UnionAll && request.union_phase!=p::UnionFragmentPhase::PartitionLocal ? 1 : request.node.inputs.size()), "fragment input dimensions");
            std::vector<NativeTaskSource> inputs;
            for (size_t side = 0; side < request.inputs.size(); ++side) {
                const auto &input = request.inputs[side];
                require(request.kind == p::PhysicalNodeKind::UnionAll || request.node.inputs[side].port == input.port, "fragment input topology/port order differs");
                if (!request.node.regions.empty()) {
                    const auto &info = get(request.node.regions.front()).info;
                    for (size_t i = 0; i < input.columns.size(); ++i) {
                        const auto mapping = std::find_if(info.bindings.begin(), info.bindings.end(),
                            [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                b.port == input.port && b.value.value == input.columns[i].value; });
                        require(mapping != info.bindings.end() && mapping->value.value == input.columns[i].value,
                            "region input ValueId/slot differs from final physical boundary");
                    }
                }
                require(input.schema == p::physical_wire_schema(input.source_columns), "fragment source schema differs from producer columns");
                require(input.bindings.size() == input.columns.size(), "incomplete fragment input mapping");
                std::set<uint32_t> targets;
                for (const auto &binding : input.bindings) {
                    require(binding.source_ordinal < input.source_columns.size() && binding.target_ordinal < input.columns.size() &&
                        targets.insert(binding.target_ordinal).second, "invalid fragment input mapping");
                    const auto &source = input.source_columns[binding.source_ordinal];
                    const auto &target = input.columns[binding.target_ordinal];
                    require(binding.value == source.value && source.value == target.value && source.type == target.type &&
                        source.nullable == target.nullable && source.role == target.role &&
                        source.comparison.domain == target.comparison.domain && source.comparison.collation == target.comparison.collation &&
                        source.comparison.nulls_equal == target.comparison.nulls_equal && source.comparison.nans_equal == target.comparison.nans_equal && source.comparison.decoded_type == target.comparison.decoded_type,
                        "fragment input mapping changes value/type/nullability/comparison");
                }
                const auto declared = std::find_if(request.node.inputs.begin(), request.node.inputs.end(),
                    [&](const p::InputPort &i) { return i.port == input.port; });
                require(declared != request.node.inputs.end() && declared->producer == input.producer &&
                    declared->columns.size() == input.columns.size(), "fragment input lineage differs");
                require(inputs.size() < 128, "fragment input count exceeds native wire port limit");
                NativeTaskSource source{static_cast<uint32_t>(inputs.size()+1), "physical-stage-input-" + std::to_string(session.value) + "-" +
                    std::to_string(request.node.id.value) + "-" + std::to_string(input.port), input.schema};
                auto typed_source = native_source_definition(source);
                for (size_t i = 0; i < input.source_columns.size(); ++i)
                    typed_source.types[i] = computational_type(input.source_columns[i]);
                register_native_fragment_source(encoding_connection, typed_source);
                final_sources.push_back(typed_source);
                result.ports.push_back({input.port, source.port}); inputs.push_back(std::move(source));
            }
            const bool compound = request.rank.has_value() || request.offset.has_value() || request.range.has_value() || (!request.node.regions.empty() && get(request.node.regions.front()).info.source_leaf_inputs) || request.kind == p::PhysicalNodeKind::ClosedSubquery ||
                request.kind == p::PhysicalNodeKind::PartialAggregate || request.kind == p::PhysicalNodeKind::MergeAggregate ||
                request.kind == p::PhysicalNodeKind::FinalAggregate;

            d::vector<d::unique_ptr<d::QueryNode>> proxy_queries;
            for (size_t side = 0; side < inputs.size(); ++side) {
                const auto &input = request.inputs[side];
                d::TableFunctionRelation relation(encoding_connection.context,
                    native_source_function(inputs[side].port), d::vector<d::Value>{}, nullptr, false);
                auto query = relation.GetQueryNode();
                auto &select = query->Cast<d::SelectNode>();
                select.from_table->alias = d::Identifier("__cspark_boundary_input");
                select.select_list.clear();
                const auto target_schema = p::physical_wire_schema(input.columns);
                const auto source_slot = [&](uint32_t target) {
                    const auto binding = std::find_if(input.bindings.begin(), input.bindings.end(),
                        [&](const p::SlotBinding &b) { return b.target_ordinal == target; });
                    require(binding != input.bindings.end(), "missing consumer target slot"); return binding->source_ordinal;
                };
                const auto append = [&](uint32_t source, const std::string &name) {
                    d::unique_ptr<d::ParsedExpression> column = d::make_uniq<d::ColumnRefExpression>(
                        d::Identifier(input.schema.at(source).name), d::Identifier("__cspark_boundary_input"));
                    if (!request.node.regions.empty()) {
                        const auto &info = get(request.node.regions.front()).info;
                        const auto &value = input.source_columns.at(source);
                        const auto frozen = std::find_if(info.bindings.begin(), info.bindings.end(),
                            [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                b.port == input.port && b.value.value == value.value; });
                        if (frozen != info.bindings.end()) {
                            const auto &type = info.inputs.at(side).proxy.types.at(frozen->ordinal);
                            if (native_value_codec_type(type)) {
                                const bool bounds_metadata = value.role == p::ValueRole::BoundsMetadata && request.range &&
                                    (request.range->role == NativeRangeRole::FinalBounds ||
                                     (request.range->role == NativeRangeRole::Route && input.port == request.range->bounds_port)) &&
                                    value.comparison.decoded_type && value.comparison.decoded_type->EqualsIncludingCollation(type);
                                require((value.role == boundary_role(type) || bounds_metadata) &&
                                    value.type.EqualsIncludingCollation(native_boundary_storage_type(type)) &&
                                    value.comparison.domain == comparison(type).domain,
                                    "state input signature differs at node "+std::to_string(request.node.id.value)+
                                    " field "+value.name+" role "+std::to_string(unsigned(value.role))+
                                    " storage "+value.type.ToString()+" expected "+native_boundary_storage_type(type).ToString()+
                                    " comparison_equal "+std::to_string(value.comparison.domain==comparison(type).domain));
                            }
                        }
                    }
                    column->SetAlias(d::Identifier(name)); select.select_list.push_back(std::move(column));
                };
                if (compound) {
                    const auto &info = get(request.node.regions.front()).info;
                    const auto &proxy = info.inputs.at(side).proxy;
                    for (size_t original = 0; original < proxy.names.size(); ++original) {
                        const auto frozen = std::find_if(info.bindings.begin(), info.bindings.end(),
                            [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                b.port == input.port && b.ordinal == original; });
                        require(frozen != info.bindings.end(), "missing frozen compound input slot");
                        auto column = std::find_if(input.columns.begin(), input.columns.end(),
                            [&](const p::PhysicalColumn &c) { return c.value == frozen->value.value; });
                        const auto occurrence = std::find_if(input.bindings.begin(), input.bindings.end(),
                            [&](const p::SlotBinding &b) { return b.source_ordinal == frozen->value.ordinal &&
                                b.value == frozen->value.value; });
                        require(occurrence != input.bindings.end() || std::count_if(info.bindings.begin(), info.bindings.end(),
                            [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                b.port == input.port && b.value.value == frozen->value.value; }) == 1,
                            "compound mapping omits a required repeated value occurrence");
                        if (occurrence != input.bindings.end())
                            column = input.columns.begin() + occurrence->target_ordinal;
                        require(column != input.columns.end(), "compound region still requires omitted input column");
                        append(source_slot(static_cast<uint32_t>(column-input.columns.begin())), proxy.names[original]);
                    }
                } else for (size_t target = 0; target < target_schema.size(); ++target)
                    append(source_slot(static_cast<uint32_t>(target)), target_schema[target].name);
                const auto &order = request.synthetic_order ? request.synthetic_order->keys : input.ordering;
                if (!order.empty()) {
                    auto modifier = d::make_uniq<d::OrderModifier>();
                    for (const auto &key : order) {
                        require(key.value.output == input.producer && key.value.ordinal < input.source_columns.size() &&
                            input.source_columns[key.value.ordinal].value == key.value.value,
                            "Sort key does not reference this producer slot");
                        modifier->orders.emplace_back(key.descending ? d::OrderType::DESCENDING : d::OrderType::ASCENDING,
                            key.nulls_first ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST,
                            d::make_uniq<d::ColumnRefExpression>(d::Identifier(input.schema[key.value.ordinal].name),
                                d::Identifier("__cspark_boundary_input")));
                    }
                    select.modifiers.push_back(std::move(modifier));
                }
                proxy_queries.push_back(std::move(query));
            }
            if (compound) {
                const auto &info = get(request.node.regions.front()).info;
                require(info.inputs.size() == inputs.size(), "compound region input arity");
                std::vector<NativeFragmentInput> replacements;
                for (size_t side = 0; side < inputs.size(); ++side) {
                    auto &query = proxy_queries[side];
                    replacements.push_back({info.inputs[side].proxy, std::move(query)});
                }
                rebind_native_fragment_inputs(encoding_connection, body, replacements,request.range && request.range->sampled);
            } else {
            encoding_connection.context->RunFunctionInTransaction([&] {
                auto binder = d::Binder::CreateBinder(*encoding_connection.context);
                d::vector<d::ColumnBinding> materialized_bindings;
                const bool local_union=request.kind==p::PhysicalNodeKind::UnionAll && request.union_phase==p::UnionFragmentPhase::PartitionLocal;
                if(local_union) {
                    d::vector<d::unique_ptr<d::LogicalOperator>> children;
                    for(auto &query:proxy_queries) {
                        auto child=d::Binder::CreateBinder(*encoding_connection.context,binder.get());
                        auto bound=child->Bind(*query);children.push_back(std::move(bound.plan));
                    }
                    body.root=d::make_uniq<d::LogicalSetOperation>(binder->GenerateTableIndex(),request.output_schema.size(),
                        std::move(children),d::LogicalOperatorType::LOGICAL_UNION,true);
                    body.root->ResolveOperatorTypes();
                }
                if (!local_union && body.root) {
                    d::LogicalPlanStatement statement(std::move(body.root));
                    auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement)); body.root = std::move(bound.plan);
                    require(body.root->children.size() == inputs.size(), "fragment root child arity differs");
                    materialized_bindings = body.root->GetColumnBindings();
                }
                for (size_t side = 0; !local_union && side < inputs.size(); ++side) {
                    const auto &input = request.inputs[side];
                    auto &query = proxy_queries[side];
                    auto child_binder = d::Binder::CreateBinder(*encoding_connection.context, binder.get());
                    auto bound = child_binder->Bind(*query); bound.plan->ResolveOperatorTypes();
                    const auto bindings = bound.plan->GetColumnBindings();
                    if (!body.root) {
                        require(inputs.size() == 1, "synthetic fragment must be unary");
                        if (request.kind != p::PhysicalNodeKind::UnionAll && request.kind != p::PhysicalNodeKind::SharedRead) {
                            d::vector<d::unique_ptr<d::Expression>> expressions;
                            for (const auto &column : request.node.outputs.front().columns) {
                                const auto target = std::find_if(input.columns.begin(), input.columns.end(),
                                    [&](const p::PhysicalColumn &c) { return c.value == column.value; });
                                require(target != input.columns.end(), "synthetic output column absent from mapped input");
                                const auto index = static_cast<size_t>(target-input.columns.begin());
                                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(bound.plan->types[index],bindings[index]));
                            }
                            auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
                            projection->children.push_back(std::move(bound.plan)); projection->ResolveOperatorTypes();
                            bound.plan = std::move(projection);
                        }
                        body.root = std::move(bound.plan);
                    } else {
                        const auto before = body.root->children[side]->GetColumnBindings();
                        const auto &info = get(request.node.regions.front()).info;
                        d::BindingReplacementGraph replacements;
                        for (size_t i = 0; i < before.size(); ++i) {
                            const auto frozen = std::find_if(info.bindings.begin(), info.bindings.end(),
                                [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                    b.port == input.port && b.ordinal == i; });
                            require(frozen != info.bindings.end(), "missing frozen input slot");
                            auto target = std::find_if(input.columns.begin(), input.columns.end(),
                                [&](const p::PhysicalColumn &c) { return c.value == frozen->value.value; });
                            // Repeated occurrences of one value can occupy distinct producer slots.
                            // Preserve the frozen occurrence when that source slot is retained;
                            // ValueId lookup alone would collapse a later TopN key to the first slot.
                            const auto occurrence = std::find_if(input.bindings.begin(), input.bindings.end(),
                                [&](const p::SlotBinding &b) { return b.source_ordinal == frozen->value.ordinal &&
                                    b.value == frozen->value.value; });
                            require(occurrence != input.bindings.end() || std::count_if(info.bindings.begin(), info.bindings.end(),
                                [&](const NativeValueBinding &b) { return b.direction == NativeBindingDirection::Input &&
                                    b.port == input.port && b.value.value == frozen->value.value; }) == 1,
                                "fragment mapping omits a required repeated value occurrence");
                            if (occurrence != input.bindings.end())
                                target = input.columns.begin() + occurrence->target_ordinal;
                            if (target == input.columns.end()) continue;
                            bool duplicate = false;
                            for (size_t j = 0; j < i; ++j) duplicate |= before[j] == before[i];
                            if (!duplicate) replacements.Add(before[i],bindings[target-input.columns.begin()]);
                        }
                        struct NeededInput : d::LogicalOperatorVisitor {
                            std::vector<d::ColumnBinding> omitted;
                            void VisitOperator(d::LogicalOperator &op) override { VisitOperatorExpressions(op); }
                            d::unique_ptr<d::Expression> VisitReplace(d::BoundColumnRefExpression &expression,
                                d::unique_ptr<d::Expression> *) override {
                                require(expression.Depth() || std::find(omitted.begin(),omitted.end(),expression.Binding()) == omitted.end(),
                                    "fragment input mapping omits a required column");
                                return nullptr;
                            }
                        } needed;
                        for (const auto &old : before) if (replacements.Resolve(old) == old &&
                            std::find(bindings.begin(),bindings.end(),old) == bindings.end()) needed.omitted.push_back(old);
                        needed.VisitOperator(*body.root);
                        for (auto &binding : materialized_bindings) binding = replacements.Resolve(binding);
                        body.root->children[side] = std::move(bound.plan);
                        d::ColumnBindingRewrite::ApplyToChild(body.root, side, before, replacements);
                    }
                }
                require(bool(body.root), "missing fragment computation"); body.root->ResolveOperatorTypes();
                const auto actual = body.root->GetColumnBindings();
                if (!materialized_bindings.empty() && materialized_bindings != actual) {
                    // Passthrough operators expose their child's new order. Restore
                    // the frozen output slots before applying a public result view.
                    d::vector<d::unique_ptr<d::Expression>> expressions;
                    for (const auto &binding : materialized_bindings) {
                        const auto found = std::find(actual.begin(),actual.end(),binding);
                        require(found != actual.end(), "mapped region lost a required output column");
                        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                            body.root->types[found-actual.begin()],binding));
                    }
                    auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
                    projection->children.push_back(std::move(body.root)); projection->ResolveOperatorTypes();
                    body.root=std::move(projection);
                }
                d::Planner::VerifyPlan(*encoding_connection.context, body.root);
            });
            }
            result.fragment.sources = std::move(inputs);
        }
        const bool range_route = request.range && request.range->role == NativeRangeRole::Route;
        const auto data_width = range_route ? expected_schema.size() - 1 : expected_schema.size();
        require(bool(body.root) && body.root->types.size() == (range_route ? data_width + 2 : data_width), "encoded output width differs");
        const auto types = boundary_types(*body.root);
        body.names.clear(); body.types = body.root->types;
        for (size_t i = 0; i < data_width; ++i) {
            require(types[i].EqualsIncludingCollation(decode_duckdb_type(expected_schema[i].type)), "encoded output type differs");
            body.names.emplace_back(expected_schema[i].name);
        }
        const bool evaluation_payload = request.kind == p::PhysicalNodeKind::SingleRegion && request.selected_node &&
            dynamic_cast<const p::SingleRegionNode &>(*request.selected_node).parameters().reason == p::SingleRegionReason::ClosedEvaluation;
        const bool closed_payload = evaluation_payload || ((request.kind == p::PhysicalNodeKind::SingleRegion ||
            request.kind == p::PhysicalNodeKind::ClosedSubquery) &&
            (body.root->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
             body.root->type == d::LogicalOperatorType::LOGICAL_FILTER ||
             body.root->type == d::LogicalOperatorType::LOGICAL_GET));
        if (closed_payload || (request.kind == p::PhysicalNodeKind::PartitionLocal && body.root->type == d::LogicalOperatorType::LOGICAL_FILTER) || request.kind == p::PhysicalNodeKind::Source || request.kind == p::PhysicalNodeKind::HashPartitionedJoin ||
            request.kind == p::PhysicalNodeKind::BroadcastJoin || request.kind == p::PhysicalNodeKind::PartitionedNestedLoopJoin || request.kind == p::PhysicalNodeKind::SingleJoin) {
            // A materialized region exposes its selected output slots,
            // independently of a scan/Join's internal payload layout.
            encoding_connection.context->RunFunctionInTransaction([&] {
                const auto bindings = body.root->GetColumnBindings();
                if (body.root->type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
                    auto &join = body.root->Cast<d::LogicalComparisonJoin>();
                    join.left_projection_map.clear();
                    join.right_projection_map.clear();
                } else if (body.root->type == d::LogicalOperatorType::LOGICAL_GET) {
                    // projection_ids select among scanned column_ids, including
                    // columns used only for a pushed predicate. Preserve the
                    // requested output bindings in the explicit projection.
                    body.root->Cast<d::LogicalGet>().projection_ids.clear();
                }
                body.root->ResolveOperatorTypes();
                const auto payload_bindings = body.root->GetColumnBindings();
                for (const auto &binding : bindings)
                    require(std::find(payload_bindings.begin(), payload_bindings.end(), binding) != payload_bindings.end(),
                        "materialized output slot is missing from native payload");
                auto binder = d::Binder::CreateBinder(*encoding_connection.context);
                d::LogicalPlanStatement statement(std::move(body.root));
                auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
                require(bindings.size() == body.types.size(), "materialized output binding width differs");
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (size_t i = 0; i < bindings.size(); ++i)
                    expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(body.types[i], bindings[i]));
                auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(expressions));
                projection->children.push_back(std::move(bound.plan));
                projection->ResolveOperatorTypes();
                body.root = std::move(projection);
                d::Planner::VerifyPlan(*encoding_connection.context, body.root);
            });
        }
        if (request.public_result) {
            encoding_connection.context->RunFunctionInTransaction([&] {
                auto binder = d::Binder::CreateBinder(*encoding_connection.context);
                d::LogicalPlanStatement statement(std::move(body.root));
                auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
                bound.plan->ResolveOperatorTypes(); const auto bindings = bound.plan->GetColumnBindings();
                d::vector<d::unique_ptr<d::Expression>> expressions;
                for (auto source : result_slots)
                    expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(bound.plan->types[source],bindings[source]));
                auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
                projection->children.push_back(std::move(bound.plan)); projection->ResolveOperatorTypes();
                body.root = std::move(projection);
                d::Planner::VerifyPlan(*encoding_connection.context,body.root);
            });
        }
        // Route borrows two native Bounds columns for the writer; its physical
        // last slot is the writer-owned bucket, not either borrowed bound.
        if (range_route) {
            require(!request.public_result && body.root->types.size() == data_width + 2 &&
                request.inputs.size() == 2 && request.inputs[1].columns.size() == 2,
                "Range Route borrowed Bounds output dimensions differ");
            if(request.range->sampled)require(body.root->types[data_width]==d::LogicalType::BLOB &&
                body.root->types[data_width+1].EqualsIncludingCollation(computational_type(request.inputs[1].columns[0])),
                "sampled Range key/boundary batch types differ");
            else for (size_t i = 0; i < 2; ++i)
                require(body.root->types[data_width+i].EqualsIncludingCollation(computational_type(request.inputs[1].columns[i])),
                    "Range Route borrowed Bounds computational type differs");
        }
        // The compiler keeps original computational types through composition.
        for (size_t i = 0; i < (range_route ? data_width : body.root->types.size()); ++i)
            if (native_value_codec_type(body.root->types[i]))
                require(!request.public_result && (request.node.outputs.front().columns.at(i).role == boundary_role(body.root->types[i]) ||
                    (request.range && request.node.outputs.front().columns.at(i).role==p::ValueRole::BoundsMetadata &&
                     request.node.outputs.front().columns.at(i).comparison.decoded_type &&
                     *request.node.outputs.front().columns.at(i).comparison.decoded_type==body.root->types[i])),
                    "private aggregate state cannot be a public result");
        body.types = body.root->types; body.names.clear();
        for (size_t i = 0; i < (range_route ? data_width : request.output_schema.size()); ++i)
            body.names.emplace_back(request.output_schema[i].name);
        if (range_route) { body.names.emplace_back(request.range->sampled?"__range_key":"__range_low"); body.names.emplace_back(request.range->sampled?"__range_bounds":"__range_high"); }
        // PP inputs already use their final fragment ports on this connection.
        // Source has no PP input binding, so it still needs one real source bind.
        if (request.source) {
            const auto typed_sources = native_fragment_sources(*body.root);
            require(typed_sources.size()==1 && result.fragment.sources.size()==1,
                "typed Task source missing");
            const auto original = typed_sources.front();
            auto local = original; local.port = 1;
            register_native_fragment_source(encoding_connection, local);
            final_sources.push_back(local);
            d::TableFunctionRelation relation(encoding_connection.context,
                native_source_function(1), d::vector<d::Value>{}, nullptr, false);
            std::vector<NativeFragmentInput> inputs;
            inputs.push_back({original, relation.GetQueryNode()});
            rebind_native_fragment_inputs(encoding_connection, body, inputs,request.range && request.range->sampled);
            result.fragment.sources.front().port = 1;
            for (auto &binding : result.ports) binding.native_port = 1;
        }
        validate_native_fragment_inputs(encoding_connection, body, final_sources,
            request.range && request.range->sampled);
        auto program = std::make_unique<TaskProgram>();
        program->partition_pairs = request.partition_pairs;
        program->body = std::move(body);
        program->sources = std::move(result.fragment.sources);
        program->output_schema = request.output_schema;
        if (request.kind==p::PhysicalNodeKind::Window) {
            require(bool(request.selected_node),"Window computation snapshot is missing");
            const auto &spec=dynamic_cast<const p::WindowNode &>(*request.selected_node).parameters();
            std::vector<NativeHashKey> expected;
            if (spec.hash) for(const auto &key:p::window_routing_keys(spec)) expected.push_back({request.node.inputs.front().port,key.ordinal});
            program->composite_window_keys=expected.size()>1;
            require(request.partition_keys==expected,"Window request changed selected partition key");
        }
        if (request.kind==p::PhysicalNodeKind::Distinct || request.kind==p::PhysicalNodeKind::SetOperation || request.kind==p::PhysicalNodeKind::OrderedDistinct) {
            require(bool(request.selected_node),"set computation snapshot is missing");
            std::vector<NativeHashKey> expected;
            if (request.kind==p::PhysicalNodeKind::Distinct) {
                const auto &spec=dynamic_cast<const p::DistinctNode &>(*request.selected_node).parameters();
                if(spec.hash)for(const auto &key:p::distinct_routing_keys(spec))expected.push_back({request.node.inputs.front().port,key.ordinal});
                program->composite_distinct_keys=expected.size()>1;
            } else if(request.kind==p::PhysicalNodeKind::OrderedDistinct) {
                const auto &spec=dynamic_cast<const p::OrderedDistinctNode &>(*request.selected_node).parameters();
                if(spec.hash)for(const auto &key:p::distinct_routing_keys(spec))expected.push_back({request.node.inputs.front().port,key.ordinal});
                program->composite_distinct_keys=expected.size()>1;
            } else {
                const auto &spec=dynamic_cast<const p::SetOperationNode &>(*request.selected_node).parameters();
                if(spec.hash)for(uint32_t side=0;side<2;++side)for(const auto &key:p::set_routing_keys(spec,side))expected.push_back({request.node.inputs[side].port,key.ordinal});
                program->composite_set_keys=expected.size()>2;
            }
            require(request.partition_keys==expected,"set request changed selected partition keys");
        }
        program->aggregate_lineage = request.hash_lineage && request.selected_node && p::ordinary_group_aggregate(*request.selected_node);
        program->composite_aggregate_lineage = program->aggregate_lineage && p::aggregate_group_keys(*request.selected_node)->size()>1;
        program->window_lineage = request.hash_lineage && request.kind==p::PhysicalNodeKind::Window;
        program->dedup_lineage = request.hash_lineage && (request.kind==p::PhysicalNodeKind::Distinct || request.kind==p::PhysicalNodeKind::SetOperation);
        const auto *local_sort = dynamic_cast<const p::SortNode *>(request.selected_node.get());
        program->local_sort_lineage = request.hash_lineage && request.kind==p::PhysicalNodeKind::Sort && local_sort &&
            local_sort->parameters().scope==p::OrderScope::PartitionLocal && !request.range;
        program->hash_lineage = request.hash_lineage && !program->aggregate_lineage && !program->window_lineage &&
            !program->dedup_lineage && !program->local_sort_lineage;
        program->composite_join_keys=(request.kind==p::PhysicalNodeKind::HashPartitionedJoin ||
            request.kind==p::PhysicalNodeKind::BroadcastJoin) && request.partition_keys.size()>2;
        program->partial_groups = request.kind==p::PhysicalNodeKind::PartialAggregate && request.aggregate_states.empty();
        program->window_group_limit = request.kind == p::PhysicalNodeKind::WindowGroupLimit;
        program->complete_aggregate = request.kind == p::PhysicalNodeKind::CompleteAggregate;
        program->ordered_distinct = request.kind==p::PhysicalNodeKind::OrderedDistinct && !request.partition_keys.empty();
        program->single_domain = (request.kind == p::PhysicalNodeKind::Distinct && request.partition_keys.empty()) ||
            (request.kind == p::PhysicalNodeKind::OrderedDistinct && request.partition_keys.empty()) ||
            (request.kind == p::PhysicalNodeKind::Window && request.partition_keys.empty());
        auto native_port = [&](uint32_t physical) {
            const auto port = std::find_if(result.ports.begin(), result.ports.end(),
                [&](const p::FragmentPortBinding &binding) { return binding.physical_port == physical; });
            require(port != result.ports.end(), "unknown physical input port"); return port->native_port;
        };
        if(request.kind==p::PhysicalNodeKind::ClosedSubquery) {
            const auto &spec=dynamic_cast<const p::ClosedSubqueryNode &>(*request.selected_node).parameters();
            if(spec.stream_port) {
                program->partitioned_subquery=true;program->probe=native_port(*spec.stream_port);
                for(const auto &input:request.node.inputs)if(input.port!=*spec.stream_port)program->builds.push_back(native_port(input.port));
            }
        }
        if(request.rank) {
            program->rank=request.rank;program->rank->data_port=native_port(program->rank->data_port);
            if(program->rank->role==NativeRankRole::Apply)program->rank->metadata_port=native_port(program->rank->metadata_port);
        }
        if(request.offset) {
            program->offset=request.offset;
            program->offset->data_port=native_port(program->offset->data_port);
            if(program->offset->role==NativeOffsetRole::Apply)program->offset->metadata_port=native_port(program->offset->metadata_port);
        }
        if (request.range) {
            program->range = request.range;
            program->range->data_port = native_port(program->range->data_port);
            if (program->range->role == NativeRangeRole::Route)
                program->range->bounds_port = native_port(program->range->bounds_port);
        }
        if (request.kind == p::PhysicalNodeKind::Generator)
            program->seeded_generator = dynamic_cast<const p::GeneratorNode &>(*request.selected_node).parameters().partitioned_seed;
        if (request.kind == p::PhysicalNodeKind::Sort)
            program->local_pipeline = dynamic_cast<const p::SortNode &>(*request.selected_node).parameters().scope == p::OrderScope::PartitionLocal &&
                !(request.range && request.range->role==NativeRangeRole::Sort);
        if (request.kind == p::PhysicalNodeKind::Limit)
            require(!dynamic_cast<const p::LimitNode &>(*request.selected_node).parameters().from_end, "Tail requires its explicit native phase encoder");
        if (request.kind == p::PhysicalNodeKind::Limit)
            program->local_pipeline = dynamic_cast<const p::LimitNode &>(*request.selected_node).parameters().role == p::SliceRole::LocalCandidate;
        if (request.kind == p::PhysicalNodeKind::PartitionLocal)
            program->local_pipeline = dynamic_cast<const p::PartitionLocalNode &>(*request.selected_node).parameters().partitioned_order;
        if (request.kind == p::PhysicalNodeKind::TopN) {
            require(bool(request.topn),"TopN request has no selected role");
            const auto &spec=dynamic_cast<const p::TopNNode &>(*request.selected_node).parameters();
            NativeTopNContract expected{spec.slice.role==p::SliceRole::LocalCandidate?NativeTopNRole::Local:NativeTopNRole::Global,
                *spec.slice.limit,spec.slice.offset,{}};
            for(const auto &key:spec.order.keys)expected.keys.push_back({key.value.ordinal,key.descending,key.nulls_first});
            require(*request.topn==expected,"TopN request changed selected bounds/order/role");
            program->topn=request.topn->role;
        }
        if (request.broadcast) {
            program->broadcast = NativeBroadcastJoin{native_port(request.broadcast->build_port), native_port(request.broadcast->probe_port)};
            program->nested_loop = request.kind == p::PhysicalNodeKind::PartitionedNestedLoopJoin;
        }
        if (!request.public_result)
            for (size_t i = 0; i < request.node.outputs.front().columns.size(); ++i) {
                const auto value = request.node.outputs.front().columns[i].value;
                const auto &type = program->body.types.at(i);
                const auto inserted = computational_types.emplace(value, type);
                require(inserted.second || inserted.first->second.EqualsIncludingCollation(type),
                    "ValueId changes computational type during Task construction");
            }
        result.checked = materialize(std::move(program), encoding_connection);
        result.fragment = result.checked->fragment();
        return result;
    }
    p::DraftPhysicalPlan finish(const Schema *public_schema = nullptr) {
        require(bool(logical.root), "missing optimized logical tree");
        if (logical.names.empty()) unavailable("zero-column public result protocol is not connected");
        normalize(logical.root);
        connection->context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(std::move(logical.root));
            auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
            logical.root=std::move(bound.plan);
            detail::retain_row_domains(logical.root,*binder,row_witnesses);
            // Shared Window keys must be materialized before strategy grouping.
            // Otherwise a shared key cast can be duplicated across the split and
            // its RANGE endpoint may retain a different binding identity.
            materialize_keys(logical.root,*binder,true);
            d::Planner::VerifyPlan(*connection->context,logical.root);
        });
        evaluation=native_query_detail::evaluation_demands(*logical.root);
        if (needs_window_split(*logical.root)) {
            connection->context->RunFunctionInTransaction([&] {
                auto binder = d::Binder::CreateBinder(*connection->context);
                d::LogicalPlanStatement statement(std::move(logical.root));
                auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
                logical.root = std::move(bound.plan);
                evaluation=native_query_detail::evaluation_demands(*logical.root);
                split_windows(logical.root, *binder);
                logical.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context, logical.root);
            });
        }
        connection->context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement statement(std::move(logical.root));
            auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
            logical.root=std::move(bound.plan);
            size_t generator_nodes=0;
            const auto count_nodes=[&](const auto &self,const d::LogicalOperator &node)->void {
                ++generator_nodes; for (const auto &child : node.children) self(self,*child);
            };
            count_nodes(count_nodes,*logical.root);
            generator_split_budget=generator_nodes<32?32-generator_nodes:0;
            auto &plus = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(
                *connection->context, d::QualifiedName("system", "main", d::Identifier("+")));
            bigint_add_definition = plus.functions.GetFunctionByArguments(
                *connection->context, {d::LogicalType::BIGINT, d::LogicalType::BIGINT});
            count_finalizer = count_finalizer_definition(*connection->context);
            split_constant_generators(logical.root,*binder);
            defer_topn_payload(logical.root,*binder);
            materialize_keys(logical.root,*binder);
            normalize(logical.root,true);
            logical.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context,logical.root);
        });
        if (scalar_boundary_separation && closed_builder().simplify_single_row_scalar_reads(*logical.root)) {
            connection->context->RunFunctionInTransaction([&] {
                logical.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context, logical.root);
            });
        }
        if (closed_grouping) {
            connection->context->RunFunctionInTransaction([&] {
                if (native_query_detail::normalize_grouping_cte_scopes(logical.root)) {
                    logical.root->ResolveOperatorTypes();
                    d::Planner::VerifyPlan(*connection->context,logical.root);
                }
            });
        }
        if (!closed_grouping) {
            evaluation = native_query_detail::evaluation_demands(*logical.root);
            connection->context->RunFunctionInTransaction([&] {
                if (normalize_aggregate_demand_scope(logical.root)) {
                    logical.root->ResolveOperatorTypes();
                    d::Planner::VerifyPlan(*connection->context,logical.root);
                }
            });
        }
        auto public_bindings = logical.root->GetColumnBindings();
        if (has_order(*logical.root)) {
            connection->context->RunFunctionInTransaction([&] {
                auto binder = d::Binder::CreateBinder(*connection->context);
                d::LogicalPlanStatement statement(std::move(logical.root));
                auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
                logical.root = std::move(bound.plan);
                const auto demand = retain_order_fields(logical.root,*binder);
                for (auto &binding : public_bindings) binding = demand.replacements.Resolve(binding);
                if (range_sort) normalize_terminal_order(logical.root);
                logical.root->ResolveOperatorTypes();
                d::Planner::VerifyPlan(*connection->context,logical.root);
            });
        }
        select_window_limits(*logical.root);
        closed_grouping_outputs=public_bindings;
        evaluation = native_query_detail::evaluation_demands(*logical.root);
        if (scalar_boundary_separation) {
            auto selection = closed_builder().separable_scalar_ancestors(*logical.root);
            separable_scalar_ancestors = std::move(selection.ordinary);
            complete_scalar_guards = std::move(selection.complete_input_guards);
            native_inline_dependencies = std::move(selection.inline_dependencies);
        }
        p::DraftPhysicalPlan result(identity, session);
        const auto root = build(*logical.root, result);
        std::vector<p::NativeEvaluationDependency> dependencies;
        std::set<std::pair<p::NodeId,p::NodeId>> unique_dependencies;
        for (const auto &edge : native_inline_dependencies) {
            const auto producer = built_outputs.find(edge.first), consumer = built_outputs.find(edge.second);
            if (producer == built_outputs.end() || consumer == built_outputs.end())
                throw p::EvaluationBoundaryUnavailable("native evaluation path was absorbed by another computation");
            const auto a = producer->second.node, b = consumer->second.node;
            if (a != b && unique_dependencies.emplace(a,b).second) dependencies.push_back({a,b});
        }
        result.set_native_evaluation_dependencies(std::move(dependencies));
        p::ResultContract contract;
        contract.root = root;
        contract.ordering = semantic_order[root];
        const auto root_bindings = logical.root->GetColumnBindings();
        const auto &root_columns = result.plan().output(root).columns;
        for (const auto &binding : public_bindings) {
            const auto found = std::find(root_bindings.begin(),root_bindings.end(),binding);
            require(found != root_bindings.end(), "public output binding lost during order demand construction");
            contract.columns.push_back(root_columns.at(found-root_bindings.begin()));
            contract.bindings.push_back({static_cast<uint32_t>(found-root_bindings.begin()),
                static_cast<uint32_t>(contract.bindings.size()),contract.columns.back().value});
        }
        require(contract.columns.size() == logical.names.size(), "public output name width mismatch");
        if (public_schema) require(public_schema->size() == contract.columns.size(), "public output Schema width mismatch");
        for (size_t i = 0; i < contract.columns.size(); ++i) {
            auto &column = contract.columns[i];
            column.name = logical.names[i].GetIdentifierName();
            if (public_schema) {
                // The PG result description is an actual encoding boundary.
                // Reject an unrepresentable native result before comparing its
                // public signature; never coerce HUGEINT into a nominal Decimal.
                // Check the native result before an internal codec can hide
                // its type behind a storage carrier in the physical columns.
                require(encode_duckdb_type(logical.types.at(i)) == public_schema->at(i).type &&
                    encode_duckdb_type(column.type) == public_schema->at(i).type,
                    "public output type differs from native region: " + column.name + " actual=" + column.type.ToString() +
                    " expected=" + type_sql(public_schema->at(i).type));
                if (!public_schema->at(i).nullable && column.nullable)
                    unavailable("public NOT NULL output requires an unconnected expression proof: " + column.name);
                column.name = public_schema->at(i).name;
                column.nullable = public_schema->at(i).nullable;
            }
        }
        result.set_result(std::move(contract));
        // Estimates are still populated during construction and invalidate older diagnostics.
        for (auto &entry : join_choices)
            result.set_broadcast_candidate(entry.first, std::move(entry.second));
        join_choices.clear();
        result.plan().validate();
        return result;
    }
};

NativePlanningSession::NativePlanningSession(const PhysicalBuildOptions &options, const NativeJoinConstruction &joins)
    : impl_(std::make_unique<Impl>(options, joins)) {}
NativePlanningSession::~NativePlanningSession() = default;
NativePlanningSession::NativePlanningSession(NativePlanningSession &&) noexcept = default;
NativePlanningSession &NativePlanningSession::operator=(NativePlanningSession &&) noexcept = default;
NativePlanningSession::Impl &NativePlanningSession::state() const {
    require(bool(impl_), "native session has been moved from");
    return *impl_;
}
physical::PlanIdentity NativePlanningSession::identity() const { return state().identity; }
physical::SessionId NativePlanningSession::id() const { return state().session; }
const NativeRegionInfo &NativePlanningSession::region(p::RegionRef ref) const { return state().get(ref).info; }
const std::vector<NativePhysicalSource> &NativePlanningSession::source_bindings() const { return state().source_bindings; }

struct NativeLogicalBuild::Impl {
    // The logical tree must be destroyed before its binding session.
    std::unique_ptr<NativePlanningSession> session;
    NativeLogicalPlan plan;
    Schema public_schema;
    std::optional<NativeQueryBlock> grouping;
    PhysicalBuildOptions options;
};
NativeLogicalBuild::NativeLogicalBuild(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
NativeLogicalBuild::~NativeLogicalBuild() = default;
NativeLogicalBuild::NativeLogicalBuild(NativeLogicalBuild &&) noexcept = default;
NativeLogicalBuild &NativeLogicalBuild::operator=(NativeLogicalBuild &&) noexcept = default;
const NativeLogicalBuild::Impl &NativeLogicalBuild::state() const {
    require(impl_ && impl_->session && impl_->plan.root, "native logical build has been consumed");
    return *impl_;
}
p::PlanIdentity NativeLogicalBuild::identity() const { return state().session->identity(); }
p::SessionId NativeLogicalBuild::session_id() const { return state().session->id(); }
const PhysicalBuildOptions &NativeLogicalBuild::options() const { return state().options; }
NativeLogicalPlan NativeLogicalBuild::copy_plan() const {
    const auto &logical = state();
    auto &session = logical.session->state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(logical.plan);
}

NativeLogicalPlan NativePlanningSession::copy_region(p::RegionRef ref) const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.get(ref).plan);
}
NativeLogicalPlan NativePlanningSession::copy_logical_plan() const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    return session.copy(session.logical);
}
void NativePlanningSession::validate_distributed_execution(const p::PreparedPhysicalPlan &prepared) const {
    using K = d::LogicalOperatorType;
    const auto reject = [](const p::PhysicalNode &node, const std::string &reason) {
        unavailable("no safe distributed plan for node " + std::to_string(node.id().value) + ": " + reason);
    };
    // Closed native bodies can contain a whole relational operator even though
    // the outer node only describes a scalar or evaluation boundary.
    const auto physical_scalar = [&](const auto &self, p::OutputRef output) -> bool {
        const auto &producer = prepared.plan().node(output.node);
        if (producer.kind() == p::PhysicalNodeKind::FinalAggregate)
            return static_cast<const p::FinalAggregateNode &>(producer).parameters().groups.empty();
        if (producer.kind() == p::PhysicalNodeKind::CompleteAggregate)
            return static_cast<const p::CompleteAggregateNode &>(producer).parameters().groups.empty();
        if (producer.kind() == p::PhysicalNodeKind::PartitionLocal)
            return self(self, producer.inputs().front().producer);
        if (producer.kind() == p::PhysicalNodeKind::Exchange &&
            static_cast<const p::ExchangeNode &>(producer).parameters().mode == p::ExchangeMode::Gather)
            return self(self, producer.inputs().front().producer);
        return false;
    };
    const auto check_closed = [&](const p::PhysicalNode &node, p::RegionRef region) {
        const auto &body = state().get(region);
        auto &root = *body.plan.root;
        // A proven source-free closure owns one independent native evaluation,
        // including its local VALUES/CTE and scalar guards. It gathers no
        // distributed input. External source/proxy regions still need every
        // ordinary distribution proof below.
        if (body.info.independent_evaluation && body.info.inputs.empty() &&
            node.inputs().empty() && native_fragment_sources(root).empty()) return;
        // A cut Empty leaf is represented by a source proxy inside the native
        // body. Retain its proven zero-row domain across that boundary; source
        // estimates or an unknown/file input never establish this fact.
        const auto empty_output = [&](const auto &self, p::OutputRef ref) -> bool {
            const auto &producer = prepared.plan().node(ref.node);
            if (producer.kind() == p::PhysicalNodeKind::Empty) return true;
            if (producer.kind() == p::PhysicalNodeKind::PartitionLocal ||
                producer.kind() == p::PhysicalNodeKind::SharedRead ||
                producer.kind() == p::PhysicalNodeKind::SharedBoundary ||
                producer.kind() == p::PhysicalNodeKind::Exchange)
                return producer.inputs().size() == 1 && self(self, producer.inputs().front().producer);
            if (producer.kind() == p::PhysicalNodeKind::UnionAll)
                return !producer.inputs().empty() && std::all_of(producer.inputs().begin(), producer.inputs().end(),
                    [&](const auto &input) { return self(self, input.producer); });
            return false;
        };
        // A closed body whose only external values are proven scalar/empty
        // outputs is another local control domain. Internal VALUES/CTE rows do
        // not turn those reduced inputs back into distributed business rows.
        const auto sources = native_fragment_sources(root);
        const bool reduced_inputs = !body.info.inputs.empty() &&
            std::all_of(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &input) {
                return state().scalar_outputs.count(input.producer) || empty_output(empty_output, input.producer);
            }) && std::all_of(sources.begin(), sources.end(), [&](const auto &source) {
                return std::any_of(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &input) {
                    return input.proxy.port == source.port && input.proxy.identity == source.identity &&
                        input.proxy.types == source.types && input.proxy.names == source.names;
                });
            });
        if (reduced_inputs) return;
        std::map<uint64_t, d::LogicalOperator *> empty_cte_inputs;
        const auto collect_ctes = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == K::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2)
                empty_cte_inputs.emplace(op.Cast<d::LogicalMaterializedCTE>().table_index.index, op.children[0].get());
            for (auto &child : op.children) self(self, *child);
        };
        collect_ctes(collect_ctes, root);
        const auto empty_input = [&](const auto &self, d::LogicalOperator &op) -> bool {
            if(op.type==K::LOGICAL_EMPTY_RESULT)return true;
            if(op.type==K::LOGICAL_GET && op.children.empty()) {
                const auto sources=native_fragment_sources(op);
                if(sources.size()!=1)return false;
                const auto input=std::find_if(body.info.inputs.begin(),body.info.inputs.end(),[&](const auto &value){
                    return value.proxy.port==sources[0].port;
                });
                if(input==body.info.inputs.end())return false;
                return empty_output(empty_output, input->producer);
            }
            if (op.type == K::LOGICAL_CTE_REF) {
                const auto producer = empty_cte_inputs.find(op.Cast<d::LogicalCTERef>().cte_index.index);
                return producer != empty_cte_inputs.end() && self(self, *producer->second);
            }
            if (op.type == K::LOGICAL_MATERIALIZED_CTE)
                return op.children.size() == 2 && self(self, *op.children[1]);
            switch(op.type) {
            case K::LOGICAL_PROJECTION: case K::LOGICAL_FILTER: case K::LOGICAL_ORDER_BY:
            case K::LOGICAL_TOP_N: case K::LOGICAL_LIMIT: case K::LOGICAL_DISTINCT: case K::LOGICAL_WINDOW:
                return op.children.size()==1 && self(self,*op.children.front());
            case K::LOGICAL_AGGREGATE_AND_GROUP_BY: {
                const auto &aggregate=op.Cast<d::LogicalAggregate>();
                if(aggregate.groups.empty() || std::any_of(aggregate.grouping_sets.begin(),aggregate.grouping_sets.end(),
                        [](const auto &set){return set.empty();}))return false;
                return op.children.size()==1 && self(self,*op.children.front());
            }
            case K::LOGICAL_UNION: case K::LOGICAL_INTERSECT: case K::LOGICAL_EXCEPT:
            case K::LOGICAL_COMPARISON_JOIN: case K::LOGICAL_ANY_JOIN: case K::LOGICAL_CROSS_PRODUCT:
                return !op.children.empty() && std::all_of(op.children.begin(),op.children.end(),
                    [&](const auto &child){return self(self,*child);});
            default:return false;
            }
        };
        const auto scalar_input = [&](const auto &self, d::LogicalOperator &op) -> bool {
            if (native_scalar_input(op)) return true;
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return false;
                const auto input = std::find_if(body.info.inputs.begin(), body.info.inputs.end(), [&](const auto &value) {
                    return value.proxy.port == sources[0].port;
                });
                if (input == body.info.inputs.end()) return false;
                if (state().scalar_outputs.count(input->producer)) return true;
                const auto prepared_input = std::find_if(node.inputs().begin(), node.inputs().end(),
                    [&](const p::InputPort &value) { return value.port == input->port; });
                return prepared_input != node.inputs().end() &&
                    physical_scalar(physical_scalar, prepared_input->producer);
            }
            return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_LIMIT) &&
                op.children.size() == 1 && self(self, *op.children.front());
        };
        const auto walk = [&](const auto &self, d::LogicalOperator &op) -> void {
            const auto join_type = op.type == K::LOGICAL_COMPARISON_JOIN ? op.Cast<d::LogicalComparisonJoin>().join_type :
                op.type == K::LOGICAL_ANY_JOIN ? op.Cast<d::LogicalAnyJoin>().join_type : d::JoinType::INVALID;
            const bool ordinary_join = op.type == K::LOGICAL_CROSS_PRODUCT || (join_type != d::JoinType::INVALID &&
                join_type != d::JoinType::MARK && join_type != d::JoinType::SINGLE);
            const auto has_non_scalar_input = [&] {
                return std::any_of(op.children.begin(), op.children.end(), [&](const auto &child) {
                    return !scalar_input(scalar_input, *child) && !empty_input(empty_input,*child);
                });
            };
            if (ordinary_join && has_non_scalar_input()) {
                // Describe the actual rejected region without serializing SQL,
                // expressions or VALUES payloads. Bound both traversal and text.
                const auto describe = [](const d::LogicalOperator &start) {
                    size_t remaining = 24;
                    const auto render = [&](const auto &visit, const d::LogicalOperator &entry) -> std::string {
                        if (!remaining) return "...";
                        --remaining;
                        auto text = entry.GetName();
                        if (text.size() > 64) text.resize(64);
                        if (entry.type == K::LOGICAL_CTE_REF)
                            text += "#" + std::to_string(entry.Cast<d::LogicalCTERef>().cte_index.index);
                        else if (entry.type == K::LOGICAL_MATERIALIZED_CTE)
                            text += "#" + std::to_string(entry.Cast<d::LogicalMaterializedCTE>().table_index.index);
                        else if (entry.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY)
                            text += "[groups=" + std::to_string(entry.Cast<d::LogicalAggregate>().groups.size()) + "]";
                        if (!entry.children.empty()) {
                            text += "(";
                            bool first = true;
                            for (const auto &child : entry.children) {
                                if (!first) text += ",";
                                first = false;
                                if (!remaining) { text += "..."; break; }
                                text += visit(visit, *child);
                            }
                            text += ")";
                        }
                        return text;
                    };
                    return render(render, start);
                };
                reject(node, "closed evaluation would execute an ordinary JOIN in a single task; join=" +
                    describe(op) + "; region=" + describe(root));
            }
            if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY &&
                !op.Cast<d::LogicalAggregate>().groups.empty() && has_non_scalar_input())
                reject(node, "closed evaluation would execute GROUP BY in a single task");
            if (op.type == K::LOGICAL_DISTINCT && has_non_scalar_input())
                reject(node, "closed evaluation would execute DISTINCT in a single task");
            if ((op.type == K::LOGICAL_INTERSECT || op.type == K::LOGICAL_EXCEPT) && has_non_scalar_input())
                reject(node, "closed evaluation would execute INTERSECT or EXCEPT in a single task");
            if (op.type == K::LOGICAL_WINDOW && has_non_scalar_input() &&
                std::any_of(op.expressions.begin(), op.expressions.end(), [](const auto &expression) {
                    return !expression->template Cast<d::BoundWindowExpression>().Partitions().empty();
                }))
                reject(node, "closed evaluation would execute a partitioned window in a single task");
            for (const auto &child : op.children) self(self, *child);
        };
        walk(walk, root);
    };
    for (const auto &entry : prepared.plan().nodes()) {
        const auto &node = *entry.second;
        switch (node.kind()) {
        case p::PhysicalNodeKind::SingleJoin:
            reject(node, "JOIN would gather its inputs into a single task");
            break;
        case p::PhysicalNodeKind::Distinct:
            if (!dynamic_cast<const p::DistinctNode &>(node).parameters().hash)
                reject(node, "DISTINCT has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::OrderedDistinct:
            if (!dynamic_cast<const p::OrderedDistinctNode &>(node).parameters().hash)
                reject(node, "DISTINCT ON has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::SetOperation:
            if (!dynamic_cast<const p::SetOperationNode &>(node).parameters().hash)
                reject(node, "INTERSECT or EXCEPT has no complete group partitioning");
            break;
        case p::PhysicalNodeKind::Window: {
            const auto &window = dynamic_cast<const p::WindowNode &>(node).parameters();
            if (!window.partition_keys.empty() && !window.hash)
                reject(node, "partitioned window has no complete group partitioning");
            break;
        }
        case p::PhysicalNodeKind::SingleRegion:
            check_closed(node, dynamic_cast<const p::SingleRegionNode &>(node).parameters().computation);
            break;
        case p::PhysicalNodeKind::ClosedSubquery: {
            const auto &subquery = dynamic_cast<const p::ClosedSubqueryNode &>(node).parameters();
            if (!subquery.stream_port) check_closed(node, subquery.computation);
            break;
        }
        default:
            break;
        }
    }
}

void NativePlanningSession::validate_partitioned_execution(
    const p::PreparedPhysicalPlan &prepared, const p::PartitionedPhysicalPlan &partitioned) const {
    using K = d::LogicalOperatorType;
    using P = p::PhysicalNodeKind;
    const auto &plan = prepared.plan();
    const auto is_gather = [](const p::PhysicalNode &node) {
        return node.kind() == P::Exchange &&
            static_cast<const p::ExchangeNode &>(node).parameters().mode == p::ExchangeMode::Gather;
    };
    const auto is_state = [](const auto &column) { return column.role == p::ValueRole::AggregateState; };
    // A capped lower bound in the selected partition domain. An aligned
    // Union can overlay branches, while concatenated Union allocates disjoint
    // partition IDs. Window and aggregate fallbacks can also recognize
    // unaggregated Join output domains.
    enum class JoinRows { None, Hash, Partitioned };
    const auto is_partitioned_join = [](P kind) {
        return kind == P::HashPartitionedJoin || kind == P::BroadcastJoin ||
            kind == P::PartitionedNestedLoopJoin;
    };
    const auto forwards_source_partitions = [](P kind) {
        return kind == P::PartitionLocal || kind == P::SharedRead || kind == P::SharedBoundary;
    };
    std::map<std::pair<p::OutputRef, JoinRows>, size_t> source_partition_bounds;
    const auto source_partitions = [&](const auto &self, p::OutputRef ref, JoinRows join_rows) -> size_t {
        const auto key = std::make_pair(ref, join_rows);
        const auto cached = source_partition_bounds.find(key);
        if (cached != source_partition_bounds.end()) return cached->second;
        const auto &node = plan.node(ref.node);
        size_t count = 0;
        if (node.kind() == P::Source) {
            const auto source = static_cast<const p::SourceNode &>(node).parameters().source;
            const auto estimate = plan.estimates().find(ref);
            // A zero-row Parquet occurrence can still have one read partition.
            const bool known_empty = estimate != plan.estimates().end() && estimate->second.rows == 0;
            if (!plan.sources().at(source).empty && !known_empty)
                count = partitioned.output(ref).partitions.size();
        } else if ((join_rows == JoinRows::Hash && node.kind() == P::HashPartitionedJoin) ||
                   (join_rows == JoinRows::Partitioned && is_partitioned_join(node.kind()))) {
            count = partitioned.output(ref).partitions.size();
        } else if (forwards_source_partitions(node.kind())) {
            count = self(self, node.inputs().front().producer, join_rows);
        } else if (node.kind() == P::UnionAll) {
            const bool concatenated = partitioned.output(ref).concatenated_inputs;
            for (const auto &branch : node.inputs()) {
                const auto child = self(self, branch.producer, join_rows);
                count = concatenated ? count + child : std::max(count, child);
                if (count >= 2) break;
            }
        }
        return source_partition_bounds.emplace(key, std::min<size_t>(2, count)).first->second;
    };
    const auto concentrates_source_rows = [&](const p::PhysicalNode &consumer,
                                              JoinRows join_rows,
                                              const std::set<uint32_t> *window_ports = nullptr) {
        std::set<p::OutputRef> producers;
        size_t partitions = 0;
        for (const auto &edge : consumer.inputs()) {
            if (window_ports && !window_ports->count(edge.port)) continue;
            auto ref = edge.producer;
            const auto *input = &plan.node(ref.node);
            if (input->kind() == P::Sort &&
                static_cast<const p::SortNode &>(*input).parameters().scope == p::OrderScope::PartitionLocal) {
                ref = input->inputs().front().producer;
                input = &plan.node(ref.node);
            }
            if (is_gather(*input)) ref = input->inputs().front().producer;
            const auto &columns = plan.output(ref).columns;
            auto producer = ref;
            if (window_ports) {
                // Two ports can read the same materialized occurrence. Its
                // forwarding nodes do not create another producer partition.
                for (;;) {
                    const auto &forward = plan.node(producer.node);
                    if (!forwards_source_partitions(forward.kind())) break;
                    producer = forward.inputs().front().producer;
                }
            }
            if (std::none_of(columns.begin(), columns.end(), is_state) && producers.insert(producer).second)
                partitions += source_partitions(source_partitions, producer, join_rows);
            if (partitions > 1) return true;
        }
        return false;
    };
    // A materialized CTE outputs its continuation. A bound read enters
    // that owner's producer in its outer scope, where the owner is not visible.
    using CteScope = std::vector<d::LogicalOperator *>;
    const auto cte_input = [](d::LogicalOperator &op, CteScope &scope) -> d::LogicalOperator * {
        if (op.type == K::LOGICAL_MATERIALIZED_CTE) {
            if (op.children.size() != 2 ||
                !op.Cast<d::LogicalMaterializedCTE>().correlated_columns.empty()) return nullptr;
            scope.push_back(&op);
            return op.children[1].get();
        }
        const auto &ref = op.Cast<d::LogicalCTERef>();
        if (ref.is_recurring || ref.correlated_columns) return nullptr;
        while (!scope.empty()) {
            auto &owner = *scope.back();
            scope.pop_back();
            if (owner.Cast<d::LogicalMaterializedCTE>().table_index == ref.cte_index)
                return owner.children[0].get();
        }
        return nullptr;
    };
    const auto closed_window_concentrates = [&](const p::PhysicalNode &node, bool require_finite) {
        if (node.kind() != P::SingleRegion) return false;
        const auto &spec = static_cast<const p::SingleRegionNode &>(node).parameters();
        if (require_finite && spec.reason != p::SingleRegionReason::ClosedEvaluation) return false;
        const auto &region = state().get(spec.computation);
        std::set<uint32_t> ports;
        std::set<const d::LogicalOperator *> visited;
        const auto collect_ports = [&](const auto &self, d::LogicalOperator &op, CteScope scope) -> bool {
            // A shared native producer can be reached by multiple bound reads.
            if (!visited.insert(&op).second) return true;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                auto *input = cte_input(op, scope);
                return input && self(self, *input, std::move(scope));
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                const auto sources = native_fragment_sources(op);
                if (sources.size() != 1) return false;
                const auto mapped = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                    [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
                if (mapped == region.info.inputs.end()) return false;
                ports.insert(mapped->port);
                return true;
            }
            if (op.type == K::LOGICAL_DUMMY_SCAN || op.type == K::LOGICAL_EMPTY_RESULT)
                return op.children.empty();
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all)
                return std::all_of(op.children.begin(), op.children.end(), [&](const auto &child) {
                    return self(self, *child, scope);
                });
            return (op.type == K::LOGICAL_PROJECTION || op.type == K::LOGICAL_FILTER ||
                    op.type == K::LOGICAL_ORDER_BY || op.type == K::LOGICAL_WINDOW ||
                    op.type == K::LOGICAL_EXPRESSION_GET) &&
                op.children.size() == 1 && self(self, *op.children.front(), std::move(scope));
        };
        CteScope scope;
        bool finite = false;
        auto *op = region.plan.root.get();
        while (op) {
            if (op->type == K::LOGICAL_MATERIALIZED_CTE || op->type == K::LOGICAL_CTE_REF) {
                op = cte_input(*op, scope);
                continue;
            }
            if (op->children.size() != 1) break;
            switch (op->type) {
            case K::LOGICAL_WINDOW:
                return (!require_finite || finite) &&
                    std::all_of(op->expressions.begin(), op->expressions.end(), [](const auto &expression) {
                        return expression->template Cast<d::BoundWindowExpression>().Partitions().empty();
                    }) && collect_ports(collect_ports, *op->children.front(), std::move(scope)) &&
                    concentrates_source_rows(node, JoinRows::Partitioned, &ports);
            case K::LOGICAL_PROJECTION:
            case K::LOGICAL_FILTER:
            case K::LOGICAL_ORDER_BY:
                break;
            case K::LOGICAL_LIMIT:
            case K::LOGICAL_TOP_N:
                finite = true;
                break;
            default:
                return false;
            }
            op = op->children.front().get();
        }
        return false;
    };
    const auto traces_single_input = [&](P kind) {
        return forwards_source_partitions(kind) || kind == P::TopN || kind == P::Limit || kind == P::Sort;
    };
    const auto first_concentrating_gather = [&](p::OutputRef upstream) -> std::optional<p::OutputRef> {
        // A candidate applied to an already-Single input cannot bound an
        // earlier Gather. Follow it, and any Gather with one producer
        // partition, until the first boundary that actually concentrates rows.
        while (partitioned.output(upstream).partitions.size() == 1) {
            const auto &input = plan.node(upstream.node);
            if (is_gather(input)) {
                const auto producer = input.inputs().front().producer;
                if (partitioned.output(producer).partitions.size() > 1) return upstream;
            } else if (input.inputs().size() != 1 || !traces_single_input(input.kind())) {
                break;
            }
            upstream = input.inputs().front().producer;
        }
        return {};
    };
    const auto gathers_input_rows = [&](p::OutputRef gather, bool require_source_proof, JoinRows join_rows = JoinRows::None) {
        const auto producer = plan.node(gather.node).inputs().front().producer;
        const auto &columns = plan.output(producer).columns;
        return (!require_source_proof || source_partitions(source_partitions, producer, join_rows) > 1) &&
            std::none_of(columns.begin(), columns.end(), is_state);
    };

    const auto validate_closed_finite_filter = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedEvaluation ||
            spec.semantic_families != std::vector<std::string>{"evaluation_demand"}) return;
        const auto &region = state().get(spec.computation);
        auto &root = *region.plan.root;
        if (root.type == K::LOGICAL_LIMIT && root.children.size() == 1) {
            const auto &limit = root.Cast<d::LogicalLimit>().limit_val;
            if (limit.Type() != d::LimitNodeType::CONSTANT_VALUE || limit.GetConstantValue() == 0) return;
        } else if (root.type != K::LOGICAL_MATERIALIZED_CTE || root.children.size() != 2) {
            return;
        }

        if (root.type == K::LOGICAL_MATERIALIZED_CTE) {
            // Reuse the same scoped proof on the frozen body. A complete reader
            // dominates finite readers; a finite filter elsewhere in the region
            // does not imply that this producer is finitely consumed.
            const auto demands = native_query_detail::evaluation_demands(root);
            const auto producer_demand = demands.shared.find(root.Cast<d::LogicalMaterializedCTE>().table_index.index);
            if (producer_demand == demands.shared.end() || !native_query_detail::finite_demand(producer_demand->second) ||
                (producer_demand->second.kind == native_query_detail::DemandKind::Prefix &&
                 producer_demand->second.rows == 0)) return;
        }

        const auto validate_branch = [&](const auto &self, d::LogicalOperator &op, bool sensitive_filter) -> void {
            if (op.type == K::LOGICAL_UNION && op.Cast<d::LogicalSetOperation>().setop_all) {
                for (auto &child : op.children) self(self, *child, sensitive_filter);
                return;
            }
            if ((op.type == K::LOGICAL_FILTER || op.type == K::LOGICAL_PROJECTION) && op.children.size() == 1) {
                sensitive_filter |= op.type == K::LOGICAL_FILTER && native_query_detail::evaluation_sensitive(op);
                self(self, *op.children.front(), sensitive_filter);
                return;
            }
            if (!sensitive_filter || op.type != K::LOGICAL_GET || !op.children.empty()) return;
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(input->producer);
            if (!gather) return;
            auto producer = plan.node(gather->node).inputs().front().producer;
            while (forwards_source_partitions(plan.node(producer.node).kind()))
                producer = plan.node(producer.node).inputs().front().producer;
            if (!is_partitioned_join(plan.node(producer.node).kind()) ||
                !gathers_input_rows(*gather, true, JoinRows::Partitioned)) return;
            unavailable("filter has no safe distributed plan: finite filter would gather input rows into one task");
        };
        validate_branch(validate_branch, *root.children.front(), false);
    };

    const auto validate_closed_global_aggregate = [&](const p::SingleRegionNode &node) {
        const auto &spec = node.parameters();
        if (spec.reason != p::SingleRegionReason::ClosedNativeRegion ||
            spec.semantic_families != std::vector<std::string>{"global_aggregate_finalize"}) return;
        const auto &region = state().get(spec.computation);

        // Check the prepared producer of each proxy reached through an
        // ungrouped aggregate. Preparation may have inserted a Gather.
        const auto validate_proxy = [&](d::LogicalOperator &op) {
            const auto sources = native_fragment_sources(op);
            if (sources.size() != 1) return;
            const auto region_input = std::find_if(region.info.inputs.begin(), region.info.inputs.end(),
                [&](const NativeRegionInput &input) { return input.proxy.port == sources.front().port; });
            if (region_input == region.info.inputs.end()) return;
            const auto prepared_input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const p::InputPort &input) { return input.port == region_input->port; });
            if (prepared_input == node.inputs().end()) return;
            const auto gather = first_concentrating_gather(prepared_input->producer);
            if (gather && gathers_input_rows(*gather, true, JoinRows::Partitioned))
                unavailable("aggregate has no safe distributed plan: closed global aggregate would gather input rows into one task");
        };

        // Scalar CROSS JOIN branches can read the same bound CTE producer.
        // Keep each branch's scope and remember whether its path crossed an
        // aggregate, even when an outer aggregate already consumes reduced rows.
        std::set<const d::LogicalOperator *> visited[2];
        const auto walk = [&](const auto &self, d::LogicalOperator &op, CteScope scope, bool found_aggregate) -> void {
            if (!visited[found_aggregate].insert(&op).second) return;
            if (op.type == K::LOGICAL_MATERIALIZED_CTE || op.type == K::LOGICAL_CTE_REF) {
                if (auto *input = cte_input(op, scope)) self(self, *input, std::move(scope), found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_CROSS_PRODUCT && op.children.size() == 2) {
                for (const auto &child : op.children) self(self, *child, scope, found_aggregate);
                return;
            }
            if (op.type == K::LOGICAL_GET && op.children.empty()) {
                if (found_aggregate) validate_proxy(op);
                return;
            }
            if (op.children.size() != 1) return;
            if (op.type == K::LOGICAL_AGGREGATE_AND_GROUP_BY) {
                if (!op.Cast<d::LogicalAggregate>().groups.empty()) return;
                found_aggregate = true;
            } else if (op.type != K::LOGICAL_PROJECTION &&
                       (found_aggregate ? op.type != K::LOGICAL_FILTER : op.type != K::LOGICAL_LIMIT)) {
                return;
            }
            self(self, *op.children.front(), std::move(scope), found_aggregate);
        };
        walk(walk, *region.plan.root, {}, false);
    };

    // Keep GroupingSets diagnostics ahead of those on upstream operators.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if (node.kind() != P::GroupingSetsAggregate) continue;
        const auto direct_input = node.inputs().front().producer;
        if (const auto gather = first_concentrating_gather(direct_input)) {
            const bool direct = *gather == direct_input;
            if (gathers_input_rows(*gather, !direct)) {
                if (direct)
                    unavailable("GROUPING SETS has no safe distributed plan: native fallback would gather input rows into one task");
                unavailable("GROUPING SETS has no safe distributed plan: upstream operator would gather input rows into one task");
            }
        }
        const auto &input = plan.node(direct_input.node);
        if (closed_window_concentrates(input, false))
            unavailable("GROUPING SETS has no safe distributed plan: upstream window would gather input rows into one task");
    }
    // Keep required complete domains, but reject a fallback that would
    // concentrate source rows instead of using a proven decomposition.
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if ((state().finite_global_windows.count(node.id()) && concentrates_source_rows(node, JoinRows::None)) ||
            closed_window_concentrates(node, true))
            unavailable("global window has no safe distributed plan: finite consumption would gather input rows into one task");
        const char *gather_error = nullptr;
        auto join_rows = JoinRows::None;
        if (node.kind() == P::Sort &&
            static_cast<const p::SortNode &>(node).parameters().scope == p::OrderScope::Global) {
            gather_error = "ORDER BY has no safe distributed plan: global sort would gather input rows into one task";
        } else if (node.kind() == P::TopN &&
            static_cast<const p::TopNNode &>(node).parameters().slice.role == p::SliceRole::GlobalFinal) {
            gather_error = "TOP N has no safe distributed plan: global TopN would gather input rows into one task";
        } else if (node.kind() == P::Window &&
            static_cast<const p::WindowNode &>(node).parameters().partition_keys.empty()) {
            gather_error = "global window has no safe distributed plan: complete window would gather input rows into one task";
            join_rows = JoinRows::Partitioned;
        } else if (node.kind() == P::CompleteAggregate &&
            static_cast<const p::CompleteAggregateNode &>(node).parameters().groups.empty()) {
            gather_error = "aggregate has no safe distributed plan: complete global aggregate would gather input rows into one task";
            join_rows = JoinRows::Hash;
        }
        if (gather_error) {
            const auto gather = first_concentrating_gather(node.inputs().front().producer);
            if (gather && gathers_input_rows(*gather, true, join_rows)) unavailable(gather_error);
        }
        if (node.kind() == P::SingleRegion) {
            const auto &region = static_cast<const p::SingleRegionNode &>(node);
            validate_closed_global_aggregate(region);
            validate_closed_finite_filter(region);
        }
    }
}

NativePhysicalBuild::NativePhysicalBuild(std::unique_ptr<NativePlanningSession> owner, p::DraftPhysicalPlan draft)
    : session(std::move(owner)), plan(std::move(draft)) {
    require(session && session->id() == plan.plan().session() && session->identity() == plan.plan().identity(),
        "native session and owned physical plan identities differ");
}
p::EncodedPhysicalFragment encode_native_region(NativePlanningSession &owner, const p::FragmentRequest &request) {
    auto &state = owner.state();
    std::lock_guard<std::mutex> guard(state.copy_mutex);
    return state.encode(request);
}
namespace {
// Retain the existing native eligibility and cardinality facts. Policy and
// numerical cost accumulation belong to the independent optimizer.
std::optional<long double> collect_join_order_statistics(d::LogicalOperator &op, d::ClientContext &context,
        p::JoinOrderStatistics &statistics) {
    using K = d::LogicalOperatorType;
    if (op.HasSideEffects() || op.HasVolatileExpressions()) return {};
    std::vector<long double> inputs;
    for (auto &child : op.children) {
        const auto rows = collect_join_order_statistics(*child, context, statistics);
        if (!rows) return {};
        inputs.push_back(*rows);
    }
    if (op.type == K::LOGICAL_DELIM_JOIN) return {};
    const auto comparison = op.type == K::LOGICAL_COMPARISON_JOIN;
    const auto arbitrary = op.type == K::LOGICAL_ANY_JOIN;
    if (!comparison && !arbitrary && op.type != K::LOGICAL_CROSS_PRODUCT)
        return static_cast<long double>(op.EstimateCardinality(context));

    if (inputs.size() != 2 || ((comparison || arbitrary) &&
        op.Cast<d::LogicalJoin>().join_type != d::JoinType::INNER)) return {};
    const auto hash_key = [](const auto &condition) {
        if (!condition.IsComparison()) return false;
        const auto comparison_type = condition.GetComparisonType();
        if (comparison_type != d::ExpressionType::COMPARE_EQUAL &&
            comparison_type != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) return false;
        const auto &left = condition.GetLHS();
        const auto &right = condition.GetRHS();
        return left.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            right.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            left.GetReturnType() == right.GetReturnType() &&
            native_join_hash_type(left.GetReturnType(), true);
    };
    const bool keyed = comparison && [&] {
        const auto &conditions = op.Cast<d::LogicalComparisonJoin>().conditions;
        return std::any_of(conditions.begin(), conditions.end(), hash_key);
    }();
    const auto rows = static_cast<long double>(op.EstimateCardinality(context));
    statistics.push_back({keyed, inputs[0], inputs[1], rows,
        op.children[0]->types.size(), op.children[1]->types.size(), op.types.size()});
    return rows;
}
} // namespace

std::optional<p::JoinOrderStatistics> NativePlanningSession::join_order_statistics() const {
    auto &session = state();
    std::lock_guard<std::mutex> guard(session.copy_mutex);
    require(bool(session.logical.root), "missing native logical plan");
    p::JoinOrderStatistics statistics;
    if (!collect_join_order_statistics(*session.logical.root, *session.connection->context, statistics)) return {};
    return statistics;
}

// For a single inner comparison join, track which side owns fallible
// keys. Reordering this join can turn lazy probe evaluation into eager
// build evaluation when fixed-source cardinality is unavailable.
static std::optional<std::pair<bool,bool>> single_inner_fallible_keys(d::LogicalOperator &root) {
    auto *op = &root;
    while (op->children.size() == 1 &&
           (op->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
            (op->type == d::LogicalOperatorType::LOGICAL_FILTER && !native_query_detail::evaluation_sensitive(*op))))
        op = op->children.front().get();
    if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) return {};
    const auto &join = op->Cast<d::LogicalComparisonJoin>();
    if (join.join_type != d::JoinType::INNER || join.conditions.empty()) return {};
    const auto source = [](d::LogicalOperator *input) {
        while ((input->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
                input->type == d::LogicalOperatorType::LOGICAL_FILTER) && input->children.size() == 1)
            input = input->children.front().get();
        return input->type == d::LogicalOperatorType::LOGICAL_GET && input->children.empty() &&
            native_fragment_sources(*input).size() == 1;
    };
    if (!source(op->children[0].get()) || !source(op->children[1].get())) return {};
    std::pair<bool,bool> fallible{};
    for (const auto &condition : join.conditions) {
        if (!condition.IsComparison() || condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL)
            return {};
        fallible.first |= condition.GetLHS().CanThrow();
        fallible.second |= condition.GetRHS().CanThrow();
    }
    return fallible;
}

// DuckDB's filter pushdown runs before join ordering can produce RIGHT_SEMI.
// Move a one-key existence test below a pure inner join when its key belongs
// to exactly one input. This keeps the joined side's bindings and the original
// semi-join producer while making the filtered input available to the Join.
static void push_right_semi_below_inner(d::unique_ptr<d::LogicalOperator> &root) {
    for (auto &child : root->children) push_right_semi_below_inner(child);
    if (root->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || root->children.size() != 2) return;
    auto &semi = root->Cast<d::LogicalComparisonJoin>();
    if (semi.join_type != d::JoinType::RIGHT_SEMI || semi.conditions.size() != 1 ||
        !semi.conditions.front().IsComparison() ||
        semi.conditions.front().GetComparisonType() != d::ExpressionType::COMPARE_EQUAL ||
        root->children[1]->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) return;
    auto &inner = root->children[1]->Cast<d::LogicalComparisonJoin>();
    if (inner.join_type != d::JoinType::INNER || inner.children.size() != 2 || inner.conditions.empty()) return;
    const auto safe_tree = [&](const auto &self,d::LogicalOperator &node)->bool {
        if (native_query_detail::evaluation_sensitive(node)) return false;
        for (auto &child:node.children) if (!self(self,*child)) return false;
        return true;
    };
    if (native_query_detail::evaluation_sensitive(inner) ||
        !safe_tree(safe_tree,*inner.children[0]) || !safe_tree(safe_tree,*inner.children[1])) return;
    const auto &key = semi.conditions.front().GetRHS();
    const auto &other_key = semi.conditions.front().GetLHS();
    if (key.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF ||
        other_key.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return;
    const auto &ref = key.Cast<d::BoundColumnRefExpression>();
    const auto &other_ref = other_key.Cast<d::BoundColumnRefExpression>();
    if (ref.Depth() != 0 || other_ref.Depth() != 0) return;
    const auto contains = [&](d::LogicalOperator &node,d::ColumnBinding binding) {
        const auto bindings = node.GetColumnBindings();
        return std::find(bindings.begin(), bindings.end(), binding) != bindings.end();
    };
    if (!contains(*root->children[0],other_ref.Binding())) return;
    const bool first = contains(*inner.children[0],ref.Binding());
    const bool second = contains(*inner.children[1],ref.Binding());
    if (first == second) return;
    const size_t side = first ? 0 : 1;
    const auto before = root->GetColumnBindings();
    const auto before_types = root->types;
    auto projection = std::move(semi.right_projection_map);
    auto moved_semi = std::move(root);
    auto moved_inner = std::move(moved_semi->children[1]);
    moved_semi->children[1] = std::move(moved_inner->children[side]);
    moved_inner->children[side] = std::move(moved_semi);
    if (projection.empty()) root = std::move(moved_inner);
    else {
        auto filter = d::make_uniq<d::LogicalFilter>();
        filter->projection_map = std::move(projection);
        filter->children.push_back(std::move(moved_inner));
        root = std::move(filter);
    }
    root->ResolveOperatorTypes();
    require(root->GetColumnBindings() == before && root->types == before_types,
        "semi pushdown changed output bindings or types");
}

std::optional<NativeLogicalPlan> NativePlanningSession::Impl::build_logical_plan(
        const NativeQuery &query, const TableCatalog &fixed, const PhysicalBuildOptions &options) {
    const auto sources = [&] { StartupTrace timing("master","native.bind_sources");
        return native_query_detail::bind_sources(*connection, query, fixed, binding_options(options)); }();
    for (const auto &source : sources) import_source(source, fixed.at(source.identity));

    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = [&] { StartupTrace timing("master","native.build_ast");
        return native_query_detail::build_query(*connection, query); }();

    // Preserve finite payload evaluation before optional optimizer passes can
    // insert compressed-key projection layers between Order and its payload.
    const auto disabled = disabled_native_optimizer_rules(options.optimizer);
    const bool can_reorder = !disabled.count(NativeOptimizerRule::JoinOrder) ||
        !disabled.count(NativeOptimizerRule::BuildSideProbeSide);
    const bool uncertain_rows = std::any_of(sources.begin(), sources.end(), [&](const auto &source) {
        const auto &table = fixed.at(source.identity);
        return !table.empty_source && (!table.statistics || !table.statistics->rows_known);
    });
    std::optional<std::pair<bool,bool>> original_keys;
    auto optimized_plan = [&] { StartupTrace timing("master","native.logical_plan");
        return plan_native_query(*connection, std::move(statement),
        [&](d::unique_ptr<d::LogicalOperator> &root, d::Binder &binder) {
            if (can_reorder && uncertain_rows) original_keys = single_inner_fallible_keys(*root);
            defer_topn_payload(root, binder);
        }); }();
    push_right_semi_below_inner(optimized_plan.root);
    if (original_keys && original_keys->first && !original_keys->second) {
        const auto optimized = single_inner_fallible_keys(*optimized_plan.root);
        // Rebind in an isolated session before physical lowering if a fallible
        // key moved from the probe side to the eagerly evaluated build side.
        if (optimized && optimized->second && !optimized->first) return std::nullopt;
    }
    if (independent_grouping_sets) {
        StartupTrace timing("master","native.grouping_rewrite");
        connection->context->RunFunctionInTransaction([&] {
            auto binder = d::Binder::CreateBinder(*connection->context);
            d::LogicalPlanStatement rebound(std::move(optimized_plan.root));
            auto bound = binder->Bind(static_cast<d::SQLStatement &>(rebound));
            optimized_plan.root = std::move(bound.plan);
            d::Optimizer optimizer(*binder, *connection->context);
            independent_grouping::IndependentGroupingSets rewrite(optimizer);
            rewrite.VisitOperator(optimized_plan.root);
            optimized_plan.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection->context, optimized_plan.root);
        });
    }
    return optimized_plan;
}

p::DraftPhysicalPlan NativePlanningSession::Impl::build_physical_plan(
        NativeLogicalPlan optimized_plan, const Schema &public_schema, std::optional<NativeQueryBlock> grouping_spec) {
    logical = std::move(optimized_plan);
    bool native_grouping_sets=false;
    std::function<void(d::LogicalOperator &)> grouping=[&](d::LogicalOperator &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
            native_grouping_sets |= op.Cast<d::LogicalAggregate>().grouping_sets.size()>1;
        for(auto &child:op.children)grouping(*child);
    };
    grouping(*logical.root);
    // A rewritten cascade is already an ordinary CTE/aggregate/Union graph.
    if (grouping_spec && native_grouping_sets) closed_grouping = std::move(grouping_spec);
    StartupTrace timing("master","native.physical_graph");
    return finish(&public_schema);
}

NativeLogicalBuild bind_native_logical_query(const NativeQuery &query, const TableCatalog &fixed,
    const PhysicalBuildOptions &options, const NativeJoinConstruction &joins) {
    if (query.native_analysis_only) unavailable("analysis template cannot execute");
    validate_native_query(query);
    if (query.native_query_version < 9)
        unavailable("owned scoped native Query is required; no historical adapter");
    auto result = std::make_unique<NativeLogicalBuild::Impl>();
    result->session.reset(new NativePlanningSession(options, joins));
    auto logical_plan = result->session->state().build_logical_plan(query, fixed, options);
    if (!logical_plan) {
        auto retained = options;
        retained.runtime.reset();
        retained.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
        retained.optimizer.rules[NativeOptimizerRule::BuildSideProbeSide] = false;
        return bind_native_logical_query(query, fixed, retained, joins);
    }
    result->plan = std::move(*logical_plan);
    const auto &root_block = query.native_blocks.at(query.native_root - 1);
    result->public_schema = root_block.output_schema;
    if (!root_block.grouping_sets.empty()) result->grouping = root_block;
    result->options = options;
    return NativeLogicalBuild(std::move(result));
}

NativePhysicalBuild build_native_physical_plan(NativeLogicalBuild logical) {
    auto input = std::move(logical.impl_);
    require(input && input->session && input->plan.root, "native logical build has been consumed");
    auto draft = input->session->state().build_physical_plan(std::move(input->plan), input->public_schema,
        std::move(input->grouping));
    return {std::move(input->session), std::move(draft)};
}

} // namespace lemo
