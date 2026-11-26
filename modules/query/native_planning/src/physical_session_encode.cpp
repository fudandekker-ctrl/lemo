#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/task.hpp"
#include "cte_scopes.hpp"
#include <lemo/native_planning/state.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

std::shared_ptr<const TaskComputationBase> NativePlanningSession::Impl::materialize(std::unique_ptr<TaskProgram> program, d::Connection &encoding) {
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

bool NativePlanningSession::Impl::same_columns(const p::Columns &a, const p::Columns &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (a[i].value != b[i].value || !a[i].type.EqualsIncludingCollation(b[i].type) || a[i].nullable != b[i].nullable || a[i].role != b[i].role ||
            a[i].comparison.domain != b[i].comparison.domain || a[i].comparison.collation != b[i].comparison.collation ||
            a[i].comparison.nulls_equal != b[i].comparison.nulls_equal || a[i].comparison.nans_equal != b[i].comparison.nans_equal || a[i].comparison.decoded_type != b[i].comparison.decoded_type) return false;
    return true;
}

bool NativePlanningSession::Impl::same_slots(const std::vector<p::SlotBinding> &a, const std::vector<p::SlotBinding> &b) {
    if (a.size() != b.size()) return false;
    for (const auto &x : a) {
        const auto found = std::find_if(b.begin(),b.end(),[&](const p::SlotBinding &y) { return x.target_ordinal == y.target_ordinal; });
        if (found == b.end() || x.source_ordinal != found->source_ordinal || x.value != found->value) return false;
    }
    return true;
}

void NativePlanningSession::Impl::check_shared_request(const p::FragmentRequest &request) const {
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

void NativePlanningSession::Impl::check_union_request(const p::FragmentRequest &request) const {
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

void NativePlanningSession::Impl::check_range_request(const p::FragmentRequest &request) {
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

p::EncodedPhysicalFragment NativePlanningSession::Impl::encode(const p::FragmentRequest &request) {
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

} // namespace lemo
