#include "lemo/plan/projection_transfer.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/types.hpp"
#include "fragment_internal.hpp"
#include "task_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/parser/parser.hpp>
#include <duckdb/planner/operator/logical_sample.hpp>
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/range.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/planner.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo {
namespace d = duckdb;
using namespace native_fragment_detail;
void validate_native_fragment_inputs(d::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentSource> &inputs, bool sampled_range) {
    check_version();
    require(bool(owned.root), "missing owned native fragment plan");
    require(owned.names.size() == owned.types.size() &&
        same_types(std::vector<d::LogicalType>(owned.root->types.begin(), owned.root->types.end()), owned.types),
        "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentSource *> by_port;
    for (const auto &input : inputs) {
        validate_source(input);
        require(by_port.emplace(input.port, &input).second, "duplicate native fragment input");
    }
    connection.context->RunFunctionInTransaction([&] {
        validate_fragment(*owned.root,0,{},true,state_window_graph(*owned.root),sampled_range);
        std::set<uint32_t> used;
        const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                auto &get=op.Cast<d::LogicalGet>();
                if (!integer_series_get(get)) {
                    require(get.function.bind==bind_source && get.bind_data,"native replacement requires source proxy");
                    const auto &source=get.bind_data->Cast<SourceData>().source;
                    const auto found=by_port.find(source.port);
                    require(found!=by_port.end(),"missing native fragment input");
                    check_source(*found->second,source);
                    check_source(source,registered_source(*connection.context,source.port));
                    const auto bindings=get.GetColumnBindings();
                    require(bindings.size()==get.types.size(),"native fragment projected schema mismatch");
                    for (size_t i=0;i<bindings.size();++i) {
                        const auto &column=get.GetColumnIds().at(bindings[i].column_index.GetIndexUnsafe());
                        require(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren(),
                            "unsupported native source column");
                        require(column.GetPrimaryIndex()<source.types.size(),"native fragment input column mismatch");
                        require(get.types[i].EqualsIncludingCollation(source.types[column.GetPrimaryIndex()]),
                            "native fragment projected schema mismatch");
                    }
                    used.insert(source.port);
                }
            }
            for(auto &child:op.children)self(self,*child);
        };
        visit(visit,*owned.root);
        require(used.size()==by_port.size(),"unused native fragment input");
        owned.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context,owned.root);
        require(same_types(std::vector<d::LogicalType>(owned.root->types.begin(),owned.root->types.end()),owned.types),
            "native fragment rebuilt result type mismatch");
    });
}

void rebind_native_fragment_inputs(d::Connection &connection, NativeLogicalPlan &owned,
    const std::vector<NativeFragmentInput> &inputs, bool sampled_range) {
    check_version();
    require(bool(owned.root), "missing owned native fragment plan");
    require(owned.names.size() == owned.types.size() &&
        same_types(std::vector<d::LogicalType>(owned.root->types.begin(), owned.root->types.end()), owned.types),
        "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentInput *> by_port;
    for (const auto &input : inputs) {
        validate_source(input.source);
        require(by_port.emplace(input.source.port, &input).second, "duplicate native fragment input");
    }
    connection.context->RunFunctionInTransaction([&] {
        validate_fragment(*owned.root,0,{},true,state_window_graph(*owned.root),sampled_range);
        rebind_owned_sources(connection, owned.root, by_port, owned.types);
    });
}

// Only called on internally serialized plans in the receiver's transaction.
static d::unique_ptr<d::LogicalOperator> decode_plan_bytes(d::Connection &connection, const std::string &bytes) {
    require(!bytes.empty() && bytes.size() <= max_payload, "invalid native plan size");
    d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes.data())), bytes.size());
    d::bound_parameter_map_t parameters;
    auto root = d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream, *connection.context, parameters);
    require(stream.GetPosition() == bytes.size(), "trailing native fragment payload");
    root->ResolveOperatorTypes();
    return root;
}

NativeProjectionPlan::NativeProjectionPlan(const VerifiedProjection &input)
    : output_(input.output()), environment_(input.environment()), bytes_(input.plan()) {}

NativeLogicalPlan NativeProjectionPlan::restore(d::Connection &connection, const NativeFragmentSource &source,
        const LogicalSchema &expected, const NativeFragmentSource *right) const {
    check_version();
    validate_native_binding_environment(connection, environment_);
    require(output_ == expected, "bound projection output changed");
    NativeLogicalPlan plan;
    plan.binding_environment = environment_;
    for (const auto &field : output_) {
        plan.names.emplace_back(field.name);
        plan.types.push_back(decode_duckdb_type(field.type));
    }
    std::vector<NativeFragmentSource> inputs{source};
    if (right) inputs.push_back(*right);
    connection.context->RunFunctionInTransaction([&] {
        for (const auto &input : inputs)
            check_source(input, registered_source(*connection.context, input.port));
        plan.root = decode_plan_bytes(connection, bytes_);
    });
    validate_native_fragment_inputs(connection, plan, inputs);
    if (right) {
        // Port membership alone cannot distinguish exchanged same-schema scans.
        using Op = d::LogicalOperatorType;
        require(plan.root->type == Op::LOGICAL_PROJECTION && plan.root->children.size() == 1,
            "invalid bound join projection");
        auto *join = plan.root->children.front().get();
        if (join->type == Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            require(join->children.size() == 1, "invalid bound join aggregate");
            join = join->children.front().get();
        }
        while (join->type == Op::LOGICAL_FILTER && join->children.size() == 1)
            join = join->children.front().get();
        require(join->type == Op::LOGICAL_COMPARISON_JOIN && join->children.size() == 2,
            "invalid bound join inputs");
        const auto &children = join->children;
        for (size_t i = 0; i < inputs.size(); ++i) {
            const auto ports = native_fragment_sources(*children[i]);
            require(ports.size() == 1, "invalid join scan");
            check_source(inputs[i], ports.front());
        }
    }
    return plan;
}

static d::unique_ptr<d::LogicalOperator> restore_fragment(d::Connection &connection,
    const NativeFragment &fragment, size_t payload_size, const std::vector<NativeFragmentInput> &inputs,
    std::map<d::TableIndex,uint32_t> *shared_references, const native_task_detail::RestoreInputs &restore,
    const std::function<NativeFragmentLayout &()> &read_layout) {
    check_version();
    if(fragment.offset || fragment.rank)register_native_offset_functions(connection);
    require(!fragment.general_window_candidates || fragment.ordered_window_candidates,
        "general window candidate lost its ordered proof");
    require(!fragment.ordered_window_candidates || (fragment.window && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::PartialWindow &&
        (fragment.general_window_candidates || fragment.partitioning->keys.size()==1)),
        "ordered window candidate missing its dedicated domain");
    require(fragment.format_version == 1 && fragment.engine_version == d::DuckDB::LibraryVersion(),
        "native fragment version mismatch");
    require(!fragment.topn_codec_candidate || (fragment.topn && fragment.topn->role==NativeTopNRole::Local &&
        fragment.state_codec),"invalid codec TopN capability");
    require(payload_size && payload_size <= max_payload, "invalid native fragment payload size");
    require(fragment.names.size() == fragment.types.size(), "native fragment result signature mismatch");
    std::map<uint32_t, const NativeFragmentInput *> by_port;
    for (const auto &input : inputs) {
        validate_source(input.source);
        require(by_port.emplace(input.source.port, &input).second, "duplicate native fragment input");
    }
    NativeLogicalPlan offset_canonical;
    if(fragment.offset) {
        std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);
        offset_canonical=native_offset_plan(connection,*fragment.offset,sources);
    }
    NativeLogicalPlan rank_canonical;
    if(fragment.rank){std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);rank_canonical=native_rank_plan(connection,*fragment.rank,sources);}
    NativeLogicalPlan sampled_canonical;
    if(fragment.range && fragment.range->sampled){
        std::vector<NativeFragmentSource> sources;for(const auto &input:inputs)sources.push_back(input.source);
        sampled_canonical=native_sampled_range_plan(connection,*fragment.range,sources);
    }
    // Binding acquires the connection mutex; finish before the restore transaction owns it.
    d::unique_ptr<d::BoundWindowExpression> full_outer_numbering;
    if(fragment.full_outer_stage==1)full_outer_numbering=native_full_join_row_number(connection);
    const auto merge_guard = fragment.merge_rows && fragment.window
        ? std::optional<MergeGuardBindings>{bind_merge_guard(connection)} : std::nullopt;
    const auto merge_id_proof = fragment.merge_target_id
        ? std::optional<MergeTargetIdBindings>{bind_merge_target_id_proof(connection)} : std::nullopt;
    d::unique_ptr<d::LogicalOperator> root;
    connection.context->RunFunctionInTransaction([&] {
        // Payload is internal compiler output, not an arbitrary remote/untrusted plan.
        auto &layout = read_layout();
        require(same_types(layout.outputs,fragment.types),"native fragment I/O result type mismatch");
        root = decode_plan_bytes(connection, layout.plan);
        validate_fragment(*root,0,{},true,fragment.state_window,fragment.range && fragment.range->sampled,fragment.expand || fragment.merge_rows);
        validate_native_metrics_markers(*root, fragment.metrics);
        require(state_window_graph(*root)==fragment.state_window,"state Window capability mismatch");
        if(fragment.state_window) {
            require(fragment.state_codec && fragment.window && fragment.partitioning &&
                (fragment.partitioning->scope==NativePartitionScope::Single || fragment.partitioning->scope==NativePartitionScope::HashWindow),
                "state Window complete partition scope");
            prove_state_windows(*connection.context,*root);
        }
        const auto actual_sources=native_fragment_sources(*root);
        require(actual_sources.size()==layout.sources.size(),"native I/O source count mismatch");
        for(size_t i=0;i<actual_sources.size();++i)check_source(actual_sources[i],layout.sources[i]);
        std::optional<NativePartitionContract> subquery_map;
        if(fragment.partitioned_subquery) {
            require(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::MapPipeline &&
                !fragment.join_keys && !fragment.topn && !fragment.range && fragment.output_lineage.empty(),"partitioned subquery capability/roles missing");
            subquery_map=partitioned_subquery_contract(*connection.context, *root,fragment.partitioning->probe_port,fragment.partitioning->build_ports);
            require(*subquery_map==*fragment.partitioning,"partitioned subquery proof differs from declared roles");
        }
        if(!(fragment.range && fragment.range->sampled)) {
        require(fragment.composition==composition_graph(*root),"native composition graph capability mismatch");
        require(fragment.window==window_graph(*root),"native window graph capability mismatch");
        require(fragment.window_frames==window_frames_graph(*root),"native window frames graph capability mismatch");
        require(fragment.window_values==window_values_graph(*root),"native window values graph capability mismatch");
        require(fragment.generators==generators_graph(*root),"native generator graph capability mismatch");
        require(bool(fragment.range_input) || bool(subquery_map) || fragment.seeded_generator || fragment.replicate_rows || !fragment.generators || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native generators require complete Single domain");
        require(fragment.subqueries==subqueries_graph(*root),"native subquery graph capability mismatch");
        require(fragment.ordered_existence_join==3 || bool(subquery_map) || !fragment.subqueries || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native subqueries require complete Single domain");
        const auto *collection_input = fragment.collection_partitions ?
            &native_collection_partition_scan(*root,fragment.collection_partitions,fragment.input_pipeline,fragment.input_limits,fragment.input_topk,fragment.input_sort) : nullptr;
        require(fragment.values==values_graph(*root,collection_input),"native VALUES graph capability mismatch");
        require(bool(subquery_map) || !fragment.values || (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty() && !fragment.topn),"native VALUES require complete Single domain");
        require(fragment.window_ranges==window_ranges_graph(*root),"native window ranges graph capability mismatch");
        require(fragment.any_join==any_join_graph(*root),"native arbitrary Join graph capability mismatch");
        require(fragment.set_operations==set_operations_graph(*root),"native set operation graph capability mismatch");
        require(bool(subquery_map) || !fragment.set_operations || (fragment.partitioning && !fragment.topn &&
            ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
             (fragment.partitioning->scope==NativePartitionScope::HashSet && (fragment.composite_set_keys?fragment.partitioning->keys.size()>2 && fragment.partitioning->keys.size()%2==0:fragment.partitioning->keys.size()==2)))),
            "native set operations require complete Single or proven HashSet domain");
        require(bool(subquery_map) || !fragment.any_join || (fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::Single ||
            (fragment.extended_nested_loop && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin)) && fragment.partitioning->keys.empty() && !fragment.topn),"native arbitrary Join requires complete Single domain");
        const auto rank_proof=fragment.rank?std::optional<NativePartitionContract>(rank_partition(*root,*fragment.rank,*rank_canonical.root)):std::nullopt;
        require((rank_proof && fragment.partitioning && *rank_proof==*fragment.partitioning) || bool(subquery_map) || !fragment.window || fragment.merge_target_id || (fragment.partitioning && !fragment.topn &&
            ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
             (fragment.partitioning->scope==NativePartitionScope::PartialWindow && window_candidate_graph(*root,fragment.ordered_window_candidates,fragment.general_window_candidates)) ||
             (fragment.partitioning->scope==NativePartitionScope::HashWindow && (fragment.composite_window_keys?fragment.partitioning->keys.size()>1:fragment.partitioning->keys.size()==1) && !fragment.composition))),"native window domain contract");
        require(bool(subquery_map) || !fragment.composition || (fragment.partitioning && ((fragment.partitioning->scope==NativePartitionScope::Single && fragment.partitioning->keys.empty()) ||
            (fragment.partitioning->scope==NativePartitionScope::HashDistinct && (fragment.composite_distinct_keys?fragment.partitioning->keys.size()>1:fragment.partitioning->keys.size()==1)) ||
            (fragment.partitioning->scope==NativePartitionScope::HashSet && (fragment.composite_set_keys?fragment.partitioning->keys.size()>2 && fragment.partitioning->keys.size()%2==0:fragment.partitioning->keys.size()==2)) ||
            ((fragment.partitioning->scope==NativePartitionScope::UnionLocal || fragment.partitioning->scope==NativePartitionScope::GroupedUnionLocal) && fragment.partitioning->keys.empty())) && !fragment.topn),"native composition requires complete or proven partition-local domain");
        }
        require(fragment.state_codec==native_state_fragment(*root),"native aggregate state format mismatch");
        if (fragment.ordered_join && fragment.state_codec && !fragment.ordered_left_join)
            require(!fragment.ordered_existence_join && !fragment.partition_pairs &&
                ordered_join_wide_payload_graph(*root), "ordered Join requires qualified HUGEINT payload");
        if(fragment.local_pipeline) require(!fragment.topn && !fragment.range && !fragment.join_keys &&
            !fragment.composition && !fragment.window && !fragment.any_join && !fragment.set_operations &&
            !fragment.subqueries && !fragment.values && !fragment.generators, "local pipeline mixed capabilities");
        if(fragment.local_sort_lineage) require(fragment.local_pipeline && !fragment.state_window &&
            !fragment.offset && !fragment.rank && !fragment.aggregate_lineage && !fragment.window_lineage &&
            !fragment.dedup_lineage && !fragment.preserved_join_lineage && !fragment.partition_pairs &&
            !fragment.partitioned_subquery && !fragment.ordered_distinct && !fragment.extended_nested_loop &&
            !fragment.topn_codec_candidate && !fragment.seeded_generator && !fragment.composite_join_keys &&
            !fragment.composite_join_reuse && !fragment.composite_window_keys && !fragment.composite_distinct_keys &&
            !fragment.composite_set_keys && !fragment.composite_aggregate_lineage && !fragment.window_frames &&
            !fragment.window_values && !fragment.window_ranges &&
            !fragment.output_lineage.empty(), "local Sort lineage mixed capabilities or missing proof");
        else if(fragment.local_pipeline) require(fragment.output_lineage.empty(),
            "legacy local pipeline cannot declare output lineage");
        if(fragment.topn)require(*fragment.topn==topn_contract(*root,fragment.topn->role,fragment.topn_codec_candidate),"native Top-N graph contract mismatch");
        auto actual_partition=fragment.topn?topn_partition(*root,fragment.topn->role,fragment.topn_codec_candidate):partition_contract(*root,fragment.join_keys,false,fragment.composite_join_keys,fragment.composite_window_keys,fragment.composite_distinct_keys,fragment.composite_set_keys,fragment.composite_aggregate_lineage);
        require(!fragment.ordered_left_join || fragment.ordered_join,"ordered LEFT requires explicit ordered Join capability");
        require(!fragment.ordered_existence_join || fragment.ordered_join,"ordered existence requires ordered Join capability");
        require(!fragment.ordered_outer_join || fragment.ordered_join,"ordered outer requires SMJ capability");
        if(fragment.ordered_join) actual_partition=ordered_join_contract(*root,fragment.ordered_left_join,fragment.ordered_existence_join,fragment.ordered_outer_join);
        if(fragment.partitioning && actual_partition.scope==NativePartitionScope::PartialAggregate &&
            (fragment.partitioning->scope==NativePartitionScope::HashAggregate || fragment.partitioning->scope==NativePartitionScope::Single)) {
            const auto complete=complete_export_contract(*root);
            require(bool(complete),"complete state export has no proven grouping domain");
            actual_partition=*complete;
        }
        require(!fragment.zero_limit || (fragment.local_pipeline && !fragment.local_sort_lineage),
            "zero-bound capability requires an ordinary local pipeline");
        if(fragment.local_pipeline) actual_partition = local_pipeline_contract(*root, fragment.zero_limit);
        if (fragment.collection_partitions) {
            actual_partition = NativePartitionContract{NativePartitionScope::RowLocal, {}};
        }
        if(fragment.generators || fragment.values || (fragment.subqueries && fragment.ordered_existence_join != 3) || fragment.any_join || (fragment.set_operations && actual_partition.scope!=NativePartitionScope::HashSet) || (fragment.composition && actual_partition.scope!=NativePartitionScope::HashDistinct && actual_partition.scope!=NativePartitionScope::HashSet && actual_partition.scope!=NativePartitionScope::UnionLocal && actual_partition.scope!=NativePartitionScope::GroupedUnionLocal))actual_partition=NativePartitionContract{};
        if (fragment.seeded_generator) {
            require(fragment.generators && !fragment.subqueries && !fragment.values && !fragment.composition && !fragment.window &&
                !fragment.any_join && !fragment.set_operations && !fragment.join_keys && !fragment.topn && !fragment.range &&
                fragment.output_lineage.empty(), "partitioned Generator mixed capabilities");
            actual_partition=seeded_generator_contract(*root,fragment.metrics);
        }
        if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::MapPipeline) {
            if(fragment.rank)actual_partition=rank_partition(*root,*fragment.rank,*rank_canonical.root);
            else if(fragment.offset)actual_partition=offset_partition(*root,*fragment.offset,offset_canonical.root.get());
            else if(subquery_map)actual_partition=*subquery_map;
            else {
                require(fragment.join_keys && !fragment.composition && !fragment.window && !fragment.topn && !fragment.range, "Map pipeline mixed capability");
                actual_partition = map_contract(*root, fragment.partitioning->probe_port, fragment.partitioning->build_ports);
            }
        } else if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::BroadcastJoin){
            require(fragment.join_keys && fragment.partitioning->broadcast.has_value(),"native Broadcast capability/roles missing");
            actual_partition=broadcast_contract(*root,*fragment.partitioning->broadcast,fragment.composite_join_keys);
        } else if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::PartitionedNestedLoopJoin) {
            require(fragment.partitioning->broadcast && !fragment.join_keys && !fragment.topn && !fragment.range &&
                (!fragment.state_codec || fragment.extended_nested_loop) && !fragment.composition && !fragment.window && (!fragment.any_join || fragment.extended_nested_loop) &&
                !fragment.set_operations && !fragment.values && !fragment.subqueries && !fragment.generators,
                "non-equi Join mixed capabilities or missing roles");
            require(!fragment.left_build_nested_loop || !fragment.partition_pairs,"left-build Join cannot use partition pairs");
            actual_partition = nested_loop_contract(*root,*fragment.partitioning->broadcast,fragment.extended_nested_loop,
                fragment.left_build_nested_loop);
        }else require(!fragment.partitioning || !fragment.partitioning->broadcast,"native Broadcast roles on other scope");
        if (fragment.partition_pairs && fragment.ordered_join) {
            // ordered_join_contract proved the actual INNER and both local sorts above.
            require(!fragment.ordered_left_join && !fragment.ordered_existence_join && !fragment.ordered_outer_join &&
                fragment.outer_skew_join==NativeOuterSkewJoin::None && actual_partition.scope==NativePartitionScope::HashJoin &&
                actual_partition.keys.size()==2 && fragment.output_lineage.empty(),
                "ordered Skew Join requires an isolated single-key Inner contract");
        } else if(fragment.partition_pairs) {
            auto *join=root.get();
            while((join->type==d::LogicalOperatorType::LOGICAL_PROJECTION || join->type==d::LogicalOperatorType::LOGICAL_FILTER) && join->children.size()==1)join=join->children.front().get();
            if(actual_partition.scope==NativePartitionScope::PartitionedNestedLoopJoin) {
                const bool cross=join->type==d::LogicalOperatorType::LOGICAL_CROSS_PRODUCT;
                const bool inner=(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN || join->type==d::LogicalOperatorType::LOGICAL_ANY_JOIN) &&
                    join->Cast<d::LogicalJoin>().join_type==d::JoinType::INNER;
                require((cross || inner) && !fragment.join_keys,"Cartesian requires pure Inner/Cross domain");
            } else {
                const auto expected = fragment.outer_skew_join == NativeOuterSkewJoin::Left ? d::JoinType::LEFT :
                    fragment.outer_skew_join == NativeOuterSkewJoin::Right ? d::JoinType::RIGHT : d::JoinType::INNER;
                require(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
                    join->Cast<d::LogicalComparisonJoin>().join_type==expected &&
                    actual_partition.scope==NativePartitionScope::HashJoin && !fragment.join_keys,
                    "partition pair format differs from the ordinary Hash Join type");
            }
        }
        if(fragment.join_keys && !fragment.ordered_join && !fragment.composite_join_keys && actual_partition.scope!=NativePartitionScope::BroadcastJoin && actual_partition.scope!=NativePartitionScope::MapPipeline){
            require(actual_partition.scope==NativePartitionScope::HashJoin && !(partition_contract(*root)==actual_partition),"native broad Join capability mismatch");
        }
        if(fragment.range_input) {
            (void)range_input_scan(*root,*fragment.range_input,fragment.input_pipeline,fragment.input_limits,fragment.input_topk,fragment.input_sort);
            actual_partition=NativePartitionContract{NativePartitionScope::RowLocal,{}};
        }
        if(fragment.full_outer_stage) {
            require(!fragment.expand && !fragment.replicate_rows && !fragment.state_codec && !fragment.state_window &&
                !fragment.composition && !fragment.values && !fragment.generators && !fragment.subqueries &&
                !fragment.any_join && !fragment.set_operations && !fragment.join_keys && !fragment.topn &&
                !fragment.range && !fragment.offset && !fragment.rank && !fragment.local_pipeline &&
                !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
                fragment.output_lineage.empty() && fragment.window==(fragment.full_outer_stage==1),"Full BNLJ phase mixed capabilities");
            actual_partition=full_outer_stage_contract(*root,fragment.full_outer_stage,full_outer_numbering.get());
        }
        if (fragment.replicate_rows) {
            require(fragment.generators && !fragment.expand && !fragment.state_window &&
                !fragment.composition && !fragment.window && !fragment.values && !fragment.subqueries &&
                !fragment.any_join && !fragment.set_operations && !fragment.join_keys && !fragment.topn &&
                !fragment.range && !fragment.offset && !fragment.rank && !fragment.local_pipeline &&
                !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
                fragment.output_lineage.empty(), "ReplicateRows mixed capabilities");
            actual_partition = replicate_rows_contract(*root, fragment.state_codec);
        }
        if (merge_id_proof) {
            require(fragment.window && !fragment.merge_rows && !fragment.expand && !fragment.state_codec &&
                !fragment.state_window && !fragment.composition && !fragment.values && !fragment.generators &&
                !fragment.subqueries && !fragment.any_join && !fragment.set_operations && !fragment.join_keys &&
                !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank && !fragment.local_pipeline &&
                !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
                !fragment.window_values && !fragment.window_ranges && fragment.output_lineage.empty() &&
                fragment.metrics.empty(), "MERGE target ID mixed capabilities");
            actual_partition = merge_target_id_contract(*root, *merge_id_proof);
        }
        if (fragment.merge_rows) {
            require(!fragment.expand && !fragment.state_codec && !fragment.state_window && !fragment.composition &&
                !fragment.values && !fragment.generators && !fragment.subqueries && !fragment.any_join &&
                !fragment.set_operations && !fragment.join_keys && !fragment.topn && !fragment.range &&
                !fragment.offset && !fragment.rank && !fragment.local_pipeline && !fragment.seeded_generator &&
                !fragment.range_input && !fragment.collection_partitions && !fragment.window_ranges &&
                fragment.output_lineage.empty() && fragment.metrics.empty(), "MERGE mixed capabilities");
            actual_partition = merge_actions_contract(*connection.context, *root, merge_guard ? &*merge_guard : nullptr);
        }
        if (fragment.expand) {
            require(!fragment.state_codec && !fragment.state_window && !fragment.composition && !fragment.window &&
                !fragment.values && !fragment.generators && !fragment.subqueries && !fragment.any_join &&
                !fragment.set_operations && !fragment.join_keys && !fragment.topn && !fragment.range &&
                !fragment.offset && !fragment.rank && !fragment.local_pipeline && !fragment.seeded_generator &&
                !fragment.range_input && !fragment.collection_partitions && fragment.output_lineage.empty(),
                "Expand mixed capabilities");
            actual_partition = expand_contract(*connection.context, *root);
        }
        require(bool(fragment.range) || !range_functions(*root),"native range graph missing capability");
        if(fragment.range){require(!fragment.join_keys && !fragment.topn && !fragment.window && !fragment.composition && !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.any_join && !fragment.set_operations,"native range mixed feature flags");actual_partition=range_partition(*root,*fragment.range,sampled_canonical.root.get());}
        require(bool(fragment.offset) || bool(fragment.rank) || fragment.merge_target_id || !offset_partition_functions(*root),"Offset task context requires explicit capability");
        if(fragment.rank) actual_partition=rank_partition(*root,*fragment.rank,*rank_canonical.root);
        else if(fragment.offset) actual_partition=offset_partition(*root,*fragment.offset,offset_canonical.root.get());
        // Existing complete-Gather grouped fragments declared Single before keyed aggregation existed.
        // Single remains the stronger complete-domain requirement; other mismatches still fail.
        if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialWindow) {
            require(window_candidate_graph(*root,fragment.ordered_window_candidates,fragment.general_window_candidates),"local window candidate proof mismatch");
            actual_partition=fragment.ordered_window_candidates ? ordered_window_candidate_contract(*root,fragment.general_window_candidates) :
                NativePartitionContract{NativePartitionScope::PartialWindow,{}};
        }
        if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialGroups) {
            require(partial_groups_graph(*root),"invalid local grouping graph");
            actual_partition=NativePartitionContract{NativePartitionScope::PartialGroups,fragment.composite_aggregate_lineage?ordinary_aggregate_partition(*root).keys:std::vector<NativeHashKey>{}};
        }
        if(fragment.ordered_distinct) {
            require(fragment.composition && fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashDistinct &&
                !fragment.generators && !fragment.subqueries && !fragment.values && !fragment.any_join && !fragment.set_operations &&
                !fragment.window && !fragment.topn && !fragment.range && !fragment.join_keys,"DISTINCT ON mixed capabilities");
            actual_partition=partition_contract(*root,false,true,false,false,fragment.composite_distinct_keys);
        }
        const bool conservative_group=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single &&
            fragment.partitioning->keys.empty() && (actual_partition.scope==NativePartitionScope::HashAggregate || actual_partition.scope==NativePartitionScope::HashDistinct || actual_partition.scope==NativePartitionScope::HashWindow || actual_partition.scope==NativePartitionScope::HashSet);
        if (!(!fragment.partitioning || *fragment.partitioning == actual_partition || conservative_group ||
            (fragment.partitioning->scope == NativePartitionScope::HashAggregate && actual_partition.scope == NativePartitionScope::HashAggregate &&
             fragment.partitioning->keys.size() == 1 && std::find(actual_partition.keys.begin(), actual_partition.keys.end(), fragment.partitioning->keys.front()) != actual_partition.keys.end()))) {
            std::string detail="native fragment partition contract mismatch (expected="+
                std::to_string(fragment.partitioning?static_cast<unsigned>(fragment.partitioning->scope):0)+
                ", actual="+std::to_string(static_cast<unsigned>(actual_partition.scope))+", root="+root->GetName()+")";
            throw std::invalid_argument(detail);
        }
        require(same_types(std::vector<d::LogicalType>(root->types.begin(), root->types.end()), fragment.types),
            "native fragment result type mismatch");
        if(fragment.general_window_candidates) {
            require(fragment.output_lineage==ordered_window_candidate_lineage(*root),
                "general candidate output lineage differs from actual computation");
        } else if(fragment.local_sort_lineage) {
            require(fragment.output_lineage == local_sort_lineage(*root),
                "native local Sort lineage differs from actual bound slots");
        } else if(fragment.ordered_join && !fragment.output_lineage.empty()) {
            require(!fragment.ordered_existence_join && fragment.ordered_outer_join != 2 &&
                fragment.output_lineage == ordered_join_lineage(*root, actual_partition,
                    fragment.ordered_left_join, fragment.ordered_outer_join == 1),
                "ordered Join output lineage differs from actual preserved routing keys");
        } else if(!fragment.output_lineage.empty()) {
            std::optional<uint32_t> retained_port;
            if (fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::BroadcastJoin)
                retained_port=fragment.partitioning->broadcast->probe_port;
            require(fragment.output_lineage==retained_lineage(*root,retained_port,fragment.preserved_join_lineage,fragment.aggregate_lineage,fragment.window_lineage,fragment.composite_aggregate_lineage,fragment.dedup_lineage),
                "native output lineage differs from actual computation");
        }
        rebind_owned_sources(connection, root, by_port, fragment.types, shared_references, &restore);
    });
    return root;
}

d::unique_ptr<d::LogicalOperator> restore_native_fragment(d::Connection &connection,
    const NativeFragment &fragment, const std::vector<NativeFragmentInput> &inputs,
    std::map<d::TableIndex,uint32_t> *shared_references) {
    NativeFragmentLayout layout;
    return restore_fragment(connection, fragment, fragment.payload.size(), inputs, shared_references, {},
        [&]() -> NativeFragmentLayout & {
            layout = native_fragment_layout(connection, fragment.payload);
            return layout;
        });
}

d::unique_ptr<d::LogicalOperator> native_task_detail::TaskFragmentReader::restore(
    const std::vector<NativeFragmentInput> &inputs, std::map<d::TableIndex,uint32_t> *shared_references,
    const RestoreInputs &restore) {
    return restore_fragment(connection_, signature(), task_.payload.size(), inputs, shared_references, restore,
        [&]() -> NativeFragmentLayout & { return read_layout(); });
}

namespace native_fragment_detail {
NativeLogicalPlan native_range_keys(duckdb::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const std::vector<NativeTopNKey> &keys,bool retain_data) {
    require(input && input->root && !keys.empty(),"invalid native Range key input");
    const auto quote=[](const std::string &name) {
        std::string result="\"";for(char c:name){result+=c;if(c=='\"')result+='\"';}return result+'\"';
    };
    NativeFragmentSource source;source.port=unused_native_fragment_port(connection);source.identity="__spark_range_key_input";
    source.types.assign(input->types.begin(),input->types.end());
    for(const auto &name:input->names)source.names.push_back(name.GetIdentifierName());
    require(source.names.size()==source.types.size(),"Range key input width differs");
    std::string key="create_sort_key(";
    for(size_t i=0;i<keys.size();++i) {
        const auto &order=keys[i];require(order.column_index<source.types.size() &&
            native_range_type(source.types[order.column_index]),"Range key comparison is unsupported");
        if(i)key+=',';
        key+=quote(source.names[order.column_index])+",'"+(order.descending?std::string("DESC"):std::string("ASC"))+
            " NULLS "+(order.nulls_first?"FIRST":"LAST")+"'";
    }
    key+=",''::VARCHAR,'ASC NULLS LAST')";
    const std::string sql="SELECT "+std::string(retain_data?"*,":"")+key+" AS __spark_key FROM "+native_source_function(source.port)+"()";
    NativeLogicalPlan result;
    register_native_fragment_source(connection,source);
    connection.context->RunFunctionInTransaction([&] {
        d::Parser parser(*connection.context);parser.ParseQuery(sql);
        require(parser.statements.size()==1,"Range key projection requires one native statement");
        auto binder=d::Binder::CreateBinder(*connection.context);
        auto bound=binder->Bind(*parser.statements.front());
        result.root=std::move(bound.plan);result.types=std::move(bound.types);result.names=std::move(bound.names);
        // Binder returns output metadata, but its operator type caches are
        // unresolved. Source replacement compares the actual LogicalGet types.
        result.root->ResolveOperatorTypes();
        NativeFragmentInput binding;binding.source=source;binding.logical=std::move(input);
        std::map<uint32_t,const NativeFragmentInput *> by_port{{source.port,&binding}};
        rebind_owned_sources(connection,result.root,by_port,std::vector<d::LogicalType>(result.types.begin(),result.types.end()));
    });
    return result;
}
}

NativeLogicalPlan native_range_sample_plan(d::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const NativeRangeSampleSpec &sample,uint32_t partition) {
    require(partition<sample.partitions,"foreign Range sampling Partition");
    auto result=native_range_keys(connection,std::move(input),sample.keys,false);
    // Sketch keys stream to DuckDB's bounded ReservoirSample adapter. A
    // COUNT window would materialize the entire input and violate its bound.
    if(sample.resample) {
        auto options=d::make_uniq<d::SampleOptions>();options->method=d::SampleMethod::BERNOULLI_SAMPLE;
        options->is_percentage=true;options->sample_size=d::Value::DOUBLE(sample.fraction*100.0);
        options->sample_rate=sample.fraction;options->repeatable=true;options->SetSeed(native_range_sample_seed(sample,partition));
        result.root=d::make_uniq<d::LogicalSample>(std::move(options),std::move(result.root));
        result.root->ResolveOperatorTypes();result.types=result.root->types;
    }
    return result;
}

NativeLogicalPlan native_range_map_plan(d::Connection &connection,std::shared_ptr<NativeLogicalPlan> input,
        const NativeRangeMapSpec &map) {
    return native_range_keys(connection,std::move(input),map.keys,true);
}


} // namespace lemo
