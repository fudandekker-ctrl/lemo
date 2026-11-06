#include "cspark/common/startup_trace.hpp"
#include "cspark/optimizer/physical.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>
#include "cspark/master/adaptive_compilation.hpp"
#include "cspark/runtime_filter/program.hpp"
#include "cspark/native_planning/filter_proof.hpp"
#include "cspark/optimizer/runtime_filter.hpp"

namespace cspark {
namespace {
template<class F> auto startup_phase(const char *phase,F action) {
    StartupTrace timing("master",phase);return action();
}
bool same_fixed_snapshot(const std::optional<SourceSnapshot> &a, const std::optional<SourceSnapshot> &b) {
    return bool(a)==bool(b) && (!a || (a->table_id==b->table_id &&
        a->catalog_revision==b->catalog_revision && a->metadata_uri==b->metadata_uri &&
        a->snapshot_id==b->snapshot_id));
}
}
TableCatalog resolve_native_sources(const NativeQuery &query,
        const std::function<TableDefinition(const std::string &, const std::optional<SourceSnapshot> &)> &resolve,
        const PlanningCheck &check_cancelled) {
    if (check_cancelled) check_cancelled();
    TableCatalog fixed;
    if (const auto *relations = bound_relations(query)) for (const auto &relation : *relations) {
        if (check_cancelled) check_cancelled();
        const auto existing = fixed.find(relation.table);
        // Reuse only the already fixed descriptor. Each relation occurrence is
        // still bound separately; incompatible signatures retain the old path
        // and are rejected by native source binding before execution.
        if (existing != fixed.end() && existing->second.schema == relation.definition.schema &&
            same_fixed_snapshot(existing->second.snapshot, relation.definition.snapshot)) continue;
        auto table = resolve(relation.table, relation.definition.snapshot);
        if (check_cancelled) check_cancelled();
        fixed.emplace(relation.table, std::move(table));
    }
    if (check_cancelled) check_cancelled();
    return fixed;
}
namespace {
PhysicalBuildOptions build_options(uint32_t buckets, const NativePlanningOptions &options) {
    if (!buckets || buckets > 4096) throw physical::InvalidPhysicalPlan("bucket count must be 1..4096");
    if (options.join_strategy != JoinStrategy::Auto && options.join_strategy != JoinStrategy::Shuffle && options.join_strategy != JoinStrategy::BroadcastRight)
        throw physical::PhysicalCapabilityUnavailable("unknown fixed Join construction strategy");
    PhysicalBuildOptions result;
    result.runtime = options.runtime;
    const auto window_limit = options.optimizer.rules.find(NativeOptimizerRule::WindowGroupLimit);
    const bool window_enabled = window_limit == options.optimizer.rules.end() || window_limit->second;
    if (window_enabled) result.window_group_limit_selector = [](const auto &candidates) {
        return physical::select_window_group_limits(candidates);
    };
    result.buckets = buckets; result.optimizer = options.optimizer;
    result.source_layout = options.source_layout; result.join_strategy = options.join_strategy; result.range_sort = options.range_sort; result.state_aggregates = options.state_aggregates; result.global_windows = options.global_windows; return result;
}
CompiledQuery compile_physical(NativePhysicalBuild build, const NativePlanningOptions &options, bool &source_repartitioned, uint32_t source_parallelism, const NativeQuery &query) {
    physical::PhysicalOptimizerOptions optimizer;
    optimizer.auto_broadcast = options.auto_broadcast;
    optimizer.auto_broadcast_threshold_bytes = options.auto_broadcast_threshold_bytes;
    switch (options.join_strategy) {
    case JoinStrategy::Auto: optimizer.join_policy = physical::JoinSelectionPolicy::Auto; break;
    case JoinStrategy::Shuffle: optimizer.join_policy = physical::JoinSelectionPolicy::Shuffle; break;
    case JoinStrategy::BroadcastRight: optimizer.join_policy = physical::JoinSelectionPolicy::BroadcastRight; break;
    default: throw physical::InvalidPhysicalPlan("unknown Join selection policy");
    }
    auto draft = startup_phase("compile.physical_optimize",[&] { return physical::optimize_physical_plan(std::move(build.plan), optimizer); });
    physical::PhysicalPreparationOptions preparation;
    preparation.hash_reuse = startup_phase("compile.hash_reuse",[&] { return physical::select_hash_partitioning_reuse(draft.plan(), options.reuse_hash_partitioning); });
    auto prepared = startup_phase("compile.physical_prepare",[&] { return physical::prepare_physical_plan(std::move(draft), preparation); });
    if (!options.source_partition_bytes) throw physical::InvalidPhysicalPlan("zero source partition byte target");
    source_repartitioned = false;
    auto partitioned = startup_phase("compile.partitions",[&] { return physical::lower_physical_partitions(prepared, [&](const physical::FixedSource &source) {
        auto parts = options.source_row_group_splitting ? physical::parquet_source_partitions(source, options.source_partition_bytes) :
            physical::fixed_source_partitions(source);
        if (options.source_small_file_packing)
            parts = physical::pack_source_partitions(source, std::move(parts), options.source_partition_bytes,
                options.source_file_open_cost_bytes, source_parallelism);
        bool changed = !source.empty && parts.size() != source.ranges.size();
        if (!source.empty && !changed) for (size_t i = 0; i < parts.size(); ++i)
            changed |= parts[i].slices.size() != 1 || parts[i].slices[0].range != i || bool(parts[i].slices[0].rows);
        source_repartitioned |= changed;
        return parts;
    }); });
    if (source_repartitioned) {
        // Bound prospective dependency references before Stage expansion can materialize a
        // maps x buckets (or paired-source) product. Counting unfused reads is conservative.
        uint64_t references = 0;
        for (const auto &entry : partitioned.graph().rdds) for (auto part : entry.second.partitions)
            for (const auto &input : entry.second.inputs) {
                const auto reads = partitioned.reads(entry.second.output, input.port, part);
                if (reads.size() > 100000 - references)
                    throw PlanCapacityExceeded("source partition dependency reference budget");
                references += reads.size();
            }
    }
    ExchangeReuseOptions reuse_options; reuse_options.enabled = options.exchange_reuse;
    const auto reuse = startup_phase("compile.exchange_analysis",[&] { return analyze_native_exchange_reuse(*build.session, prepared, partitioned, reuse_options); });
    const auto verify = [&](const physical::PreparedPhysicalPlan &actual,
                            const physical::PartitionedPhysicalPlan &partitions, const ExchangeReuseAnalysis &proof) {
        return verify_native_exchange_reuse(*build.session,actual,partitions,proof,reuse_options);
    };
    const auto selected = startup_phase("compile.exchange_select",[&] { return physical::select_physical_exchange_reuse(prepared,partitioned,reuse,verify); });
    std::map<physical::NodeId, physical::FragmentRequest> requests;
    physical::PhysicalStageLoweringOptions lowering;
    lowering.adaptive_coalesce = options.adaptive_coalesce;
    lowering.describe_exchange_reuse = reuse.enabled;
    auto lowered = startup_phase("compile.stage_lowering",[&] { return physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { requests.insert_or_assign(request.node.id,request); return encode_native_region(*build.session, request); },
        lowering, &selected, verify); });

    AdaptiveCompilationCallbacks callbacks;
    callbacks.select_broadcast = [optimizer](physical::JoinType type,const std::array<uint32_t,2> &ports,
        const std::array<std::optional<uint64_t>,2> &bytes,uint64_t threshold)->std::optional<uint32_t> {
        if(optimizer.join_policy!=physical::JoinSelectionPolicy::Auto)return {};
        auto policy=optimizer;policy.auto_broadcast=true;policy.auto_broadcast_threshold_bytes=threshold;
        return physical::select_broadcast_join({type,true,ports,bytes},policy).build_port;
    };
    auto session = std::shared_ptr<NativePlanningSession>(std::move(build.session));
    callbacks.inspect = [session](const std::shared_ptr<const TaskComputationBase> &checked) {
        return prepare_native_adaptive_fragment(session, checked->fragment(), checked);
    };
    callbacks.encode = [session](const physical::FragmentRequest &request) {
        auto encoded = encode_native_region(*session, request);
        encoded.checked=make_task_computation_base(encoded.fragment);
        return encoded;
    };
    const auto filter=options.optimizer.rules.find(NativeOptimizerRule::RuntimeFilter);
    ExecutionPreparationFactory preparation_factory;
    if(filter==options.optimizer.rules.end() || filter->second) {
        physical::RuntimeFilterOptions policy;policy.enabled=true;
        policy.build_has_filter=[&](const auto &node) {
            return native_scan_filter_has_predicate(*session,node,query);
        };
        const auto candidates=physical::select_runtime_filters(prepared.plan(),[&](const auto &node,auto value) {
            return native_scan_filter_path_proven(*session,node,value);
        },policy);
        std::vector<runtime_filter::SourceBinding> sources;
        for(const auto &source:session->source_bindings())sources.push_back({source.source,source.proxy,source.output_to_source_column});
        preparation_factory=runtime_filter::compile_preparation(prepared.plan(),lowered,candidates,sources);
    }
    auto context = startup_phase("compile.adaptive_prepare",[&] { return prepare_adaptive_physical_plan(
        std::make_shared<physical::PreparedPhysicalPlan>(std::move(prepared)),
        lowered, requests, std::move(callbacks)); });
    CompiledQuery result(std::move(lowered.execution));result.validation=std::move(lowered.validation);result.adaptive=std::move(context);
    result.preparation=std::move(preparation_factory);return result;
}
} // namespace
NativePlanningOptions native_entry_options(JoinStrategy strategy,
                                          NativeOptimizerOptions optimizer) {
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    // Source splitting has its own fixed-range provider seam. No old scan or
    // Join policy is injected into the native logical builder.
    return options;
}
CompiledQuery compile_native_query(const NativeQuery &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    auto selected = build_options(buckets, options);
    bool source_repartitioned = false;
    const auto compile = [&](const NativePlanningOptions &current) {
        try {
            auto build = startup_phase("compile.native_build",[&] { return build_native_physical_query(query, tables, selected); });
            return startup_phase("compile.distributed",[&] { return compile_physical(std::move(build), current, source_repartitioned, buckets,query); });
        } catch (const physical::EvaluationBoundaryUnavailable &) {
            selected.scalar_boundary_separation = false;
            auto build = startup_phase("compile.native_build",[&] { return build_native_physical_query(query, tables, selected); });
            return startup_phase("compile.distributed",[&] { return compile_physical(std::move(build), current, source_repartitioned, buckets,query); });
        }
    };
    try { return compile(options); }
    catch (const PlanCapacityExceeded &) {
        // Retry only optional source repartitioning and explicit capacity rejection. Broken
        // contracts, metadata, binding/encoding errors and runtime failures are not fallback.
        if ((!options.source_row_group_splitting && !options.source_small_file_packing) || !source_repartitioned) throw;
        auto whole = options; whole.source_row_group_splitting = false; whole.source_small_file_packing = false;
        return compile(whole);
    }
}
} // namespace cspark
