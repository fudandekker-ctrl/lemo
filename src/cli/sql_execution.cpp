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
        log_planning_decision("planning","source_statistics",[&](LogRecord &record) {
            record.field("source",relation.table).field("source_id",uint64_t(relation.id))
                .field("file_occurrences",uint64_t(table.files.size()+table.object_uris.size()));
            if(!table.statistics) {record.field("reason","missing-table-statistics");return;}
            const auto &stats=*table.statistics;
            if(stats.rows_known)record.field("rows",stats.rows);
            if(stats.data_bytes_known)record.field("stored_bytes",stats.data_bytes);
            record.field("column_evidence",statistics_unavailable_name(stats.column_evidence.unavailable))
                .field("column_entries",uint64_t(stats.columns.size()));
        });
        fixed.emplace(relation.table, std::move(table));
    }
    if (check_cancelled) check_cancelled();
    return fixed;
}
namespace {
PhysicalBuildOptions build_options(uint32_t buckets, const NativePlanningOptions &options,
                                   const physical::PhysicalOptimizerOptions &optimizer) {
    if (!buckets || buckets > 4096) throw physical::InvalidPhysicalPlan("bucket count must be 1..4096");
    PhysicalBuildOptions result;
    result.runtime = options.runtime;
    result.equi_join_selector = [optimizer](const auto &node, const auto &join, const auto &estimates) {
        return physical::select_equi_join(node, join, estimates, optimizer);
    };
    result.non_equi_join_selector = [optimizer](const auto &node, auto type, const auto &estimates) {
        return physical::select_non_equi_join(node, type, estimates, optimizer);
    };
    const auto window_limit = options.optimizer.rules.find(NativeOptimizerRule::WindowGroupLimit);
    const bool window_enabled = window_limit == options.optimizer.rules.end() || window_limit->second;
    if (window_enabled) result.window_group_limit_selector = [](const auto &candidates) {
        auto selected=physical::select_window_group_limits(candidates);
        log_planning_decision("optimizer","window_group_limit_selection",[&](LogRecord &record) {
            record.field("candidates",uint64_t(candidates.size())).field("selected",uint64_t(selected.size()));
        });
        return selected;
    };
    result.buckets = buckets; result.optimizer = options.optimizer;
    result.source_layout = options.source_layout; result.join_strategy = options.join_strategy; result.range_sort = options.range_sort; result.state_aggregates = options.state_aggregates; result.global_windows = options.global_windows; return result;
}
physical::PhysicalOptimizerOptions physical_optimizer_options(const NativePlanningOptions &options) {
    physical::PhysicalOptimizerOptions optimizer;
    optimizer.auto_broadcast = options.auto_broadcast;
    optimizer.auto_broadcast_threshold_bytes = options.auto_broadcast_threshold_bytes;
    optimizer.non_equi_broadcast_max_rows = options.non_equi_broadcast_max_rows;
    switch (options.join_strategy) {
    case JoinStrategy::Auto: optimizer.join_policy = physical::JoinSelectionPolicy::Auto; break;
    case JoinStrategy::Shuffle: optimizer.join_policy = physical::JoinSelectionPolicy::Shuffle; break;
    case JoinStrategy::BroadcastRight: optimizer.join_policy = physical::JoinSelectionPolicy::BroadcastRight; break;
    default: throw physical::PhysicalCapabilityUnavailable("unknown fixed Join construction strategy");
    }
    return optimizer;
}
physical::PhysicalPreparationOptions select_physical_preparation(const physical::PhysicalPlan &plan,
                                                                bool reuse_hash_partitioning) {
    physical::PhysicalPreparationOptions preparation;
    preparation.hash_reuse = startup_phase("compile.hash_reuse", [&] {
        return physical::select_hash_partitioning_reuse(plan, reuse_hash_partitioning);
    });
    log_planning_decision("optimizer","hash_partitioning_reuse",[&](LogRecord &record) {
        record.field("enabled",uint64_t(reuse_hash_partitioning))
            .field("eligible_consumers",uint64_t(preparation.hash_reuse->consumers.size()))
            .field("eligible_outputs",uint64_t(preparation.hash_reuse->retained_outputs.size()));
    });
    return preparation;
}
physical::PartitionedPhysicalPlan partition_physical_plan(const physical::PreparedPhysicalPlan &prepared,
                                                          const NativePlanningSession &native_session,
                                                          const NativePlanningOptions &options,
                                                          uint32_t source_parallelism, bool &source_repartitioned) {
    if (!options.source_partition_bytes) throw physical::InvalidPhysicalPlan("zero source partition byte target");
    source_repartitioned = false;
    auto partitioned = startup_phase("compile.partitions",[&] { return physical::lower_physical_partitions(prepared, [&](const physical::FixedSource &source) {
        if (options.single_source_partition) {
            auto whole = physical::fixed_source_partitions(source);
            auto &slices = whole.front().slices;
            for (size_t i = 1; i < whole.size(); ++i) slices.push_back(whole[i].slices.front());
            whole.resize(1);
            source_repartitioned |= !source.empty && source.ranges.size() > 1;
            return whole;
        }
        auto parts = options.source_row_group_splitting ? physical::parquet_source_partitions(source, options.source_partition_bytes) :
            physical::fixed_source_partitions(source);
        if (options.source_small_file_packing)
            parts = physical::pack_source_partitions(source, std::move(parts), options.source_partition_bytes,
                options.source_file_open_cost_bytes, source_parallelism);
        bool changed = !source.empty && parts.size() != source.ranges.size();
        if (!source.empty && !changed) for (size_t i = 0; i < parts.size(); ++i)
            changed |= parts[i].slices.size() != 1 || parts[i].slices[0].range != i || bool(parts[i].slices[0].rows);
        source_repartitioned |= changed;
        log_planning_decision("planning","source_partition_selection",[&](LogRecord &record) {
            record.field("source_id",source.id.value).field("file_occurrences",uint64_t(source.ranges.size()))
                .field("partitions",uint64_t(parts.size())).field("changed",uint64_t(changed))
                .field("target_bytes",options.source_partition_bytes)
                .field("row_group_splitting",uint64_t(options.source_row_group_splitting))
                .field("small_file_packing",uint64_t(options.source_small_file_packing));
        });
        return parts;
    }); });
    native_session.validate_partitioned_execution(prepared, partitioned);
    if (source_repartitioned) {
        // Bound prospective dependency references before Stage expansion can materialize a
        // maps x buckets (or paired-source) product. Counting unfused reads is conservative.
        uint64_t references = 0;
        for (const auto &entry : partitioned.graph().rdds) for (auto part : entry.second.partitions)
            for (const auto &input : entry.second.inputs) {
                const auto reads = partitioned.reads(entry.second.output, input.port, part);
                if (reads.size() > 100000 - references)
                    throw PlanCapacityExceeded("source partition dependency reference budget: limit=100000 rdd=" +
                        std::to_string(entry.first.value) + " partition=" + std::to_string(part) +
                        " input_port=" + std::to_string(input.port) + " prior_references=" +
                        std::to_string(references) + " added_references=" + std::to_string(reads.size()));
                references += reads.size();
            }
    }
    return partitioned;
}
CompiledQuery compile_execution_plan(physical::PreparedPhysicalPlan prepared,
                                     const physical::PartitionedPhysicalPlan &partitioned,
                                     std::unique_ptr<NativePlanningSession> native_session,
                                     const NativePlanningOptions &options,
                                     const physical::PhysicalOptimizerOptions &optimizer, const NativeQuery &query) {
    ExchangeReuseOptions reuse_options; reuse_options.enabled = options.exchange_reuse;
    const auto reuse = startup_phase("compile.exchange_analysis",[&] { return analyze_native_exchange_reuse(*native_session, prepared, partitioned, reuse_options); });
    const auto verify = [&](const physical::PreparedPhysicalPlan &actual,
                            const physical::PartitionedPhysicalPlan &partitions, const ExchangeReuseAnalysis &proof) {
        return verify_native_exchange_reuse(*native_session,actual,partitions,proof,reuse_options);
    };
    const auto selected = startup_phase("compile.exchange_select",[&] { return physical::select_physical_exchange_reuse(prepared,partitioned,reuse,verify); });
    log_planning_decision("optimizer","exchange_reuse",[&](LogRecord &record) {
        record.field("enabled",uint64_t(reuse.enabled)).field("candidates",uint64_t(reuse.candidates.size()))
            .field("selected",uint64_t(selected.references().size())).field("skipped",uint64_t(reuse.skipped.size()));
    });
    if(cspark_query_trace_enabled()) {
        for(const auto &entry:selected.references())
            log_planning_decision("optimizer","exchange_reuse_selected",[&](LogRecord &record) {
                const auto &[output,representative]=entry;
                record.field("node_id",output.node.value).field("output_port",uint64_t(output.port))
                    .field("representative_node",representative.node.value)
                    .field("representative_port",uint64_t(representative.port));
            });
        for(const auto &entry:reuse.skipped)
            log_planning_decision("optimizer","exchange_reuse_skipped",[&](LogRecord &record) {
                const auto &[output,reason]=entry;
                record.field("node_id",output.node.value).field("output_port",uint64_t(output.port)).field("reason",reason);
            });
    }
    std::map<physical::NodeId, physical::FragmentRequest> requests;
    physical::PhysicalStageLoweringOptions lowering;
    lowering.adaptive_coalesce = options.adaptive_coalesce;
    lowering.describe_exchange_reuse = reuse.enabled;
    auto lowered = startup_phase("compile.stage_lowering",[&] { return physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { requests.insert_or_assign(request.node.id,request); return encode_native_region(*native_session, request); },
        lowering, &selected, verify); });

    AdaptiveCompilationCallbacks callbacks;
    callbacks.select_equi_join = [optimizer](const physical::NodeDescription &node, const physical::JoinSpec &join,
        const physical::JoinInputEstimates &statistics, uint64_t threshold) -> std::optional<uint32_t> {
        if (optimizer.join_policy != physical::JoinSelectionPolicy::Auto) return {};
        auto policy = optimizer;
        policy.auto_broadcast = true;
        policy.auto_broadcast_threshold_bytes = threshold;
        return physical::select_equi_join(node, join, statistics, policy).build_port;
    };
    auto session = std::shared_ptr<NativePlanningSession>(std::move(native_session));
    callbacks.inspect = [session](const std::shared_ptr<const TaskComputationBase> &checked) {
        return prepare_native_adaptive_fragment(session, checked);
    };
    callbacks.encode = [session](const physical::FragmentRequest &request) {
        return encode_native_region(*session, request);
    };
    const auto filter=options.optimizer.rules.find(NativeOptimizerRule::RuntimeFilter);
    ExecutionPreparationFactory preparation_factory;
    const bool filter_enabled=filter==options.optimizer.rules.end() || filter->second;
    if(filter_enabled || !options.partition_files.empty()) {
        physical::RuntimeFilterOptions policy;policy.enabled=true;
        policy.build_has_filter=[&](const auto &node) {
            return native_scan_filter_has_predicate(*session,node,query);
        };
        if (!options.partition_files.empty()) policy.partition_target = [&](const auto &fixed, uint32_t ordinal) {
            if (!fixed.snapshot) return false;
            const auto selector = options.partition_files.find({fixed.snapshot->table_id,fixed.snapshot->metadata_uri});
            if (selector == options.partition_files.end()) return false;
            const auto &bindings = session->source_bindings();
            const auto source = std::find_if(bindings.begin(),bindings.end(),[&](const auto &value) {
                return value.source == fixed.id;
            });
            return source != bindings.end() && ordinal < source->output_to_source_column.size() &&
                source->proxy.schema.at(source->output_to_source_column[ordinal]).id == selector->second.field_id;
        };
        const auto candidates=physical::select_runtime_filters(prepared.plan(),[&](const auto &node,auto value) {
            return native_scan_filter_path_proven(*session,node,value);
        },policy);
        std::vector<runtime_filter::SourceBinding> sources;
        for(const auto &source:session->source_bindings())sources.push_back({source.source,source.proxy,source.output_to_source_column});
        preparation_factory=runtime_filter::compile_preparation(prepared.plan(),lowered,candidates,sources,options.partition_files,filter_enabled);
    }
    log_planning_decision("optimizer","runtime_filter_policy",[&](LogRecord &record) {
        record.field("enabled",uint64_t(filter_enabled)).field("partitioned_sources",options.partition_files.size());
    });
    auto context = startup_phase("compile.adaptive_prepare",[&] { return prepare_adaptive_physical_plan(
        lowered, requests, std::move(callbacks)); });
    CompiledQuery result(std::move(lowered.execution));result.validation=std::move(lowered.validation);result.adaptive=std::move(context);
    result.preparation=std::move(preparation_factory);return result;
}
} // namespace
NativePlanningOptions native_entry_options(JoinStrategy strategy,
                                          NativeOptimizerOptions optimizer) {
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    return options;
}
CompiledQuery compile_native_query(const NativeQuery &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    const auto optimizer = physical_optimizer_options(options);
    auto selected = build_options(buckets, options, optimizer);
    bool source_repartitioned = false;
    const auto compile_once = [&](const NativePlanningOptions &current) {
        auto build = startup_phase("compile.native_build", [&] {
            return build_native_physical_query(query, tables, selected);
        });
        return startup_phase("compile.distributed", [&] {
            auto draft = startup_phase("compile.physical_optimize", [&] {
                return physical::optimize_non_equi_joins(std::move(build.plan), optimizer);
            });
            const auto preparation = select_physical_preparation(draft.plan(), current.reuse_hash_partitioning);
            auto prepared = startup_phase("compile.physical_prepare", [&] {
                return physical::prepare_physical_plan(std::move(draft), preparation);
            });
            build.session->validate_distributed_execution(prepared);
            const auto partitioned = partition_physical_plan(prepared, *build.session, current,
                buckets, source_repartitioned);
            return compile_execution_plan(std::move(prepared), partitioned, std::move(build.session),
                current, optimizer, query);
        });
    };
    const auto compile = [&](const NativePlanningOptions &current) {
        try {
            return compile_once(current);
        } catch (const physical::EvaluationBoundaryUnavailable &) {
            selected.scalar_boundary_separation = false;
            return compile_once(current);
        }
    };
    try { return compile(options); }
    catch (const PlanCapacityExceeded &error) {
        // Retry only optional source repartitioning and explicit capacity rejection. Broken
        // contracts, metadata, binding/encoding errors and runtime failures are not fallback.
        if ((!options.source_row_group_splitting && !options.source_small_file_packing) || !source_repartitioned) throw;
        log_planning_decision("planning","planning_fallback",[&](LogRecord &record) {
            record.field("choice","whole_file_partitions").field("message",error.what());
        });
        auto whole = options; whole.source_row_group_splitting = false; whole.source_small_file_packing = false;
        return compile(whole);
    }
}
} // namespace cspark
