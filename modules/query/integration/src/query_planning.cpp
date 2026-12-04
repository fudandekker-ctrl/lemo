#include "lemo/cli/query_planning.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/common/startup_trace.hpp"
#include "lemo/optimizer/physical.hpp"
#include "lemo/compilation/adaptive_compilation.hpp"
#include "lemo/runtime_filter/program.hpp"
#include "lemo/native_planning/filter_proof.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/configuration/spark_env_utils.hpp"
#include "lemo/optimizer/runtime_filter.hpp"
#include <stdexcept>

namespace lemo {
namespace p = physical;
namespace {
class NativePlanningSQLConfRuntime final : public sql::internal::SQLConfRuntime {
public:
    NativePlanningSQLConfRuntime(internal::config::SystemProvider properties, bool (*scheduler_thread)() noexcept)
        : properties_(std::move(properties)), scheduler_thread_(scheduler_thread) {}
    bool is_scheduler_event_loop_thread() const override {
        return scheduler_thread_();
    }
    bool is_testing() const override { return util::SparkEnvUtils::is_testing(properties_); }
private:
    const internal::config::SystemProvider properties_;
    bool (*const scheduler_thread_)() noexcept;
};
}
void install_native_planning_sql_conf_runtime(
    internal::config::SystemProvider properties, bool (&scheduler_thread)() noexcept) {
    // SystemProvider's default constructor intentionally has no native source.
    // Validate the required source even when SPARK_TESTING would short-circuit
    // the source helper; failures do not publish a fabricated runtime.
    (void)properties.get("spark.testing");
    sql::internal::SQLConf::set_runtime(std::make_shared<NativePlanningSQLConfRuntime>(std::move(properties), scheduler_thread));
}

namespace {
template<class F> auto startup_phase(const char *phase,F action) {
    StartupTrace timing("master",phase);return action();
}
NativeJoinConstruction native_join_construction(const PhysicalBuildOptions &options) {
    NativeJoinConstruction joins;
    joins.prepare_full_join_keys = options.join_strategy != JoinStrategy::BroadcastRight;
    joins.equi = [selector = options.equi_join_selector, strategy = options.join_strategy](
        const auto &node, const auto &join, const auto &estimates) -> NativeJoinDecision {
        if (selector) return {selector(node, join, estimates),true};
        // Preserve the low-level API's conservative default, including Auto.
        p::PhysicalOptimizerOptions policy;
        policy.join_policy = strategy == JoinStrategy::BroadcastRight ?
            p::JoinSelectionPolicy::BroadcastRight : p::JoinSelectionPolicy::Shuffle;
        return {p::select_equi_join(node, join, estimates, policy),false};
    };
    joins.non_equi = [selector = options.non_equi_join_selector](
        const auto &node, auto type, const auto &estimates) -> NativeJoinDecision {
        if (selector && (type == p::JoinType::Inner || type == p::JoinType::Cross))
            return {selector(node, type, estimates),true};
        // Existing outer/semi/anti construction requires the complete other
        // side. The low-level Inner/Cross default also retains the right build.
        p::BroadcastSelection selection;
        selection.build_port = node.inputs.at(type == p::JoinType::Right ? 0 : 1).port;
        return {std::move(selection),false};
    };
    return joins;
}

std::optional<p::JoinOrderCost> join_order_cost(const NativePhysicalBuild &build,
                                              const PhysicalBuildOptions &options) {
    const auto statistics = build.session->join_order_statistics();
    if (!statistics) return {};
    return p::estimate_join_order_cost(*statistics, options.buckets, options.join_strategy);
}

NativePhysicalBuild select_native_join_order_candidate(NativePhysicalBuild build,
    const NativeQuery &query, const TableCatalog &fixed, const PhysicalBuildOptions &options) {
    if (!build.session || !(build.session->identity() == build.plan.plan().identity()) ||
        !(build.session->id() == build.plan.plan().session()))
        throw p::InvalidPhysicalPlan("native physical session: native session and owned physical plan identities differ");
    const auto join_order = options.optimizer.rules.find(NativeOptimizerRule::JoinOrder);
    if (options.buckets > 1 && (join_order == options.optimizer.rules.end() || join_order->second)) {
        const auto baseline = join_order_cost(build, options);
        if (baseline && baseline->unkeyed && baseline->keyed) {
            // The second candidate uses the original SQL association with all
            // other DuckDB passes enabled. Its isolated runtime avoids changing
            // the optimizer options of concurrent queries.
            auto alternative_options = options;
            alternative_options.runtime.reset();
            alternative_options.optimizer.rules[NativeOptimizerRule::JoinOrder] = false;
            std::optional<NativePhysicalBuild> best;
            auto best_cost = *baseline;
            bool equality_selected = false;
            const auto consider = [&](const NativeQuery &candidate, const char *phase, bool equality) {
                try {
                    StartupTrace timing("master", phase);
                    auto alternative = build_native_physical_query(candidate, fixed, alternative_options);
                    const auto alternate = join_order_cost(alternative, options);
                    if (alternate && p::join_order_candidate_improves(best_cost, *alternate)) {
                        best_cost = *alternate;
                        equality_selected = equality;
                        best.emplace(std::move(alternative));
                    }
                } catch (const p::PhysicalCapabilityUnavailable &) {
                    // The existing executable plan remains the fallback.
                }
            };
            const auto equality_query = p::equality_join_order_candidate(query);
            consider(query, "native.join_order_alternative", false);
            if (equality_query) consider(*equality_query, "native.join_order_equality_alternative", true);
            if (best) {
                StartupTrace selected("master", "native.join_order_alternative_selected");
                if (equality_selected) {
                    StartupTrace selected_equality("master", "native.join_order_equality_selected");
                }
                return std::move(*best);
            }
        }
    }
    return build;
}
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
    if(lemo_query_trace_enabled()) {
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

NativeLogicalBuild build_native_logical_query(const NativeQuery &query, const TableCatalog &fixed,
                                             const PhysicalBuildOptions &options) {
    return bind_native_logical_query(query, fixed, options, native_join_construction(options));
}

NativePhysicalBuild build_native_physical_query(const NativeQuery &query, const TableCatalog &fixed,
                                               const PhysicalBuildOptions &options) {
    auto logical = [&] {
        StartupTrace timing("master", "compile.logical_plan");
        return build_native_logical_query(query, fixed, options);
    }();
    const auto effective = logical.options();
    auto physical = [&] {
        StartupTrace timing("master", "compile.physical_plan");
        return build_native_physical_plan(std::move(logical));
    }();
    return select_native_join_order_candidate(std::move(physical), query, fixed, effective);
}

CompiledQuery compile_native_query(const NativeQuery &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    const auto optimizer = physical_optimizer_options(options);
    auto selected = build_options(buckets, options, optimizer);
    // Capture once for the complete query, including optional candidate search
    // and evaluation/capacity retries that may allocate an isolated Runtime.
    if(!selected.runtime)selected.runtime=std::make_shared<NativePlanningRuntime>(selected.optimizer);
    {
        duckdb::Connection connection(selected.runtime->database());
        selected.binding_environment=capture_native_binding_environment(connection);
    }
    bool source_repartitioned = false;
    const auto compile_once = [&](const NativePlanningOptions &current) {
        auto build = startup_phase("compile.native_build", [&] {
            return build_native_physical_query(query, tables, selected);
        });
        return startup_phase("compile.distributed", [&] {
            physical::log_physical_join_choices(build.plan.plan(), optimizer);
            auto draft = std::move(build.plan);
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
} // namespace lemo
