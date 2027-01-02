#include "lemo/common/query_partitions.h"
#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include "lemo/catalyst/rules/rule_executor_trace.hpp"
#include "lemo/catalyst/optimizer/join_reorder_trace.hpp"
#include "native_read_adaptive_preparations.hpp"
#include "range_compilation_reuse.hpp"
#include "lemo/execution/adaptive/adaptive_planning_trace.hpp"
#include "lemo/execution/planning_heap_trace.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "native_preparation_result_read.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "merge_count_branches.hpp"
#include "merge_cte_aggregates.hpp"
#include "native_disk_cache_runtime.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "native_result_recipe.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/catalyst/optimizer/optimizer_assembly_trace.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/reuse/reuse_exchange_and_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/configuration/config_helpers.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/rdd/partition_pruning_rdd.hpp"
#include "lemo/spark_task/native_rdd_compute.hpp"
#include "lemo/native_planning/state.hpp"
#include <limits>
#include <numeric>
#include <algorithm>
#include <duckdb/common/types/data_chunk.hpp>
#include <set>
#include <iostream>
#include <sstream>
#include <tuple>
#if defined(__unix__) || defined(__APPLE__)
#include <execinfo.h>
#include <dlfcn.h>
#endif
namespace lemo {
namespace execution {
// This entry returns protocol computations and owner-proxied AQE attachments.
// Other arbitrary NativeReadCompilationResult producers do not gain an escape guarantee.
template<> struct PlanningOwnerResultTraits<NativeReadCompilationResult> : std::true_type {};
}

// The Master accepts this source-owned proof, not an arbitrary "preparation"
// boolean. The actual RDD/CollectLimit and validated EP remain the authorities.
class NativeSubqueryPreparationBuilder final {
public:
    static std::shared_ptr<const NativeSubqueryPreparation> capture(const NativeRDDExecution &lowered,
            execution::PlanningBorrow<const execution::CollectedSubqueryExec> subquery,
            NativeBatchPlanningRDD::Ptr root) {
        auto access=execution::CurrentAccess::get();
        const auto &query = lowered.query;
        if(!query.validation || !query.native_job || !subquery || !root ||
                !access.cast<const execution::SubqueryExec>(subquery) ||
                !lowered.result_plan.matches(access, root->region(), query))
            throw std::invalid_argument("subquery preparation requires its actual validated native action");
        if(const auto maximum=subquery->max_num_rows()) {
            const auto limit=access.cast<const execution::CollectLimitExec>(root->region());
            const auto collected=access.cast<const NativeCollectLimitPlanningRDD>(root);
            const bool empty=bool(access.cast<const NativeEmptyPlanningRDD>(root));
            if(!limit || limit->limit()!=*maximum || limit->offset()!=0 ||
                    (!empty && (!collected || collected->phase_binding()->scope()!=NativeCollectLimitScope::Final)))
                throw std::invalid_argument("bounded subquery preparation lost its original final CollectLimit");
        } else if (const auto controller = access.cast<const NativeAdaptiveSparkPlanExec>(subquery->child())) {
            controller->validate_result_candidate(root->region());
        } else if (!root->region()->fast_equals(*subquery->child())) {
            throw std::invalid_argument("subquery preparation changed its actual complete child");
        }
        const auto expected=subquery->output(),actual=root->region()->output();
        if(expected.size()!=actual.size())throw std::invalid_argument("subquery preparation output width changed");
        for(size_t i=0;i<actual.size();++i)
            if(!actual[i]->fast_equals(*expected[i]))throw std::invalid_argument("subquery preparation output identity changed");
        const auto result=std::find_if(query.stages.begin(),query.stages.end(),[&](const auto &stage){return stage.id==query.result_stage;});
        if(result==query.stages.end() || !result->native_fragment || !result->exchanges.empty())
            throw std::invalid_argument("subquery preparation has no actual native result action");
        return std::shared_ptr<const NativeSubqueryPreparation>(new NativeSubqueryPreparation(query.validation,query.result_stage));
    }
};
namespace {
void emit_rule_executor_trace(const catalyst::RuleExecutorTrace::Record &value) noexcept {
    log_planning_decision("catalyst", "rule_executor_timing", [&](LogRecord &record) {
        record.field("executor", value.executor).field("begin_steady_ns", value.begin_steady_ns)
            .field("begin_unix_ns", value.begin_unix_ns).field("duration_ns", value.duration_ns)
            .field("completed", uint64_t(value.completed));
        const char *duration_keys[] = {"apply_ns", "compare_ns", "validate_ns"};
        const char *call_keys[] = {"apply_calls", "compare_calls", "validate_calls"};
        const char *failed_keys[] = {"apply_failed", "compare_failed", "validate_failed"};
        for (size_t i = 0; i < value.counters.size(); ++i)
            record.field(duration_keys[i], value.counters[i].ns).field(call_keys[i], value.counters[i].calls)
                .field(failed_keys[i], value.counters[i].failed);
    });
}
void emit_optimizer_assembly_trace(const catalyst::OptimizerAssemblyTrace::Record &value) noexcept {
    log_planning_decision("catalyst", "optimizer_assembly_timing", [&](LogRecord &record) {
        record.field("begin_steady_ns", value.begin_steady_ns).field("begin_unix_ns", value.begin_unix_ns)
            .field("duration_ns", value.duration_ns).field("completed", uint64_t(value.completed))
            .field("services_calls", value.services.calls).field("services_ns", value.services.ns)
            .field("services_failed", value.services.failed)
            .field("values_expression_calls", value.values_expression.calls)
            .field("values_expression_ns", value.values_expression.ns)
            .field("values_expression_failed", value.values_expression.failed);
    });
}
void emit_join_reorder_trace(const catalyst::JoinReorderTrace &value) noexcept {
    log_planning_decision("catalyst", "cbo_join_reorder", [&](LogRecord &record) {
        record.field("input_relations", value.input_relations)
            .field("checked_row_counts", value.checked_row_counts)
            .field("known_row_counts", value.known_row_counts)
            .field("dp_search", value.outcome);
        if (value.key_counts_available)
            record.field("join_keys", value.join_keys).field("join_keys_with_stats", value.join_keys_with_stats);
        if (value.join_order_changed)
            record.field("join_order_changed", uint64_t(*value.join_order_changed));
        if (value.search_ns) record.field("search_ns", *value.search_ns);
    });
}
void emit_adaptive_planning_trace(const execution::adaptive::AdaptivePlanningTrace::Record &value, void *) noexcept {
    log_planning_decision("adaptive", "adaptive_planning_timing", [&](LogRecord &record) {
        record.field("phase", value.phase).field("begin_steady_ns", value.begin_steady_ns)
            .field("begin_unix_ns", value.begin_unix_ns).field("duration_ns", value.duration_ns)
            .field("completed", uint64_t(value.completed));
        if (value.rule) record.field("rule", value.rule);
    });
}
void emit_heap_shutdown(const std::string &parent, const execution::heap_detail::ShutdownTiming &value) noexcept {
    capture_log([&] {
        LogRecord record("master", "native_read", "DEBUG", "planning_heap_shutdown");
        record.field("trace_parent", parent).field("begin_steady_ns", value.begin_steady_ns)
            .field("collect_begin_steady_ns", value.collect_begin_steady_ns)
            .field("collect_end_steady_ns", value.collect_end_steady_ns)
            .field("end_steady_ns", value.end_steady_ns)
            .field("objects_before_collection", value.objects_before_collection);
        emit_log(std::clog, std::move(record));
    });
}
struct NativeRuleTraceScope {
    const bool enabled=lemo_query_trace_enabled();
    execution::adaptive::AdaptivePlanningTrace::Scope adaptive{enabled ? &emit_adaptive_planning_trace : nullptr};
    catalyst::JoinReorderTrace::Scope join_reorder{enabled ? &emit_join_reorder_trace : nullptr};
    catalyst::RuleExecutorTrace::Scope rules{enabled ? &emit_rule_executor_trace : nullptr};
    catalyst::OptimizerAssemblyTrace::Scope assembly{enabled ? &emit_optimizer_assembly_trace : nullptr};
};
NativeRuleTraceScope observe_rule_executor_trace() {
    return NativeRuleTraceScope{};
}

namespace c = catalyst;
namespace e = execution;
[[noreturn]] void metadata_unavailable(const char *operation) {
    throw c::UnsupportedMetadataOperation(std::string("bound native read catalog does not provide ") + operation);
}
class BoundSessionCatalog final : public c::SessionCatalog {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<BoundSessionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {prepare_base(access)}; }
public:
    BoundSessionCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SessionCatalog(access, std::move(args.base)) {}
    // Null registries are deliberate absence, not an empty builtin registry.
    std::string get_current_database() const override { metadata_unavailable("current database"); }
    void set_current_database(const std::string &) const override { metadata_unavailable("database mutation"); }
    void set_current_database_with_name_check(const std::string &,
            const std::function<void(const std::string &)> &) const override { metadata_unavailable("database mutation"); }
    c::Expression::Ptr resolve_builtin_or_temp_function(const std::string &, const c::Expression::Children &) const override {
        metadata_unavailable("builtin/temporary function resolution");
    }
    c::Expression::Ptr resolve_persistent_function(const c::FunctionIdentifier &, const c::Expression::Children &) const override {
        metadata_unavailable("persistent function resolution");
    }
    e::PlanningBorrow<const c::LogicalPlan> resolve_builtin_or_temp_table_function(const std::string &,
            const c::Expression::Children &) const override { metadata_unavailable("table function resolution"); }
    e::PlanningBorrow<const c::ExpressionInfo> lookup_builtin_or_temp_table_function(const std::string &) const override {
        metadata_unavailable("table function metadata");
    }
    std::optional<e::PlanningBorrow<const c::TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
    bool is_temp_view(const std::vector<std::string> &) const override { metadata_unavailable("View lookup"); }
};
class BoundCatalogPlugin final : public c::CatalogPlugin {
    struct GCArgs {};
    friend struct c::NodeFactory<BoundCatalogPlugin>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    BoundCatalogPlugin(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { metadata_unavailable("plugin initialization"); }
    std::string name() const override { return c::CatalogManager::SESSION_CATALOG_NAME; }
    std::vector<std::string> default_namespace() const override { metadata_unavailable("default namespace"); }
};
class BoundCatalogManager final : public c::CatalogManager {
    struct GCArgs { BaseGCArgs base; };
    friend struct c::NodeFactory<BoundCatalogManager>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) {
        auto plugin = c::NodeFactory<BoundCatalogPlugin>::make(access);
        auto session = c::NodeFactory<BoundSessionCatalog>::make(access);
        auto settings = c::NodeFactory<c::CatalogManagerSettings>::make(access);
        return {prepare_base(access, plugin, session, settings)};
    }
public:
    BoundCatalogManager(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CatalogManager(access, std::move(args.base)) {}
    e::PlanningBorrow<const c::CatalogPlugin> catalog(const std::string &) const override { metadata_unavailable("catalog lookup"); }
    bool is_catalog_registered(const std::string &) const override { metadata_unavailable("catalog registration lookup"); }
    e::PlanningBorrow<const c::CatalogPlugin> v2_session_catalog() const override { metadata_unavailable("V2 session catalog lookup"); }
    e::PlanningBorrow<const c::CatalogPlugin> current_catalog() const override { metadata_unavailable("current catalog"); }
    std::vector<std::string> current_namespace() const override { metadata_unavailable("current namespace"); }
    void set_current_namespace(std::vector<std::string>) const override { metadata_unavailable("namespace mutation"); }
    void set_current_catalog(const std::string &) const override { metadata_unavailable("catalog mutation"); }
    std::vector<std::string> list_catalogs(std::optional<std::string>) const override { metadata_unavailable("catalog listing"); }
    void reset() const override { metadata_unavailable("catalog reset"); }
    e::PlanningBorrow<const c::TempVariableManager> temp_variable_manager() const override { metadata_unavailable("SQL variable lookup"); }
};
class BoundReadHintErrorHandler final : public c::HintErrorHandler {
    struct GCArgs {};
    friend struct c::NodeFactory<BoundReadHintErrorHandler>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    BoundReadHintErrorHandler(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { reject(); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { reject(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { reject(); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { reject(); }
    void hint_overridden(const c::HintInfo &) const override { reject(); }
private:
    [[noreturn]] static void reject() { throw ClusterQueryError("0A000", "Spark native bound read does not provide hint resolution"); }
};
class LogDiagnostics final : public NativeReadAnalysisDiagnostics {
    struct GCArgs {};
    friend struct c::NodeFactory<LogDiagnostics>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    LogDiagnostics(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : NativeReadAnalysisDiagnostics(access) {}
    void analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr failure) const override {
        if (!query || !failure) throw std::invalid_argument("analysis diagnostics requires actual query and failure");
        capture_log([&] {
            auto access = e::CurrentAccess::get();
            auto handle = c::PlanningFailure::export_handle(access, failure);
            const auto message = handle.formatted_message();
            LogRecord record("master", "native_read", "ERROR", "analysis_failed");
            record.field("query_execution_id", query->id());
            if (const auto &value = failure->value())
                record.field("condition", value->condition()).field("sqlstate", value->sql_state());
            record.field("message", message);
            emit_log(std::clog, std::move(record));
        });
    }
};
template<class T> std::shared_ptr<T> require_owner(std::shared_ptr<T> owner, const char *role) {
    if (!owner) throw std::invalid_argument(std::string("native read planning requires ") + role);
    return owner;
}
void require_range(bool value,const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE()) {
    if (value) return;
    lemo::diagnose_compilation("contract.refused",file,line,[&] { return std::string(message); },[&] { throw std::invalid_argument(message); });
}
// The native Task fuses the input and mapPartitions sampling function. Its
// real RDD dependency/partitions remain those of MapPartitionsRDD; only the
// compilation graph and callbacks stay out of the execution core.
class NativeRangeSampleRDD final : public rdd::RDD<duckdb::DataChunk> {
public:
    NativeRangeSampleRDD(std::shared_ptr<rdd::RDD<duckdb::DataChunk>> parent,
            std::shared_ptr<NativeBatchRDD> source, std::shared_ptr<const TaskComputationBase> computation,
            std::vector<uint32_t> source_indices, std::vector<NativeFixedInputUris> inputs, bool general)
        : RDD(parent), parent_(std::move(parent)), source_(std::move(source)), indices_(std::move(source_indices)), inputs_(std::move(inputs)),
          computation_(general?nullptr:NativeRDDSealedCompute::prepare(computation,computation->fragment().sources.empty()?
              NativeRDDSealedCompute::Input::None:NativeRDDSealedCompute::Input::FixedSource,
              computation->fragment().sources.empty()?0:computation->fragment().sources.front().port,
              StorageSchema{{1,"__spark_partition",{StorageTypeId::Integer},false},{2,"__spark_key",{StorageTypeId::Blob},false},{3,"__spark_count",{StorageTypeId::BigInt},false}})) {
        const auto parts=parent_->partitions(),original=source_->partitions();
        require_range((inputs_.empty() || inputs_.size()==original->size()) && parts->size()==indices_.size(),"Range sample RDD partition mapping width differs");
        for(size_t i=0;i<parts->size();++i) {
            require_range(indices_[i]<original->size(),"Range sample RDD has a foreign source Partition");
            auto expected=parts->at(i);
            if(auto pruned=std::dynamic_pointer_cast<const rdd::PartitionPruningRDDPartition>(expected))expected=pruned->parent_split();
            require_range(expected==original->at(indices_[i]),"Range sample RDD lost its actual parent Partition");
        }
    }
    IteratorPtr compute(const rdd::Partition &split,TaskContext &context) const override {
        const auto parts=partitions();
        require_range(split.index()>=0 && size_t(split.index())<parts->size() && parts->at(size_t(split.index())).get()==&split,
            "Range sampling received a foreign Partition");
        // Arbitrary input graphs execute through their compiled Job and the
        // existing scheduler-owned input resolution. Direct in-process compute
        // remains qualified only for the original standalone/fixed source path.
        require_range(bool(computation_),"general Range sampling requires its scheduler-managed Task inputs");
        auto services=std::dynamic_pointer_cast<const NativeRDDTaskServices>(source_->services());
        require_range(bool(services),"Range sample direct execution requires actual Task services");
        const auto index=indices_.at(size_t(split.index()));
        std::optional<NativeFixedInputUris> input;
        if(!inputs_.empty())input.emplace(inputs_.at(index));
        return computation_->execute(context,std::move(services),std::move(input), {}, {},index);
    }
    std::string formatted_class_name() const override { return "NativeRangeSampleRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    std::shared_ptr<rdd::RDD<duckdb::DataChunk>> parent_;
    std::shared_ptr<NativeBatchRDD> source_;
    std::vector<uint32_t> indices_;
    const std::vector<NativeFixedInputUris> inputs_;
    std::shared_ptr<const NativeRDDSealedCompute> computation_;
};
class NativeRangeSamplingInput final : public rdd::RangePartitionerInput<std::string> {
public:
    NativeRangeSamplingInput(CompiledQuery query,std::shared_ptr<NativeBatchRDD> source,
            std::vector<NativeTopNKey> keys,std::shared_ptr<sql::internal::SQLConf> conf,
            PlanningRequestContext request,
            PlanningJobExecutor &jobs,PlanningCheck check,std::vector<NativeFixedInputUris> inputs,
            NativeJobCaptures captures,bool general,NativeJobStageIds *stage_ids,
            native_preparation_detail::ResultReaderPool &reader_pool, const PlanningCheck &cancellation)
        : query_(std::move(query)),source_(std::move(source)),keys_(std::move(keys)),conf_(std::move(conf)),
          request_(std::move(request)),jobs_(jobs),check_(std::move(check)),inputs_(std::move(inputs)),
          captures_(std::move(captures)),general_(general),stage_ids_(stage_ids),
          reader_pool_(reader_pool), cancellation_(cancellation) {
        const auto result=std::find_if(query_.stages.begin(),query_.stages.end(),[&](const auto &stage){return stage.id==query_.result_stage;});
        require_range(result!=query_.stages.end() && result->native_fragment && result->exchanges.empty() &&
            !result->table_output && query_.result_port==0 &&
            result->tasks.size()==size_t(source_->get_num_partitions()),
            "Range preparation requires the actual complete child result computation");
        if(!general_)require_range(query_.stages.size()==1 && result->native_variants.empty(),
            "standalone Range preparation cannot acquire another computation domain");
        // Sketch and resampling share the original computations. Match each
        // variant once, including plans with missing or stale checked bases.
        result->checked_computations.resize(1 + result->native_variants.size());
        for (uint32_t i = 0; i < result->checked_computations.size(); ++i)
            result->checked_computations[i] = checked_stage_computation(*result, i);
        // Sampling replaces only the Result. Dropping the entire read policy
        // would expose source-only producers to generic coalescing under the
        // same Stage IDs used by resampling and the final Job.
        if (query_.adaptive && query_.adaptive->shuffle_read_policy) {
            read_policy_ = *query_.adaptive->shuffle_read_policy;
            read_policy_->groups.erase(query_.result_stage);
            read_policy_->source_groups.erase(query_.result_stage);
        }
        query_.adaptive.reset();query_.preparation={};query_.result_action_factory.reset();
    }
    int32_t rdd_id() const override { return source_->id(); }
    int32_t num_partitions() const override { return source_->get_num_partitions(); }
    std::vector<Sketch> sketch(int32_t budget) override {
        std::vector<Sketch> result;
        std::vector<uint32_t> selected;
        for(int32_t i=0;i<num_partitions();++i) {result.push_back({i,0,{}});selected.push_back(uint32_t(i));}
        if(selected.empty())return result;
        NativeRangeSampleSpec sample;sample.partitions=uint32_t(num_partitions());sample.sample_size=uint32_t(budget);
        sample.seed=rdd_id();sample.keys=keys_;
        consume(sample,selected,[&](uint32_t part,std::string key,int64_t count) {
            auto &entry=result.at(part);
            require_range(count>0 && (entry.sample.empty() || entry.count==count) && entry.sample.size()<size_t(budget),
                "Range sketch result count/sample changed within a partition");
            entry.count=count;entry.sample.push_back(std::move(key));
        });
        return result;
    }
    std::vector<std::string> resample(const std::vector<int32_t> &partitions,double fraction,int64_t seed) override {
        NativeRangeSampleSpec sample;sample.resample=true;sample.partitions=uint32_t(num_partitions());
        sample.fraction=fraction;sample.seed=seed;sample.keys=keys_;
        std::set<uint32_t> wanted;
        for(auto part:partitions) {require_range(part>=0 && part<num_partitions(),"foreign Range resampling Partition");wanted.insert(uint32_t(part));}
        std::vector<uint32_t> selected(wanted.begin(),wanted.end());std::vector<std::string> result;
        if(!selected.empty())consume(sample,selected,[&](uint32_t,std::string key,int64_t) {result.push_back(std::move(key));});
        return result;
    }
private:
    void consume(const NativeRangeSampleSpec &sample,const std::vector<uint32_t> &selected,
            const std::function<void(uint32_t,std::string,int64_t)> &append) {
        check_();
        auto active=request_.activate_captured();
        CompiledQuery job(copy_plan_header(query_));
        // Retain every real upstream Stage. Only the final action changes;
        // pruning its result partitions must not prune Join/aggregate inputs.
        job.stages=query_.stages;
        auto selected_stage=std::find_if(job.stages.begin(),job.stages.end(),[&](const auto &stage){return stage.id==job.result_stage;});
        auto &stage=*selected_stage;
        for (size_t i = 0; i < stage.checked_computations.size(); ++i) {
            auto &base = stage.checked_computations[i];
            base = make_native_range_sample_base(base, sample, general_);
            auto &fragment = i ? stage.native_variants[i - 1] : *stage.native_fragment;
            fragment = base->fragment();
        }
        const auto original_tasks=std::move(stage.tasks);stage.tasks.clear();
        stage.shuffle_reads.clear();
        if(stage_ids_) {stage.id=stage_ids_->fresh_stage();job.result_stage=stage.id;}
        for(uint32_t source:selected) {
            auto task=original_tasks.at(source);
            require_range(task.id==source,"Range sampling changed the actual child Partition sequence");
            task.id=uint32_t(stage.tasks.size());task.partition_id=source;
            task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks.push_back(std::move(task));
        }
        std::shared_ptr<rdd::RDD<duckdb::DataChunk>> parent=source_;
        if(sample.resample) {
            const std::set<uint32_t> wanted(selected.begin(),selected.end());
            parent=std::make_shared<rdd::PartitionPruningRDD<duckdb::DataChunk>>(parent,
                [wanted](int32_t index){return index>=0 && wanted.count(uint32_t(index));});
        }
        auto sampled=std::make_shared<NativeRangeSampleRDD>(std::move(parent),source_,stage.checked_computations.front(),selected,inputs_,general_);
        auto sql_rdd=std::make_shared<e::SQLExecutionRDD>(sampled,*conf_);
        PlanValidationReuse reuse;validate_plan_reusing(job,query_.validation,job.validation,reuse);
        if (read_policy_ && (!read_policy_->groups.empty() || !read_policy_->source_groups.empty())) {
            auto adaptive = std::make_shared<AdaptivePhysicalPlan>();
            adaptive->shuffle_read_policy = *read_policy_;
            adaptive->shuffle_read_policy->definition = job.validation;
            validate_adaptive_shuffle_read_policy(job, *adaptive->shuffle_read_policy);
            job.adaptive = std::move(adaptive);
        }
        job.native_job=capture_native_job_compilation(sql_rdd,job,captures_.shuffles,captures_.broadcasts);
        auto result=jobs_.run_job(std::move(job));check_();
        require_range(!result.sealed_empty && !result.artifact.empty(),"nonzero Range sample domain has no result artifact");
        StartupTrace read_timing("master", "spark_read.range_sample_read");
        native_preparation_detail::ResultReader reader(reader_pool_, result, cancellation_);
        auto rows=reader.read();
        StartupTrace consume_timing("master", "spark_read.range_sample_consume");
        require_range(rows->GetTypes()==duckdb::vector<duckdb::LogicalType>{duckdb::LogicalType::INTEGER,duckdb::LogicalType::BLOB,duckdb::LogicalType::BIGINT},
            "Range sample result metadata types differ");
        const std::set<uint32_t> wanted(selected.begin(),selected.end());
        while(auto chunk=rows->Fetch()) {
            check_();
            for(duckdb::idx_t row=0;row<chunk->size();++row) {
                auto part=chunk->GetValue(0,row),key=chunk->GetValue(1,row),count=chunk->GetValue(2,row);
                require_range(!part.IsNull() && !key.IsNull() && !count.IsNull(),"NULL Range sample metadata");
                const auto index=part.GetValue<int32_t>();
                require_range(index>=0 && wanted.count(uint32_t(index)),"Range sample result has a foreign input Partition");
                append(uint32_t(index),key.GetValue<std::string>(),count.GetValue<int64_t>());
            }
        }
    }
    CompiledQuery query_;
    std::shared_ptr<NativeBatchRDD> source_;
    std::vector<NativeTopNKey> keys_;
    std::shared_ptr<sql::internal::SQLConf> conf_;
    PlanningRequestContext request_;
    PlanningJobExecutor &jobs_;
    PlanningCheck check_;
    const std::vector<NativeFixedInputUris> inputs_;
    const NativeJobCaptures captures_;
    const bool general_;
    NativeJobStageIds *stage_ids_;
    std::optional<AdaptiveShuffleReadPolicy> read_policy_;
    native_preparation_detail::ResultReaderPool &reader_pool_;
    const PlanningCheck &cancellation_;
};
struct PendingSubqueryInput {
    CompiledQuery query;
    duckdb::vector<duckdb::LogicalType> types;
    std::vector<uint32_t> output_mapping;
    std::optional<int32_t> maximum;
    bool scalar_hugeint;
};
std::shared_ptr<const NativeLocalRelationData> read_subquery_preparation(
        const DeliveredQueryResult &result,const PendingSubqueryInput &pending,
        const std::shared_ptr<NativePlanningRuntime> &runtime,const PlanningCheck &check,
        native_preparation_detail::ResultReaderPool &reader_pool, const PlanningCheck &cancellation) {
    check();
    native_preparation_detail::ResultReader reader(reader_pool, result, cancellation);
    // Collected vectors retain their original managed planning allocator;
    // the isolated reader lease ends when this consumer returns.
    const auto connection=NativePlanningConnection::create(std::make_unique<duckdb::Connection>(runtime->database()));
    std::vector<duckdb::unique_ptr<duckdb::DataChunk>> chunks;
    std::vector<std::reference_wrapper<duckdb::DataChunk>> views;
    uint64_t count=0;
    if(!result.sealed_empty) {
        std::optional<NativeBoundaryDecoder> decoder;
        if (pending.scalar_hugeint) {
            if (pending.output_mapping != std::vector<uint32_t>{0})
                throw std::invalid_argument("private HUGEINT scalar result changed its single output slot");
            decoder.emplace(verify_native_parquet_boundary(reader.connection(),reader.path().string(),
                {duckdb::LogicalType::HUGEINT},{0}));
        }
        auto rows=reader.read();
        while(auto batch=rows->Fetch()) {
            check();
            if (decoder) batch=decoder->decode(*batch);
            auto selected=duckdb::make_uniq<duckdb::DataChunk>();
            selected->Initialize(duckdb::Allocator::Get(*connection.get()->context),pending.types);
            for(size_t i=0;i<pending.output_mapping.size();++i) {
                const auto ordinal=pending.output_mapping[i];
                if(ordinal>=batch->ColumnCount() || !batch->data[ordinal].GetType().EqualsIncludingCollation(pending.types[i]))
                    throw std::invalid_argument("subquery preparation storage layout/type changed");
                selected->data[i].Reference(batch->data[ordinal]);
            }
            selected->SetCardinality(batch->size());count+=batch->size();
            if(pending.maximum && count>uint64_t(*pending.maximum))
                throw std::logic_error("subquery preparation exceeded its original bounded action");
            // Keep native vectors until the immutable native collection takes
            // ownership. There is no row/value encoding at this boundary.
            auto owned=duckdb::make_uniq<duckdb::DataChunk>();
            owned->Initialize(duckdb::Allocator::Get(*connection.get()->context),pending.types);
            selected->Copy(*owned,0);chunks.push_back(std::move(owned));
        }
    }
    for(auto &chunk:chunks)views.emplace_back(*chunk);
    return std::make_shared<NativeLocalRelationData>(connection,pending.types,views);
}
struct PendingRangeInput {
    CompiledQuery query;
    std::shared_ptr<NativeBatchRDD> source;
    std::vector<NativeTopNKey> keys;
    int32_t requested;
    std::vector<NativeFixedInputUris> inputs;
    NativeJobCaptures captures;
    bool general;
};
struct PendingCacheInput {
    std::optional<CompiledQuery> query;
    std::shared_ptr<DiskCacheGeneration> generation;
    e::PlanningRoot<const e::PlanningRDD> rdd;
};
class PrepareIndependentPruningSubquery final : public c::Rule<e::SparkPlan> {
    using Context = e::adaptive::AdaptiveExecutionContext;
    using GCArgs = std::tuple<cppgc::Member<const Context>,
        c::QualifiedNative<std::shared_ptr<NativeJobStageIds>>>;
    friend struct c::NodeFactory<PrepareIndependentPruningSubquery>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Context::Ptr context,
            std::shared_ptr<NativeJobStageIds> ids) {
        return {access.member(context), c::qualify_native(std::move(ids))};
    }
public:
    PrepareIndependentPruningSubquery(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "lemo.PrepareIndependentPruningSubquery"), fields_(std::move(args)) {}
    Ptr apply(const Ptr &plan) const override {
        auto access = e::CurrentAccess::get();
        const auto context = access.local(fields_.get<0>());
        const auto session = access.cast<const NativeReadSession>(context->session());
        const auto backend = access.cast<const NativeSparkPlanRDDBackend>(session->native_rdd_backend());
        const auto options = session->native_batch_preparation_options();
        require_range(backend && options, "independent DPP requires native batch preparation");
        const auto prepared = e::prepare_native_batch_plan(plan, *options, {});
        const auto services = c::NodeFactory<NativeReadPreparedServices>::make(
            access, session, context->query_execution(), prepared, backend, fields_.get<1>().get(), true);
        const auto ids = c::NodeFactory<e::adaptive::QueryStageIdGenerator>::make(access);
        return NativeAdaptiveSparkPlanExec::create(access, prepared, context, ids, {}, services, false, true);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    c::PlanningFields<cppgc::Member<const Context>,
        c::QualifiedNative<std::shared_ptr<NativeJobStageIds>>> fields_;
};
// Explicit managed continuation. Sampling execution happens only after the
// owner callback returns; the execution thread retains this one Root while
// Jobs run, rather than blocking the planning owner or retaining Borrows.
class NativeReadConstruction final : public e::PlanningHeapObject {
    using Stored=std::tuple<cppgc::Member<const NativeReadSession>,cppgc::Member<const e::QueryExecution>,
        cppgc::Member<const NativeSparkPlanRDDBackend>,cppgc::Member<const e::exchange::ShuffleExchangeExec>,
        cppgc::Member<const e::SortExec>,cppgc::Member<const NativeBatchPlanningRDD>,bool,bool,
        cppgc::Member<const e::CollectedSubqueryExec>,cppgc::Member<const NativeBatchPlanningRDD>>;
    struct GCArgs { Stored fields; bool preparation_aqe; };
    friend struct c::NodeFactory<NativeReadConstruction>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,NativeReadSession::Ptr session,e::QueryExecution::Ptr query,
            e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend,bool source_aqe,bool single_hash_aqe,bool preparation_aqe) {
        return {{access.member(session),access.member(query),access.member(backend),{},{},{},source_aqe,single_hash_aqe,{},{}},preparation_aqe};
    }
public:
    NativeReadConstruction(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : PlanningHeapObject(access),fields_(std::move(args.fields)),preparation_aqe_(args.preparation_aqe) {}
    NativeReadSession::Ptr session() const {return e::CurrentAccess::get().local(std::get<0>(fields_.get<0>()));}
    e::QueryExecution::Ptr query() const {return e::CurrentAccess::get().local(std::get<1>(fields_.get<0>()));}
    e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend() const {return e::CurrentAccess::get().local(std::get<2>(fields_.get<0>()));}
    bool source_coalesced_aqe() const { return std::get<6>(fields_.get<0>()); }
    bool source_single_hash_aqe() const { return std::get<7>(fields_.get<0>()); }
    e::PlanningBorrow<const NativeReadConstruction> without_cache_substitution(e::PlanningOwnerAccess &access) const {
        return c::NodeFactory<NativeReadConstruction>::make(access,session(),query()->without_cache_substitution(),
            backend(),source_coalesced_aqe(),source_single_hash_aqe(),preparation_aqe_);
    }
    static bool deterministic(const e::SparkPlan::Ptr &node) {
        for (const auto &expression : node->expressions())
            if (!expression || !expression->deterministic() ||
                    expression->exists([](const c::Expression::Ptr &child) {
                        return bool(e::CurrentAccess::get().cast<const e::ExecSubqueryExpression>(child));
                    })) return false;
        return true;
    }
    static bool single_complete_hash_read(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr input) {
        for (;;) {
            if (::lemo::is_native_projection(input) || access.cast<const e::FilterExec>(input)) {
                if (!deterministic(input)) return false;
                input = input->children().front();
                continue;
            }
            const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(input);
            if (!join) break;
            // Only the stream determines the output partition domain. A join
            // predicate can remove rows but cannot move them to another Task.
            if (!access.cast<const c::Inner>(join->join_type()) || join->is_null_aware_anti_join() ||
                    !deterministic(join)) return false;
            const bool build_left = join->build_side() == c::BuildLeft;
            const auto build = access.cast<const e::adaptive::BroadcastQueryStageExec>(
                build_left ? join->left() : join->right());
            if (!build || !build->is_materialized() ||
                    !access.cast<const e::exchange::BroadcastExchangeExec>(build->plan())) return false;
            input = build_left ? join->right() : join->left();
        }
        const auto aggregate = access.cast<const e::aggregate::HashAggregateExec>(input);
        if (!aggregate || aggregate->grouping_expressions().empty() || !deterministic(aggregate)) return false;
        input = aggregate->child();
        const auto read = access.cast<const e::adaptive::AQEShuffleReadExec>(input);
        if (!read || !read->is_coalesced_read() || read->partition_specs().size() != 1) return false;
        const auto stage = access.cast<const e::adaptive::ShuffleQueryStageExec>(read->child());
        if (!stage || !stage->is_materialized() ||
                stage->shuffle()->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
                !access.cast<const c::HashPartitioning>(stage->shuffle()->output_partitioning())) return false;
        const auto *spec = dynamic_cast<const e::CoalescedPartitionSpec *>(read->partition_specs().front().get());
        return spec && spec->start_reducer_index == 0 && spec->end_reducer_index > 1 &&
            spec->end_reducer_index == stage->runtime()->num_partitions(stage->shuffle());
    }
    enum class FixedInput { Scan, ScanOrJoin, GroupedJoin };
    static bool single_fixed_partition(e::PlanningOwnerAccess &access, const e::SparkPlan::Ptr &child,
            FixedInput policy) {
        const bool grouped_join = policy == FixedInput::GroupedJoin;
        const auto row_input = [&](e::SparkPlan::Ptr node) {
            while (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)) {
                if (!deterministic(node)) return e::SparkPlan::Ptr{};
                node = node->children().front();
            }
            return node;
        };
        const auto fixed_scan = [&](const e::SparkPlan::Ptr &node)
                -> e::PlanningBorrow<const e::datasources::v2::BatchScanExec> {
            const auto scan = access.cast<const e::datasources::v2::BatchScanExec>(node);
            if (!scan || !scan->runtime_filters().empty() || scan->key_grouped_partitioning() ||
                    !access.cast<const NativeQueryTable>(scan->table())) return {};
            return scan;
        };
        auto input = row_input(child);
        unsigned joins = 0;
        while (const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(input)) {
            // A broadcast hash join preserves the streamed partition domain.
            // Require a direct, independent build. Never infer cardinality from
            // a requested partition count or UnknownPartitioning(1).
            ++joins;
            if (policy == FixedInput::Scan || joins > (grouped_join ? 2U : 1U) || !deterministic(join)) return false;
            if (grouped_join && (!access.cast<const c::Inner>(join->join_type()) || join->condition() ||
                    join->is_null_aware_anti_join())) return false;
            const bool left = join->build_side() == c::BuildLeft;
            const auto build = access.cast<const e::exchange::BroadcastExchangeExec>(left ? join->left() : join->right());
            if (!build || !fixed_scan(row_input(build->child()))) return false;
            input = row_input(left ? join->right() : join->left());
        }
        if (grouped_join && !joins) return false;
        const auto scan = fixed_scan(input);
        if (!scan) return false;
        const auto parts = scan->input_partitions();
        return parts.size() == 1 && access.cast<const NativeFixedInputPartition>(parts.front());
    }
    // Only a terminal, independently scanned pair can replace an automatic
    // broadcast. Do not cross an explicit distribution or a finite consumer.
    e::SparkPlan::Ptr prefer_single_join(e::PlanningOwnerAccess &access, const e::SparkPlan::Ptr &plan) const {
        if (::lemo::is_native_projection(plan) || access.cast<const e::FilterExec>(plan)) {
            if (!deterministic(plan)) return plan;
            const auto child = plan->children().front();
            const auto rewritten = prefer_single_join(access, child);
            return rewritten == child ? plan : plan->with_new_children({rewritten});
        }
        const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(plan);
        if (!join || !access.cast<const c::Inner>(join->join_type()) || join->condition() ||
                join->is_null_aware_anti_join() || !join->output_ordering().empty()) return plan;
        const auto settings = session()->planner()->settings().join_selection;
        const auto logical = access.cast<const c::Join>(join->logical_link());
        if (settings.requested_strategy != e::RequestedJoinStrategy::Auto || !logical ||
                !logical->hint().is_empty() || !deterministic(join)) return plan;
        const bool build_left = join->build_side() == c::BuildLeft;
        const auto exchange = access.cast<const e::exchange::BroadcastExchangeExec>(
            build_left ? join->left() : join->right());
        const auto options = session()->native_batch_preparation_options();
        if (!exchange || !options) return plan;
        const auto left = build_left ? exchange->child() : join->left();
        const auto right = build_left ? join->right() : exchange->child();
        const auto left_keys = join->left_keys(), right_keys = join->right_keys();
        if (left_keys.empty() || left_keys.size() != right_keys.size()) return plan;
        // Preparation can turn null-safe equality and arbitrary expressions
        // into direct-looking slots. Check the logical predicates as well as
        // the final slots. Preserve existing bound, lossless key widening.
        const auto condition = logical->condition();
        if (!condition) return plan;
        const auto predicates = c::PredicateHelper::split_conjunctive_predicates(*condition);
        if (predicates.size() != left_keys.size()) return plan;
        const auto column = [&](const c::Expression::Ptr &key) {
            if (access.cast<const c::AttributeReference>(key)) return true;
            const auto cast = access.cast<const c::Cast>(key);
            return cast && !cast->is_try_cast() && cast->binding_matches_input() &&
                cast->native_binding()->safe_numeric_widening && !cast->throwable() && cast->deterministic() &&
                access.cast<const c::AttributeReference>(cast->child());
        };
        for (size_t i = 0; i < left_keys.size(); ++i) {
            const auto eq = access.cast<const c::EqualTo>(predicates[i]);
            const auto lhs = access.cast<const c::AttributeReference>(left_keys[i]);
            const auto rhs = access.cast<const c::AttributeReference>(right_keys[i]);
            if (!eq || !column(eq->left()) || !column(eq->right()) || !lhs || !rhs ||
                    !lhs->data_type().EqualsIncludingCollation(rhs->data_type())) return plan;
        }
        // EnsureRequirements prefers SinglePartition only within the size
        // budget on BOTH sides. Use the original links before wrapping them.
        const auto eligible = [&](const e::SparkPlan::Ptr &input) {
            const auto link = input->logical_link();
            if (!link || !single_fixed_partition(access, input, FixedInput::Scan)) return false;
            const auto &requirements = options->requirements;
            const auto bytes = link->stats(requirements.statistics).size_in_bytes;
            if (bytes < 0 || bytes > requirements.max_single_partition_bytes) return false;
            for (auto node = input; ::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node);
                    node = node->children().front()) {
                for (const auto &expr : node->expressions()) if (expr->throwable()) return false;
            }
            return true;
        };
        if (!eligible(left) || !eligible(right)) return plan;
        const auto l = c::NodeFactory<e::CoalesceExec>::make(access, 1, left);
        const auto r = c::NodeFactory<e::CoalesceExec>::make(access, 1, right);
        const auto local = c::NodeFactory<e::joins::ShuffledHashJoinExec>::make(access, left_keys, right_keys,
            join->join_type(), join->build_side(), join->condition(), l, r, false, settings.require_all_cluster_keys);
        if (!e::exchange::ValidateRequirements::validate_node(*local)) return plan;
        local->copy_tags_from(*join);
        local->set_logical_link(logical);
        return local;
    }
    static bool ordinary_hash_phase(const e::PlanningBorrow<const e::aggregate::HashAggregateExec> &node,
            c::AggregateMode mode, bool grouped) {
        if (!node || node->is_streaming() || node->grouping_expressions().empty() == grouped) return false;
        const auto calls = node->aggregate_expressions();
        return !calls.empty() && std::all_of(calls.begin(), calls.end(), [&](const auto &call) {
            return call->mode() == mode && !call->is_distinct();
        });
    }
    e::SparkPlan::Ptr single_partition_global_aggregate(e::PlanningOwnerAccess &access,
            const e::SparkPlan::Ptr &plan, bool allow_local_join) const {
        using Hash = e::aggregate::HashAggregateExec;
        const auto final = access.cast<const Hash>(plan);
        if (!ordinary_hash_phase(final, c::AggregateMode::Final, false) ||
                !access.cast<const c::AllTuples>(final->required_child_distribution().front())) return plan;
        const auto gather = access.cast<const e::exchange::ShuffleExchangeExec>(final->child());
        if (!gather || gather->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
                !access.cast<const c::SinglePartition>(gather->output_partitioning())) return plan;
        const auto partial = access.cast<const Hash>(gather->child());
        if (!ordinary_hash_phase(partial, c::AggregateMode::Partial, false) || partial->required_child_distribution_expressions() ||
                !deterministic(final) || !deterministic(partial) ||
                !single_fixed_partition(access, partial->child(), FixedInput::ScanOrJoin)) return plan;
        // Keep both AggUtils phases and their original buffer attributes.
        // A single Join already satisfies AllTuples. Add a narrow certificate
        // only when the producer cannot expose the proven distribution.
        auto input = allow_local_join ? prefer_single_join(access, partial->child()) : partial->child();
        if (input == partial->child() || !input->output_partitioning()->satisfies(*final->required_child_distribution().front()))
            input = c::NodeFactory<e::CoalesceExec>::make(access, 1, input);
        const auto local = partial->with_new_children({input});
        if (!local->output_partitioning()->satisfies(*final->required_child_distribution().front())) return plan;
        return final->with_new_children({local});
    }
    // Only below a terminal automatic Range. A fixed streamed split stays
    // intact through each broadcast probe. Keep the builds and both phases.
    static e::SparkPlan::Ptr single_partition_grouped_join(e::PlanningOwnerAccess &access,
            const e::SparkPlan::Ptr &plan) {
        if (::lemo::is_native_projection(plan) && deterministic(plan)) {
            const auto child = plan->children().front();
            const auto rewritten = single_partition_grouped_join(access, child);
            return rewritten == child ? plan : plan->with_new_children({rewritten});
        }
        using Hash = e::aggregate::HashAggregateExec;
        const auto final = access.cast<const Hash>(plan);
        if (!ordinary_hash_phase(final, c::AggregateMode::Final, true) || !deterministic(final) ||
                !access.cast<const c::ClusteredDistribution>(final->required_child_distribution().front())) return plan;
        const auto shuffle = access.cast<const e::exchange::ShuffleExchangeExec>(final->child());
        if (!shuffle || shuffle->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
                shuffle->advisory_partition_size() ||
                !access.cast<const c::HashPartitioning>(shuffle->output_partitioning())) return plan;
        const auto partial = access.cast<const Hash>(shuffle->child());
        if (!ordinary_hash_phase(partial, c::AggregateMode::Partial, true) || partial->required_child_distribution_expressions() ||
                !deterministic(partial) || !single_fixed_partition(access, partial->child(), FixedInput::GroupedJoin)) return plan;
        const auto input = c::NodeFactory<e::CoalesceExec>::make(access, 1, partial->child());
        return final->with_new_children({partial->with_new_children({input})});
    }
    e::SparkPlan::Ptr simplify_grouped_sort(e::PlanningOwnerAccess &access, const e::SparkPlan::Ptr &sort,
            const e::SparkPlan::Ptr &input) const {
        const auto grouped = single_partition_grouped_join(access, input);
        if (grouped == input) return sort;
        // The original Range reserved broadcast sharing for AQE. With no
        // Shuffle left, use the ordinary native rule and its output remapping.
        const auto options = session()->native_batch_preparation_options();
        if (!options || !options->requirements.reuse_hash_partitioning) return sort;
        const auto reuse = c::NodeFactory<e::reuse::ReuseExchangeAndSubquery>::make(
            access, options->exchange_reuse, options->subquery_reuse, true);
        const auto candidate = reuse->reuse_native_join_subplans(sort->with_new_children({grouped}));
        return e::exchange::ValidateRequirements::validate(*candidate) ? candidate : sort;
    }
    e::SparkPlan::Ptr simplify_terminal_distribution(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan,
            bool table_write, const sql::internal::SQLConf *root_preparation, bool allow_local_join = true) const {
        if (::lemo::is_native_projection(plan) || access.cast<const e::CollectLimitExec>(plan)) {
            // These terminal operators have no co-partitioned sibling.
            const auto child = plan->children().front();
            auto rewritten = simplify_terminal_distribution(access, child, table_write, nullptr,
                allow_local_join && !access.cast<const e::CollectLimitExec>(plan) && deterministic(plan));
            return rewritten == child ? plan : plan->with_new_children({rewritten});
        }
        // Explicit source admission authenticates the original QueryExecution
        // even with AQE disabled. Keep its exchanges intact.
        const bool ordinary_read = !table_write && !source_coalesced_aqe();
        if (ordinary_read && access.cast<const e::aggregate::HashAggregateExec>(plan))
            return single_partition_global_aggregate(access, plan, allow_local_join);
        if (ordinary_read && allow_local_join && (access.cast<const e::joins::BroadcastHashJoinExec>(plan) ||
                access.cast<const e::FilterExec>(plan))) return prefer_single_join(access, plan);
        const auto sort = access.cast<const e::SortExec>(plan);
        if (!sort || !sort->global() || sort->test_spill_frequency() > 0) return plan;
        const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(sort->child());
        if (!exchange || exchange->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
                !access.cast<const c::RangePartitioning>(exchange->output_partitioning())) return plan;
        const auto policy = ordinary_read && deterministic(sort) ? FixedInput::ScanOrJoin : FixedInput::Scan;
        if (!single_fixed_partition(access, exchange->child(), policy)) {
            // Do not change intermediate sorts or finite consumers.
            if (policy != FixedInput::ScanOrJoin || !root_preparation || exchange->advisory_partition_size() ||
                    !root_preparation->adaptive_apply_final_stage_shuffle_optimizations() ||
                    !root_preparation->coalesce_shuffle_partitions_enabled()) return plan;
            return simplify_grouped_sort(access, plan, exchange->child());
        }
        // Coalesce(1) certifies SinglePartition in the existing narrow
        // RDD. With one actual split it neither gathers nor repartitions rows.
        auto input = ordinary_read && allow_local_join ? prefer_single_join(access, exchange->child()) : exchange->child();
        if (input == exchange->child() || !input->output_partitioning()->satisfies(*sort->required_child_distribution().front()))
            input = c::NodeFactory<e::CoalesceExec>::make(access, 1, input);
        return sort->with_new_children({input});
    }
    e::SparkPlan::Ptr select_global_ntile(e::PlanningOwnerAccess &access, const e::SparkPlan::Ptr &plan,
            int32_t partitions) const {
        if (partitions<=1 || partitions>4096) return plan;
        if (::lemo::is_native_projection(plan) || access.cast<const e::FilterExec>(plan) ||
                access.cast<const e::CollectLimitExec>(plan)) {
            const auto child=plan->children().front();
            const auto rewritten=select_global_ntile(access,child,partitions);
            return rewritten==child?plan:plan->with_new_children({rewritten});
        }
        const auto window=access.cast<const e::window::WindowExec>(plan);
        if (!window || window->uses_global_ntile_phases() || NativeWindowBinding::global_ntile_counts(*window).empty())
            return plan;
        const auto ordered=access.cast<const e::SortExec>(window->child());
        const auto gather=ordered && !ordered->global()?
            access.cast<const e::exchange::ShuffleExchangeExec>(ordered->child()):nullptr;
        if (!gather || gather->shuffle_origin()!=e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS ||
                !access.cast<const c::SinglePartition>(gather->output_partitioning()) ||
                access.cast<const c::SinglePartition>(gather->child()->output_partitioning())) return plan;
        // Range sampling can evaluate the input before the final execution.
        // Admit only reproducible fixed scans and their checked row-local/Union chain.
        size_t input_partitions=0;
        const auto unsupported=[&](const e::SparkPlan::Ptr &node) {
            const auto expressions=node->expressions();
            if (std::any_of(expressions.begin(),expressions.end(),[](const auto &expression) {
                return !expression || !expression->deterministic() || expression->throwable();
            })) return true;
            if (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
                    access.cast<const e::UnionExec>(node)) return false;
            const auto scan=access.cast<const e::datasources::v2::BatchScanExec>(node);
            if (!scan || !scan->runtime_filters().empty() || scan->key_grouped_partitioning() ||
                    !access.cast<const NativeQueryTable>(scan->table())) return true;
            const auto splits=scan->input_partitions();
            if (!std::all_of(splits.begin(),splits.end(),[&](const auto &split) {
                return bool(access.cast<const NativeFixedInputPartition>(split));
            })) return true;
            input_partitions=std::min<size_t>(2,input_partitions+splits.size());
            return false;
        };
        if (gather->child()->exists(unsupported) || input_partitions<2) return plan;
        const auto orders=window->order_spec();
        for (const auto &order:orders)
            if (!native_range_type(order->child()->data_type())) return plan;
        const auto range=c::NodeFactory<c::RangePartitioning>::make(access,orders,partitions);
        const auto exchange=c::NodeFactory<e::exchange::ShuffleExchangeExec>::make(access,range,gather->child(),
            e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
        const auto sort=c::NodeFactory<e::SortExec>::make(access,orders,true,exchange);
        const auto result=c::NodeFactory<e::window::WindowExec>::make(access,window->window_expressions(),
            window->partition_spec(),orders,sort,window->require_all_cluster_keys_for_distribution(),true);
        result->copy_tags_from(*window);
        if (const auto link=window->logical_link()) result->set_logical_link(link);
        // Earlier physical preparation may have removed a consumer Sort using
        // Window's inherited ordering. The phase graph deliberately publishes
        // no such guarantee, so retain the ordering promised by the replaced node.
        const auto promised = window->output_ordering();
        if (promised.empty()) return result;
        const auto single = c::NodeFactory<c::SinglePartition>::make(access);
        const auto collected = c::NodeFactory<e::exchange::ShuffleExchangeExec>::make(access,single,result,
            e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS);
        return c::NodeFactory<e::SortExec>::make(access,promised,true,collected);
    }
    e::SparkPlan::Ptr fixed_terminal_plan() const { return e::CurrentAccess::get().local(fixed_terminal_plan_); }
    void next(e::PlanningOwnerAccess &access,const sql::internal::SQLConf &conf,std::optional<PendingRangeInput> &pending,
            std::optional<PendingSubqueryInput> &subquery_pending,std::optional<NativePreparedExchangeJob> &exchanges,
            std::vector<NativePreparedCacheJob> &caches, std::optional<PendingCacheInput> &plain_cache,
            const std::shared_ptr<NativeJobStageIds> &stage_ids,
            physical::PlanIdentity identity,physical::SessionId session,
            const PlanningRequestContext &request, native_rdd_execution_detail::RangeCompilationReuse *range_reuse,
            bool table_write) const {
        auto active=this->session()->activate_query();
        StartupTrace timing("master", "spark_read.prepare_next");
        const bool preparation_available = preparation_aqe_ && stage_ids && conf.adaptive_execution_enabled();
        const bool independent_pruning = preparation_available && conf.dynamic_partition_pruning_enabled() &&
            !conf.exchange_reuse_enabled() && !conf.dynamic_partition_pruning_reuse_broadcast_only();
        if (preparation_available && !adaptive_context_) {
            const auto context = c::NodeFactory<e::adaptive::AdaptiveExecutionContext>::make(
                access, this->session(), query());
            adaptive_context_ = access.member(context);
            if (independent_pruning) {
                const auto rule = c::NodeFactory<PrepareIndependentPruningSubquery>::make(access, context, stage_ids);
                this->session()->bind_adaptive_subquery_preparation(context, rule);
            }
        }
        auto plan=[&] {
            StartupTrace timing("master", "spark_read.executed_plan");
            if (lemo_query_trace_enabled()) {
                c::AttributeSetCacheReadTrace cache_reads(true);
                {
                    StartupTrace optimize_timing("master", "query_execution.optimize");
                    {
                        StartupTrace analysis("master", "query_execution.analysis");
                        (void)query()->analyzed();
                    }
                    StartupTrace optimizer("master", "query_execution.optimizer");
                    (void)query()->optimized_plan();
                }
                log_planning_decision("query_execution", "attribute_set_cache_read", [&](LogRecord &record) {
                    record.field("reads", cache_reads.reads())
                        .field("pin_ns", cache_reads.pin_ns()).field("copy_ns", cache_reads.copy_ns());
                });
                capture_log([&] {
                    for (const auto &[name, summary] : query()->tracker()->top_rules_by_time(5)) {
                        log_planning_decision("query_execution", "planning_rule_summary", [&](LogRecord &record) {
                            record.field("rule", name)
                                .field("time_ns", uint64_t(summary.total_time_ns))
                                .field("invocations", uint64_t(summary.num_invocations))
                                .field("effective_invocations", uint64_t(summary.num_effective_invocations));
                        });
                    }
                });
            }
            if (lemo_query_trace_enabled()) {
                StartupTrace physical("master", "query_execution.physical_plan");
                (void)query()->spark_plan();
            }
            StartupTrace prepare("master", "query_execution.prepare");
            return query()->executed_plan(independent_pruning ? access.local(adaptive_context_) :
                e::adaptive::AdaptiveExecutionContext::Ptr{});
        }();
        if (!controller_) {
            if (auto fixed = fixed_terminal_plan()) {
                plan = fixed;
            } else {
                auto simplified = select_global_ntile(access, simplify_terminal_distribution(
                    access, plan, table_write, preparation_available ? &conf : nullptr), conf.num_shuffle_partitions());
                if (simplified != plan) {
                    fixed_terminal_plan_ = access.member(simplified);
                    plan = simplified;
                }
            }
        }
        const bool preparation_eligible = !controller_ && preparation_available &&
            supports_native_read_preparation_aqe(plan,this->session()->cache_runtime(),conf.adaptive_force_apply());
        if (!controller_) capture_log([&] {
            LogRecord record("master", "native_read", "INFO", "source_preparation_aqe_admission");
            record.field("configured", preparation_aqe_).field("has_job_executor", bool(stage_ids))
                .field("aqe_enabled", conf.adaptive_execution_enabled()).field("eligible", preparation_eligible)
                .field("shuffle_partitions", int64_t(conf.num_shuffle_partitions()))
                .field("default_shuffle_partitions", int64_t(conf.default_num_shuffle_partitions()));
            emit_log(std::clog, std::move(record));
        });
        if (controller_ || preparation_eligible) {
            if (!controller_) {
                const auto services = c::NodeFactory<NativeReadPreparedServices>::make(access,this->session(),query(),plan,backend(),stage_ids);
                prepared_services_ = access.member(services);
                const auto context = access.local(adaptive_context_);
                const auto ids = c::NodeFactory<e::adaptive::QueryStageIdGenerator>::make(access);
                const auto controller = NativeAdaptiveSparkPlanExec::create(access,plan,context,ids,{},services);
                controller_ = access.member(controller);
                controller->enable_result_admission();
                controller->begin_final_plan_update(services->result_handler());
            } else if (!access.local(controller_)->provisional_result_plan() && !access.local(controller_)->provisional_shuffle_plan()) {
                StartupTrace advance("master", "spark_read.advance_adaptive");
                access.local(controller_)->advance_final_plan_update();
            }
            exchanges = access.local(prepared_services_)->take_exchange_graph(access);
            caches = access.local(prepared_services_)->take_cache_jobs(access);
            if (exchanges || !caches.empty()) return;
            const auto controller=access.local(controller_);
            plan=controller->provisional_result_plan();
            if (!plan) {
                plan = controller->provisional_shuffle_plan();
                require_range(bool(plan),"prepared AQE stalled without a source action or admission");
                const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(plan);
                const auto range = exchange ? access.cast<const c::RangePartitioning>(exchange->output_partitioning()) : e::PlanningBorrow<const c::RangePartitioning>{};
                require_range(bool(range),"prepared AQE admission is not a Range Exchange");
                plan = c::NodeFactory<e::SortExec>::make(access,range->ordering(),true,exchange);
            }
        }
        StartupTrace remaining("master", "spark_read.prepare_dependencies");
        plan->bind_rdd_backend(backend());
        // A shared producer can have both finite and complete readers. Prove
        // demand over the prepared Plan DAG before inspecting any finite filter.
        using Demand=std::pair<e::SparkPlan::Ptr,bool>;
        std::set<std::pair<const e::SparkPlan *,bool>> seen_demand;
        std::vector<Demand> demands{{plan,false}};
        for (size_t i=0;i<demands.size();++i) {
            const auto [node,finite]=demands[i];
            if (!seen_demand.emplace(&*node,finite).second) continue;
            const auto limit=access.cast<const e::LimitExec>(node);
            const auto sort=access.cast<const e::SortExec>(node);
            const auto top=access.cast<const e::TakeOrderedAndProjectExec>(node);
            const bool complete=sort || (top && top->limit()>0) ||
                access.cast<const e::aggregate::HashAggregateExec>(node);
            for (const auto &child:node->children())
                demands.emplace_back(child,(limit && limit->limit()>=0) || (finite && !complete));
        }
        using Sort = e::PlanningBorrow<const e::SortExec>;
        const auto partitioned_join_input = [&](e::SparkPlan::Ptr input,bool navigation=false) {
            while (::lemo::is_native_projection(input) || access.cast<const e::FilterExec>(input) ||
                    access.cast<const e::SortExec>(input) ||
                    (access.cast<const e::exchange::ShuffleExchangeExec>(input) &&
                        access.cast<const c::SinglePartition>(input->output_partitioning()))) {
                if (input->children().size()!=1) return false;
                input=input->children().front();
            }
            if (!(access.cast<const e::joins::ShuffledHashJoinExec>(input) ||
                    access.cast<const e::joins::SortMergeJoinExec>(input) ||
                    access.cast<const e::joins::BroadcastHashJoinExec>(input) ||
                    access.cast<const e::joins::BroadcastNestedLoopJoinExec>(input))) return false;
            if (navigation) {
                const auto join=access.cast<const e::joins::BaseJoinExec>(input);
                if (join && access.cast<const c::LeftOuter>(join->join_type())) {
                    // Enforcement can repartition the preserved logical left
                    // side. Use its row-bearing input before that enforcement.
                    input=join->left();
                    while (true) {
                        const auto exchange=access.cast<const e::exchange::ShuffleExchangeExec>(input);
                        if (!(::lemo::is_native_projection(input) || access.cast<const e::FilterExec>(input) ||
                                access.cast<const e::SortExec>(input) || (exchange &&
                                    exchange->shuffle_origin()==e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS))) break;
                        if (input->children().size()!=1) return false;
                        input=input->children().front();
                    }
                }
            }
            const auto rows=access.cast<const NativeBatchPlanningRDD>(input->execute());
            return rows && rows->get_num_partitions()>1;
        };
        const auto prepare_node = [&](const e::SparkPlan::Ptr &node, const Sort &enclosing, bool finite) {
            if (const auto filter=access.cast<const e::FilterExec>(node);
                    finite && filter && !seen_demand.count({&*node,false}) && filter->condition()->throwable() &&
                    partitioned_join_input(filter->child()))
                throw ClusterQueryError("0A000","finite filter would gather input rows into one task");
            if (const auto window = access.cast<const e::window::WindowExec>(node);
                    window && window->partition_spec().empty()) {
                bool runtime_ntile = false;
                bool fallible_navigation = false;
                for (const auto &named : window->window_expressions()) {
                    const auto alias = access.cast<const c::Alias>(named);
                    const auto call = alias ? access.cast<const c::WindowExpression>(alias->child()) : nullptr;
                    const auto tile = call ? access.cast<const c::NTile>(call->window_function()) : nullptr;
                    runtime_ntile |= tile && tile->definition() && tile->definition()->uses_runtime_buckets();
                    const auto navigation=call?access.cast<const c::BoundValueWindow>(call->window_function()):nullptr;
                    if (navigation && (navigation->function_name()=="lag" || navigation->function_name()=="lead")) {
                        const auto arguments=navigation->children();
                        fallible_navigation |= arguments.size()>1 && arguments[1]->throwable();
                    }
                }
                if (fallible_navigation && partitioned_join_input(window->child(),true))
                    throw ClusterQueryError("0A000",finite ? "finite consumption would gather input rows into one task" :
                        "complete window would gather input rows into one task");
                if (finite && runtime_ntile) {
                    auto input = access.cast<const NativeBatchPlanningRDD>(window->child()->execute());
                    while (input) {
                        if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(input))
                            input = narrow->parent();
                        else if (const auto earlier = access.cast<const NativeWindowPlanningRDD>(input))
                            input = earlier->parent();
                        else break;
                    }
                    const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(input);
                    if (shuffle && access.cast<const c::SinglePartition>(shuffle->routing_partitioning())) {
                        int raw_partitions = 0;
                        std::vector<NativeBatchPlanningRDD::Ptr> producers{shuffle->parent()};
                        while (!producers.empty() && raw_partitions < 2) {
                            auto producer = producers.back();
                            producers.pop_back();
                            if (const auto united = access.cast<const NativeUnionPlanningRDD>(producer)) {
                                const auto parents = united->parents();
                                producers.insert(producers.end(), parents.begin(), parents.end());
                            } else if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(producer)) {
                                const auto region = narrow->region();
                                if (::lemo::is_native_projection(region) || access.cast<const e::FilterExec>(region) ||
                                        access.cast<const e::SortExec>(region))
                                    producers.push_back(narrow->parent());
                            } else {
                                const auto source = access.cast<const NativeDataSourcePlanningRDD>(producer);
                                const auto fixed = source ? source->input() : nullptr;
                                if (fixed) {
                                    const auto domain = fixed->read_domain();
                                    const auto &statistics = fixed->definition().file_statistics;
                                    // A fixed empty input still has an executable scan partition.
                                    // Count only potentially row-bearing inputs for this Gather guard.
                                    if (domain.empty || (!domain.ranges.empty() &&
                                            std::all_of(domain.ranges.begin(), domain.ranges.end(), [&](const auto &range) {
                                                const auto found = statistics.find(range.location);
                                                return found != statistics.end() && found->second.rows_known &&
                                                    found->second.rows == 0;
                                            }))) continue;
                                }
                                if (source || access.cast<const NativeJoinPlanningRDD>(producer) ||
                                        access.cast<const NativeBroadcastJoinPlanningRDD>(producer) ||
                                        access.cast<const NativeCartesianPlanningRDD>(producer))
                                    raw_partitions += std::min(2, producer->get_num_partitions());
                            }
                        }
                        if (raw_partitions > 1)
                            throw ClusterQueryError("0A000", "finite consumption would gather input rows for runtime NTILE");
                    }
                }
            }
            if (const auto scan = access.cast<const e::columnar::InMemoryTableScanExec>(node);
                    scan && !scan->is_materialized() && scan->relation()->cache_builder()->uses_disk_fill()) {
                plain_cache.emplace();
                if (!stage_ids) return true;
                const auto rdd = scan->base_cache_rdd();
                auto generation = scan->relation()->cache_builder()->runtime()->disk_generation(rdd);
                if (!generation) return true;
                std::vector<int32_t> partitions;
                for (const auto &partition : *rdd->core()->partitions())
                    partitions.push_back(partition->index());
                plain_cache->query.emplace(lower_native_cache_fill(scan,rdd,partitions,conf,
                    {physical::PlanId(native_physical::compilation_identity()),0},
                    physical::SessionId(native_physical::compilation_identity()),stage_ids.get()));
                plain_cache->generation = std::move(generation);
                plain_cache->rdd = access.export_root(rdd);
                return true;
            }
            if(const auto subquery=access.cast<const e::CollectedSubqueryExec>(node);subquery && !backend()->subquery_ready(subquery)) {
                backend()->prepare_subquery(subquery);
                e::SparkPlan::Ptr child=subquery->child();
                const auto adaptive = access.cast<const NativeAdaptiveSparkPlanExec>(child);
                NativeReadPreparedServices::Ptr services;
                if (adaptive) {
                    services = access.cast<const NativeReadPreparedServices>(adaptive->preparation_services());
                    require_range(services && stage_ids && adaptive_context_ &&
                        adaptive->context() == access.local(adaptive_context_) && !subquery->max_num_rows(),
                        "adaptive subquery requires its parent Context and an unbounded prepared Result");
                    if (!subquery_controller_) {
                        subquery_controller_ = access.member(adaptive);
                        adaptive->enable_result_admission();
                        adaptive->begin_final_plan_update(services->result_handler());
                    } else {
                        require_range(access.local(subquery_controller_) == adaptive,
                            "adaptive subquery preparation changed its pending controller");
                        if (!adaptive->provisional_result_plan() && !adaptive->provisional_shuffle_plan())
                            adaptive->advance_final_plan_update();
                    }
                    require_range(!adaptive->provisional_shuffle_plan(),
                        "adaptive pruning subquery does not support Range Exchange admission");
                    exchanges = services->take_exchange_graph(access);
                    caches = services->take_cache_jobs(access);
                    if (exchanges || !caches.empty()) return true;
                    child = adaptive->provisional_result_plan();
                    require_range(bool(child), "adaptive subquery did not select a Result plan");
                } else if (const auto maximum = subquery->max_num_rows()) {
                    child = c::NodeFactory<e::CollectLimitExec>::make(access,*maximum,child,0);
                }
                child->bind_rdd_backend(backend());
                const auto rdd=access.cast<const NativeBatchPlanningRDD>(child->execute());
                require_range(bool(rdd),"subquery preparation requires its actual native child RDD");
                auto sql_rdd=c::NodeFactory<e::SQLPlanningRDD>::make(access,rdd,conf);
                const auto output=subquery->output();
                const bool scalar_hugeint=subquery->max_num_rows()==2 && output.size()==1 &&
                    output.front()->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT);
                auto lowered = [&] {
                    StartupTrace timing("master", "spark_read.lower_subquery");
                    return lower_native_rdd_execution(sql_rdd,identity,session,{},access.dispatcher(),nullptr,{},stage_ids.get(),nullptr,&request,
                        scalar_hugeint ? NativeRDDResultPurpose::BoundedScalarHugeint : NativeRDDResultPurpose::Public);
                }();
                lowered.query.subquery_preparation=NativeSubqueryPreparationBuilder::capture(lowered,subquery,rdd);
                if (adaptive) {
                    auto native = std::make_shared<NativeJobCompilation>(*lowered.query.native_job);
                    native->source_plan_selected = true;
                    lowered.query.native_job = std::move(native);
                }
                lowered.query.result_action_factory = adaptive ?
                    make_native_prepared_result_action(access,adaptive,services,this->session(),rdd->region(),lowered,request) :
                    make_native_result_action_factory(access,lowered,sql_rdd,this->session(),request);
                const auto layout=prepare_native_rdd_output_layout(rdd);
                duckdb::vector<duckdb::LogicalType> types;
                for(const auto &attribute:subquery->output())types.push_back(attribute->data_type());
                // As for Range sampling, validate the preparation input first.
                // Render the parent and its subqueries while the owner is active.
                if (!stage_ids) throw SubqueryPreparationRequired(plan->tree_string());
                std::get<8>(fields_.get<0>())=access.member(subquery);
                std::get<9>(fields_.get<0>())=access.member(rdd);
                subquery_pending.emplace(PendingSubqueryInput{std::move(lowered.query),std::move(types),
                    layout->business_to_storage(),subquery->max_num_rows(),scalar_hugeint});
                return true;
            }
            const auto exchange=access.cast<const e::exchange::ShuffleExchangeExec>(node);
            const auto range=exchange?access.cast<const c::RangePartitioning>(exchange->output_partitioning()):e::PlanningBorrow<const c::RangePartitioning>{};
            if(!range || backend()->range_shuffle(exchange))return false;
            require_range(enclosing && enclosing->global() && enclosing->child()==node && range->num_partitions()>0 && range->num_partitions()<=4096,
                "Range preparation supports the actual ordinary global Sort Exchange only");
            auto parent=access.cast<const NativeBatchPlanningRDD>(exchange->child()->execute());
            require_range(bool(parent),"Range preparation requires its actual native child RDD");
            if (controller_ && !table_write && conf.adaptive_apply_final_stage_shuffle_optimizations() &&
                    conf.coalesce_shuffle_partitions_enabled() && parent->get_num_partitions() == 1 &&
                    exchange->shuffle_origin() == e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS &&
                    !exchange->advisory_partition_size() && deterministic(enclosing) &&
                    single_complete_hash_read(access, exchange->child()) &&
                    access.local(controller_)->try_admit_single_partition_sort(exchange)) return false;
            auto source=parent;
            bool legacy=true;
            while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(source)) {
                if(!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region())) {
                    legacy=false;break;
                }
                for(const auto &expression:narrow->region()->expressions())
                    if(!expression || !expression->deterministic())legacy=false;
                source=narrow->parent();
            }
            const auto fixed_source = access.cast<const NativeDataSourcePlanningRDD>(source);
            legacy=legacy && (bool(find_native_partition_input(*parent)) ||
                (fixed_source && !fixed_source->cache_generation()));
            auto sql_rdd=c::NodeFactory<e::SQLPlanningRDD>::make(access,parent,conf);
            NativeJobCaptures captures;
            auto lowered = [&] {
                StartupTrace timing("master", "spark_read.lower_range_preparation");
                if (!range_reuse) {
                    if (const auto services = active_preparation_services()) range_reuse = &services->compilation_reuse();
                }
                return lower_native_rdd_execution(sql_rdd, identity, session, {}, access.dispatcher(), &captures,
                    {}, stage_ids.get(), range_reuse, &request, NativeRDDResultPurpose::RangeSampling);
            }();
            const bool general=!legacy || lowered.query.stages.size()!=1 || !lowered.query.stages.front().native_variants.empty();
            auto compile=parent->services()->open_compile_session();require_range(bool(compile),"Range sample key compile session unavailable");
            const auto layout=prepare_native_rdd_output_layout(parent);
            auto binding=c::NodeFactory<NativeSortBinding>::make(access,compile->connection(),enclosing,layout);
            std::vector<NativeTopNKey> keys;
            const auto orders=binding->orders();
            for(size_t i=0;i<orders.size();++i) {
                const auto ordinal=binding->input_ordinals().at(i);
                require_range(ordinal && *ordinal<layout->business_to_storage().size(),"Range sampling requires direct actual ordering slots");
                require_range(native_range_type(layout->business_attributes().at(*ordinal)->data_type()),
                    "Range sampling requires the qualified direct scalar Sort key domain");
                keys.push_back({layout->business_to_storage().at(*ordinal),!orders[i]->direction().is_ascending(),orders[i]->null_ordering().is_nulls_first()});
            }
            std::get<3>(fields_.get<0>())=access.member(exchange);
            std::get<4>(fields_.get<0>())=access.member(enclosing);
            std::get<5>(fields_.get<0>())=access.member(parent);
            std::vector<NativeFixedInputUris> inputs;
            if(const auto fixed=access.cast<const NativeDataSourcePlanningRDD>(source);fixed && !general) {
                const auto &fragment=*lowered.query.stages.front().native_fragment;
                require_range(fragment.sources.size()==1,"Range preparation requires one fixed source port");
                for(const auto &part:fixed->source_partitions())
                    inputs.push_back(native_fixed_uri_input(*part,fragment.sources.front().port));
            }
            if (!stage_ids) throw RangeSamplingRequired(plan->tree_string());
            pending.emplace(PendingRangeInput{std::move(lowered.query),parent->native_core(),std::move(keys),range->num_partitions(),std::move(inputs),std::move(captures),general});
            return true;
        };
        enum class VisitPhase { Children, Subqueries, Prepare };
        struct VisitStep {
            e::SparkPlan::Ptr node;
            Sort enclosing;
            VisitPhase phase;
            bool finite = false;
            bool may_skip = false;
        };
        std::vector<VisitStep> pending_steps{{plan,{},VisitPhase::Children}};
        while (!pending_steps.empty()) {
            auto step = std::move(pending_steps.back());
            pending_steps.pop_back();
            if (step.phase == VisitPhase::Children) {
                if (const auto reused = access.cast<const e::ReusedSubqueryExec>(step.node)) {
                    const auto child = reused->child();
                    child->bind_rdd_backend(backend());
                    pending_steps.push_back({child,{},VisitPhase::Children,step.finite,step.may_skip});
                    continue;
                }
                pending_steps.push_back({step.node,step.enclosing,VisitPhase::Subqueries,step.finite,step.may_skip});
                const auto sort = access.cast<const e::SortExec>(step.node);
                const auto limit = access.cast<const e::LimitExec>(step.node);
                const auto subquery = access.cast<const e::CollectedSubqueryExec>(step.node);
                const auto top = access.cast<const e::TakeOrderedAndProjectExec>(step.node);
                // A sort, heap Top-N or hash aggregate reads its input to
                // completion before returning a row to a finite consumer.
                const bool blocking = sort || (top && top->limit() > 0) ||
                    bool(access.cast<const e::aggregate::HashAggregateExec>(step.node));
                const bool finite = (limit && limit->limit() >= 0) || (subquery && subquery->max_num_rows()) ||
                    (step.finite && (!blocking || step.may_skip));
                const auto children = step.node->children();
                const bool may_skip = finite && (step.may_skip || children.size() > 1);
                for (size_t i = children.size(); i > 0; --i)
                    pending_steps.push_back({children[i - 1],sort,VisitPhase::Children,finite,may_skip});
            } else if (step.phase == VisitPhase::Subqueries) {
                pending_steps.push_back({step.node,step.enclosing,VisitPhase::Prepare,step.finite,step.may_skip});
                std::vector<e::SparkPlan::Ptr> subqueries;
                for (const auto &expression : step.node->expressions()) {
                    using Subquery = e::PlanningBorrow<const e::ExecSubqueryExpression>;
                    for (const auto &subquery : expression->collect<Subquery>(
                            [&](const c::Expression::Ptr &value) -> std::optional<Subquery> {
                                if (auto sub = access.cast<const e::ExecSubqueryExpression>(value)) return sub;
                                return {};
                            })) {
                        subqueries.push_back(subquery->plan());
                    }
                }
                for (auto it = subqueries.rbegin(); it != subqueries.rend(); ++it)
                    pending_steps.push_back({*it,{},VisitPhase::Children});
            } else if (prepare_node(step.node,step.enclosing,step.finite)) {
                return;
            }
        }
    }
    void complete_subquery(e::PlanningOwnerAccess &access,std::shared_ptr<const NativeLocalRelationData> rows) const {
        auto subquery=access.local(std::get<8>(fields_.get<0>()));
        require_range(bool(subquery) && bool(std::get<9>(fields_.get<0>())),"subquery completion has no actual pending action");
        const auto adaptive = access.local(subquery_controller_);
        if (adaptive)
            require_range(adaptive->is_final_plan(), "adaptive subquery Result action has not finished");
        const auto key_count = rows->row_count();
        backend()->install_subquery_result(subquery,collected_native_subquery_result(std::move(rows)));
        if (adaptive) capture_log([&] {
            LogRecord record("master", "native_read", "INFO", "independent_dpp_keys_published");
            record.field("keys", int64_t(key_count));
            emit_log(std::clog, std::move(record));
        });
        subquery_controller_ = nullptr;
        std::get<8>(fields_.get<0>())=nullptr;std::get<9>(fields_.get<0>())=nullptr;
    }
    void complete(e::PlanningOwnerAccess &access,NativeRangeShuffleFacts facts) const {
        StartupTrace timing("master", "spark_read.range_complete");
        auto exchange=access.local(std::get<3>(fields_.get<0>()));
        auto sort=access.local(std::get<4>(fields_.get<0>()));
        auto parent=access.local(std::get<5>(fields_.get<0>()));
        auto binding=c::NodeFactory<NativeRangeShuffleBinding>::make(access,exchange,sort,parent,std::move(facts));
        backend()->install_range_shuffle(binding);
        std::get<3>(fields_.get<0>())=nullptr;std::get<4>(fields_.get<0>())=nullptr;std::get<5>(fields_.get<0>())=nullptr;
        if (controller_) access.local(controller_)->resolve_shuffle_admission(true);
    }
    NativeAdaptiveSparkPlanExec::NativePtr controller() const { return e::CurrentAccess::get().local(controller_); }
    NativeReadPreparedServices::Ptr prepared_services() const { return e::CurrentAccess::get().local(prepared_services_); }
    NativeReadPreparedServices::Ptr active_preparation_services() const {
        auto access = e::CurrentAccess::get();
        if (const auto adaptive = access.local(subquery_controller_))
            return access.cast<const NativeReadPreparedServices>(adaptive->preparation_services());
        return prepared_services();
    }
    void close_preparation(e::PlanningOwnerAccess &access, std::exception_ptr error) const {
        const auto parent = prepared_services();
        if (const auto active = active_preparation_services(); active && active != parent) {
            try { active->close(access,error); }
            catch (...) { /* Preserve the original failure and still close the parent. */ }
        }
        if (parent) parent->close(access,error);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); visitor->Trace(controller_); visitor->Trace(prepared_services_);
        visitor->Trace(adaptive_context_);
        visitor->Trace(subquery_controller_); visitor->Trace(fixed_terminal_plan_);
    }
private:
    mutable c::PlanningFields<Stored> fields_;
    bool preparation_aqe_;
    mutable cppgc::Member<const e::adaptive::AdaptiveExecutionContext> adaptive_context_;
    mutable cppgc::Member<const NativeAdaptiveSparkPlanExec> controller_;
    mutable cppgc::Member<const NativeAdaptiveSparkPlanExec> subquery_controller_;
    mutable cppgc::Member<const NativeReadPreparedServices> prepared_services_;
    mutable cppgc::Member<const e::SparkPlan> fixed_terminal_plan_;
};
template<class Action> decltype(auto) native_read_errors(Action &&action, const PlanningCheck *cancelled = nullptr) {
    try { return std::forward<Action>(action)(); }
    catch (const Cancelled &) { throw; }
    catch (const duckdb::InterruptException &) {
        // A native checkpoint can throw after the connection getter returned.
        // Only the original query check may classify it as query cancellation.
        if (cancelled) (*cancelled)();
        throw;
    }
    catch (const ClusterQueryError &) { throw; }
    catch (const e::ScalarSubqueryTooManyRows &error) { throw ClusterQueryError(error.sql_state,error.what()); }
    catch (const c::AnalysisException &error) { throw ClusterQueryError(error.sql_state,error.what()); }
    catch (const c::UnsupportedAnalysisPath &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const c::UnsupportedOptimizerPath &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const c::UnsupportedMetadataOperation &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const c::UnsupportedScanPath &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const e::UnsupportedQueryExecutionPath &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const e::UnsupportedNativePreparation &error) { throw ClusterQueryError("0A000",error.what()); }
    catch (const std::invalid_argument &error) { throw ClusterQueryError("0A000",error.what()); }
}

util::CallSite capture_native_stack() {
#if defined(__unix__) || defined(__APPLE__)
    void *frames[64];
    int count;
    {
        StartupTrace timing("master", "call_site.backtrace");
        count = ::backtrace(frames, 64);
    }
    if (count <= 0) throw std::runtime_error("native call-site stack capture failed");
    StartupTrace timing("master", "call_site.symbolize_format");
#if defined(__APPLE__)
    // Apple Libc-1725.40.4 / 1103367a8dc1949a6f77e8f2d1ba16b24e803c7a,
    // gen/backtrace.c and tests/backtrace.c: UUID + __TEXT-relative offset
    // retains symbolication identity without per-frame symbol-table searches.
    // Detailed query trace explicitly requests the original symbol text.
    const bool detailed = lemo_query_trace_enabled();
    image_offset images[64]{};
    if (!detailed) ::backtrace_image_offsets(frames, images, count);
#endif
    std::ostringstream stack;
    std::string first;
    for (int i = 1; i < count; ++i) {
        Dl_info info{};
        std::ostringstream frame;
#if defined(__APPLE__)
        if (!detailed && !::uuid_is_null(images[i].uuid)) {
            uuid_string_t uuid;
            ::uuid_unparse_lower(images[i].uuid, uuid);
            frame << "image_uuid=" << uuid << " image_offset=0x" << std::hex << images[i].offset << ' ';
        } else
#endif
        if (::dladdr(frames[i], &info)) {
            if (info.dli_fname) frame << info.dli_fname << ' ';
            if (info.dli_sname) frame << info.dli_sname << ' ';
        }
        frame << frames[i]; // Actual address remains valid diagnostic evidence without symbols.
        if (first.empty()) first = frame.str();
        stack << frame.str() << '\n';
    }
    if (first.empty()) throw std::runtime_error("native call-site stack contained no caller frame");
    return {std::move(first), stack.str()};
#else
    throw std::runtime_error("native call-site stack capture is unavailable on this platform");
#endif
}
} // namespace
e::PlanningBorrow<const c::CatalogManager> make_bound_native_read_catalog(e::PlanningOwnerAccess &access) { return c::NodeFactory<BoundCatalogManager>::make(access); }
NativeReadAnalysisDiagnostics::Ptr make_native_read_log_diagnostics(e::PlanningOwnerAccess &access) { return c::NodeFactory<LogDiagnostics>::make(access); }
NativeSparkContext::NativeCallSiteCapture native_read_stack_call_site_capture() { return &capture_native_stack; }
namespace {
// Both adapters freeze the same scalar policy and trace the resulting splits.
// Only NativeFixedSplitProvider runs on the planning heap.
using ReadSplitPolicy = std::tuple<bool, bool, uint64_t, uint64_t, uint32_t, bool>;

ReadSplitPolicy read_split_policy(const NativePlanningOptions &options, uint32_t partitions) {
    return {options.source_row_group_splitting, options.source_small_file_packing,
        options.source_partition_bytes, options.source_file_open_cost_bytes, partitions,
        options.single_source_partition};
}

std::vector<physical::PhysicalSourcePartition> split_read_source(const ReadSplitPolicy &policy,
        physical::SourcePartitionDomain domain, size_t *before_packing = nullptr) {
    const auto &[split_groups, pack_files, target, cost, parallelism, single] = policy;
    if (single) {
        auto whole = physical::fixed_source_domain_partitions(domain);
        for (size_t i = 1; i < whole.size(); ++i)
            whole.front().slices.insert(whole.front().slices.end(), whole[i].slices.begin(), whole[i].slices.end());
        whole.resize(1);
        physical::validate_source_domain_partitions(domain, whole);
        if (before_packing) *before_packing = 1;
        return whole;
    }
    auto result = split_groups ? physical::parquet_source_domain_partitions(domain, target) :
        physical::fixed_source_domain_partitions(domain);
    if (before_packing) *before_packing = result.size();
    if (pack_files)
        result = physical::pack_source_domain_partitions(domain, std::move(result), target, cost, parallelism);
    return result;
}

std::vector<physical::PhysicalSourcePartition> plan_read_partitions(const ReadSplitPolicy &policy,
        physical::SourcePartitionDomain domain) {
    size_t before_packing = 0;
    auto result = split_read_source(policy, domain, &before_packing);
    log_planning_decision("planning", "source_partitions", [&](LogRecord &record) {
        const auto &[split_groups, pack_files, target, cost, parallelism, single] = policy;
        record.field("query_source_row_group_splitting_enabled", split_groups ? "on" : "off")
            .field("query_source_small_file_packing_enabled", pack_files ? "on" : "off")
            .field("query_source_partition_bytes", target)
            .field("query_source_file_open_cost_bytes", cost)
            .field("query_partitions", parallelism)
            .field("single_source_partition", single ? "on" : "off")
            .field("fixed_ranges", domain.ranges.size())
            .field("before_packing", before_packing)
            .field("scan_partitions", result.size());
    });
    return result;
}

NativeReadPlanningApplication::Configure native_read_partition_configuration(
    uint32_t partitions, const NativePlanningOptions &native_options, bool exchange_reuse_enabled) {
    const auto count = static_cast<int32_t>(partitions);
    const auto policy = read_split_policy(native_options, partitions);
    const auto strategy = native_options.join_strategy;
    const auto row_cap = native_options.non_equi_broadcast_max_rows;
    const auto states = native_options.state_aggregates;
    const auto reuse_hash = native_options.reuse_hash_partitioning;
    const bool disable_topn = native_options.optimizer.disabled(NativeOptimizerRule::DistributedTopN);
    return [disable_topn, count, policy, exchange_reuse_enabled, strategy, row_cap, states, reuse_hash](execution::PlanningOwnerAccess &access) {
        NativeReadPlanningConfiguration configuration;
        configuration.source_single_hash_aqe = true;
        configuration.source_preparation_aqe = true;
        auto &options = configuration.session;
        switch (strategy) {
            case JoinStrategy::Auto: options.planner.join_selection.requested_strategy = e::RequestedJoinStrategy::Auto; break;
            case JoinStrategy::Shuffle: options.planner.join_selection.requested_strategy = e::RequestedJoinStrategy::Shuffle; break;
            case JoinStrategy::BroadcastRight: options.planner.join_selection.requested_strategy = e::RequestedJoinStrategy::BroadcastRight; break;
            default: throw std::invalid_argument("unknown requested Join strategy");
        }
        options.planner.join_selection.non_equi_broadcast_max_rows = row_cap;
        options.planner.state_aggregates = states;
        if (disable_topn) options.planner.top_k_sort_fallback_threshold = 0;
        options.preparations.requirements.reuse_hash_partitioning = reuse_hash;
        // This query's explicit native partition budget also
        // supplies the Session-owned Range/LocalTable leaf policy.
        options.planner.leaf_node_default_parallelism = count;
        options.planner.join_selection.join_selection.num_shuffle_partitions = count;
        options.preparations.requirements.num_shuffle_partitions = count;
        options.preparations.requirements.default_num_shuffle_partitions = count;
        options.preparations.adaptive_execution = false;
        options.preparations.exchange_reuse = exchange_reuse_enabled;
        options.preparations.subquery_reuse = true;
        configuration.split = NativeFixedSplitProvider::make(access, policy,
            +[](execution::PlanningOwnerAccess &, const ReadSplitPolicy &captures,
                    physical::SourcePartitionDomain domain) {
                return plan_read_partitions(captures, domain);
            });
        return configuration;
    };
}

} // namespace

bool NativeReadPlanningApplication::fragment_policy_allows(uint32_t partitions,
        const NativePlanningOptions &options, const PartitionFileSelectors &selectors) const {
    if (!valid_query_partitions(partitions)) throw std::invalid_argument(query_partitions_error);
    return !has_shared_planning_owner() && !options.single_source_partition && !options.source_layout &&
        selectors.empty() && options.partition_files.empty() &&
        !options.optimizer.disabled(NativeOptimizerRule::FilterPushdown) &&
        !options.optimizer.disabled(NativeOptimizerRule::UnusedColumns);
}

bool NativeReadPlanningApplication::fragment_rules_allow(const NativeQuery &query, uint32_t partitions,
        const NativePlanningOptions &options, const PartitionFileSelectors &selectors) const {
    if (!fragment_policy_allows(partitions, options, selectors)) return false;
    const bool shared_join = !query.native_blocks.empty() && query.native_blocks.front().materialized &&
        query.native_blocks.back().kind == NativeQueryKind::Select;
    if (shared_join && !options.allows_shared_join()) return false;
    return !query.relational || query.relational->relations.size() != 2 ||
        !options.optimizer.disabled(NativeOptimizerRule::JoinOrder);
}

bool NativeReadPlanningApplication::is_fragment_candidate(const NativeQuery &query,
        const TableCatalog &fixed, uint32_t partitions, const NativePlanningOptions &options,
        const PartitionFileSelectors &selectors) const {
    return fragment_rules_allow(query, partitions, options, selectors) &&
        native_query_detail::has_fragment_inputs(native_query_detail::CheckedRead(query), fixed);
}

std::optional<CompiledQuery> NativeReadPlanningApplication::try_compile_scoped_fragment(
        const native_query_detail::CheckedRead &checked,
        const TableCatalog &fixed, uint32_t partitions, const NativePlanningOptions &options,
        const PartitionFileSelectors &selectors, const PlanningCheck &check) const {
    return native_read_errors([&]() -> std::optional<CompiledQuery> {
        check();
        if (!fragment_rules_allow(checked.query(), partitions, options, selectors) ||
            !native_query_detail::has_fragment_inputs(checked, fixed)) return std::nullopt;
        return compile_fragment_candidate(checked, fixed, partitions, check, false, options);
    }, &check);
}

physical::SourceDomainSplitProvider native_preparation_detail::fragment_split_provider(
        const NativePlanningOptions &options, uint32_t partitions) {
    return [policy = read_split_policy(options, partitions)](physical::SourcePartitionDomain domain) {
        return plan_read_partitions(policy, domain);
    };
}

namespace {
int64_t initial_broadcast_threshold(const NativePlanningOptions &options) {
    // SQLConf parses the unsigned magnitude via a signed long. INT64_MIN
    // has no representable magnitude but still means "disable broadcast".
    const auto threshold = options.auto_broadcast_threshold_bytes;
    return options.auto_broadcast && threshold != std::numeric_limits<int64_t>::min()
        ? threshold : int64_t(-1);
}
}

native_query_detail::CheckedRead native_preparation_detail::check_read_request(
        const NativeQuery &query, uint32_t partitions,
        const NativePlanningOptions &options, bool exchange_reuse_enabled) {
    if (options.source_layout)
        throw ClusterQueryError("0A000", "Spark read planning does not accept a source layout callback");
    const native_query_detail::CheckedRead checked(query);
    if (!valid_query_partitions(partitions))
        throw std::invalid_argument(query_partitions_error);
    trace_read_policy(options, exchange_reuse_enabled);
    return checked;
}

void native_preparation_detail::trace_read_policy(const NativePlanningOptions &options, bool exchange_reuse_enabled) {
    using Rule = NativeOptimizerRule;
    log_planning_decision("planning", "cbo_policy", [&](LogRecord &record) {
        const bool reorder_allowed = !options.optimizer.disabled(Rule::JoinOrder);
        record.field("cbo_enabled", options.optimizer.cbo_enabled ? "on" : "off")
            .field("cbo_join_reorder_enabled", options.optimizer.cbo_join_reorder_enabled ? "on" : "off")
            .field("join_order", reorder_allowed ? "on" : "off")
            .field("dp_threshold", uint64_t(sql::internal::SQLConfModule::get().join_reorder_dp_threshold->default_value().value()));
    });
    log_planning_decision("planning", "limit_candidates", [&](LogRecord &record) {
        record.field("window_group_limit", !options.optimizer.disabled(Rule::WindowGroupLimit) ? "on" : "off")
            .field("distributed_topn", !options.optimizer.disabled(Rule::DistributedTopN) ? "on" : "off");
    });
    log_planning_decision("planning", "physical_policy", [&](LogRecord &record) {
        const char *strategy = "unknown";
        switch (options.join_strategy) {
            case JoinStrategy::Auto: strategy = "auto"; break;
            case JoinStrategy::Shuffle: strategy = "shuffle"; break;
            case JoinStrategy::BroadcastRight: strategy = "broadcast-right"; break;
        }
        record.field("query_join_strategy", strategy)
            .field("query_auto_broadcast_enabled", options.auto_broadcast ? "on" : "off")
            .field("query_broadcast_threshold_bytes", std::to_string(options.auto_broadcast_threshold_bytes))
            .field("initial_threshold_bytes", std::to_string(initial_broadcast_threshold(options)))
            .field("query_non_equi_broadcast_max_rows", options.non_equi_broadcast_max_rows)
            .field("query_exchange_reuse_enabled", exchange_reuse_enabled ? "on" : "off")
            .field("query_hash_partition_reuse_enabled", options.reuse_hash_partitioning ? "on" : "off")
            .field("query_state_aggregates_enabled", options.state_aggregates ? "on" : "off");
    });
}

NativeReadQueryPreparation prepare_native_read_query(
    const NativeQuery &query, uint32_t partitions, const NativePlanningOptions &options,
    bool aqe_enabled, bool coalesce_enabled, bool exchange_reuse_enabled, bool dpp_reuse_broadcast_only) {
    native_preparation_detail::check_read_request(query, partitions, options, exchange_reuse_enabled);
    return native_preparation_detail::prepare_standard_read(partitions, options, aqe_enabled,
        coalesce_enabled, exchange_reuse_enabled, dpp_reuse_broadcast_only);
}

NativeReadQueryPreparation native_preparation_detail::prepare_standard_read(
        uint32_t partitions, const NativePlanningOptions &options, bool aqe_enabled,
        bool coalesce_enabled, bool exchange_reuse_enabled, bool dpp_reuse_broadcast_only) {
    StartupTrace timing("master", "query.prepare_native_read");
    auto conf = sql::internal::SQLConf::create_native_safe();
    if (options.optimizer.cbo_enabled) conf->set_conf_string("spark.sql.cbo.enabled", "true");
    if (options.optimizer.cbo_join_reorder_enabled) conf->set_conf_string("spark.sql.cbo.joinReorder.enabled", "true");
    // Exclude optional rules across every batch of this query only.
    using Rule = NativeOptimizerRule;
    auto excluded = conf->optimizer_excluded_rules().value_or("");
    const auto exclude = [&](Rule rule, const char *name) {
        if (!options.optimizer.disabled(rule)) return;
        if (!excluded.empty()) excluded += ',';
        excluded += "org.apache.spark.sql.catalyst.optimizer.";
        excluded += name;
    };
    exclude(Rule::FilterPushdown, "PushDownPredicates");
    exclude(Rule::UnusedColumns, "ColumnPruning");
    exclude(Rule::JoinOrder, "ReorderJoin");
    exclude(Rule::JoinOrder, "CostBasedJoinReorder");
    exclude(Rule::WindowGroupLimit, "InferWindowGroupLimit");
    if (options.optimizer.disabled(Rule::MergeCountBranches)) {
        if (!excluded.empty()) excluded += ',';
        excluded += MergeCountBranches::name;
    }
    if (options.optimizer.disabled(Rule::MergeCTEAggregates)) {
        if (!excluded.empty()) excluded += ',';
        excluded += MergeCTEAggregates::name;
    }
    if (!excluded.empty()) conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
    // The CLI's initial broadcast policy is independent of adaptive broadcast.
    // Freeze the existing runtime fallback before changing the initial threshold.
    const auto adaptive_broadcast = conf->adaptive_auto_broadcast_join_threshold()
        .value_or(conf->auto_broadcast_join_threshold());
    conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold",
        std::to_string(options.adaptive_broadcast ? adaptive_broadcast : int64_t(-1)));
    conf->set_conf_string("spark.sql.adaptive.skewJoin.enabled", options.adaptive_skew ? "true" : "false");
    conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", std::to_string(initial_broadcast_threshold(options)));
    // Initial requirements and AQE share the frozen query partition budget.
    conf->set_conf_string("spark.sql.shuffle.partitions", std::to_string(partitions));
    conf->set_conf_string("spark.sql.adaptive.enabled", aqe_enabled ? "true" : "false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", coalesce_enabled ? "true" : "false");
    conf->set_conf_string("spark.sql.exchange.reuse", exchange_reuse_enabled ? "true" : "false");
    conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly",
        dpp_reuse_broadcast_only ? "true" : "false");
    return {std::move(conf), native_read_partition_configuration(partitions, options, exchange_reuse_enabled),
        physical::PlanIdentity{physical::PlanId(native_physical::compilation_identity()), 0},
        physical::SessionId{native_physical::compilation_identity()}};
}

NativeReadPlanningApplication::NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime> runtime,
        std::shared_ptr<NativeSparkContext> context)
    : runtime_(require_owner(std::move(runtime), "NativePlanningRuntime")),
      context_(require_owner(std::move(context), "application NativeSparkContext")),
      planning_services_(NativePlanningServicesAttachment::create_runtime(runtime_, context_)),
      reader_pool_(std::make_shared<native_preparation_detail::ResultReaderPool>()) {}
NativeReadPlanningApplication::NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime> runtime,
        std::shared_ptr<NativeSparkContext> context, std::shared_ptr<e::PlanningHeapHost> host, NativeReadPlanningRoots roots)
    : planning_heap_(require_owner(std::move(host), "application planning heap")),
      runtime_(require_owner(std::move(runtime), "NativePlanningRuntime")),
      context_(require_owner(std::move(context), "application NativeSparkContext")),
      planning_services_(NativePlanningServicesAttachment::create_runtime(runtime_, context_)), roots_(std::move(roots)),
      reader_pool_(std::make_shared<native_preparation_detail::ResultReaderPool>()) {
    if (!roots_.catalog || !roots_.hints || !roots_.experimental || !roots_.diagnostics)
        throw std::invalid_argument("native read planning requires all actual collaborator roots");
    planning_heap_->invoke([&](e::PlanningOwnerAccess &access) {
        (void)access.borrow(roots_.catalog); (void)access.borrow(roots_.hints);
        (void)access.borrow(roots_.experimental); (void)access.borrow(roots_.diagnostics);
    });
}
NativeReadCompilationResult NativeReadPlanningApplication::compile(const NativeQuery &query, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf> query_conf, Configure configure,
        physical::PlanIdentity identity, physical::SessionId session, const PlanningCheck &check_cancelled,
        const std::optional<StorageSchema> &storage_output_schema, PlanningJobExecutor *jobs, bool table_write, bool bypass_cache) const {

    const auto checked = native_read_errors([&] {
        // Match scoped admission before walking the request. The planning
        // scope checks again if cancellation arrived during validation.
        if (check_cancelled) check_cancelled();
        return native_query_detail::CheckedRead(query);
    }, &check_cancelled);
    return compile_with_recipe(checked, std::move(fixed), std::move(query_conf), std::move(configure),
        identity, session, check_cancelled, storage_output_schema, jobs, table_write, bypass_cache, nullptr);
}

CompiledQuery NativeReadPlanningApplication::compile_ndv(const TableDefinition &fixed, size_t ordinal,
        const PlanningCheck &check) const {
    const auto scan = rewrite_files_query(source_binding("ndv_input", fixed));
    NativePlanningOptions options;
    options.runtime = runtime_;
    options.adaptive_coalesce = options.adaptive_broadcast = options.adaptive_skew = false;
    const auto checked = native_preparation_detail::check_read_request(scan, LEMO_QUERY_PARTITIONS_DEFAULT, options, false);
    auto prep = native_preparation_detail::prepare_standard_read(
        LEMO_QUERY_PARTITIONS_DEFAULT, options, false, false, false, true);
    return compile_with_recipe(checked, {{"ndv_input", fixed}}, std::move(prep.conf), std::move(prep.configure),
        prep.identity, prep.session, check, {}, nullptr, false, true, nullptr, ordinal).query;
}

NativeReadCompilationResult NativeReadPlanningApplication::compile_with_recipe(
        const native_query_detail::CheckedRead &checked, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf> query_conf, Configure configure,
        physical::PlanIdentity identity, physical::SessionId session, const PlanningCheck &check_cancelled,
        const std::optional<StorageSchema> &storage_output_schema, PlanningJobExecutor *jobs, bool table_write, bool bypass_cache,
        const NativeResultRecipe *recipe, std::optional<size_t> ndv_ordinal) const {

    const auto &query = checked.query();
    return native_read_errors([&]() -> NativeReadCompilationResult {
        if (!query_conf || !configure || !check_cancelled || !identity.plan || !session)
            lemo::diagnose_compilation("query.compile.admission",__FILE__,__LINE__,[] {return "configuration/source/identity/cancellation admission";},[] {
                throw std::invalid_argument("native read compilation requires actual configuration, source policy, identities and cancellation check");
            });
        if (table_write && query_conf->adaptive_execution_enabled())
            throw ClusterQueryError("0A000","table-write compilation requires the existing static execution policy");
        NativePlanningCancellationScope native_cancellation(check_cancelled);
        const auto request = [&] {
            StartupTrace timing("master", "spark_read.request_capture");
            return PlanningRequestContext::capture(context_, query_conf);
        }();
        auto trace_parent = current_rpc_trace_parent();
        if (trace_parent.empty()) trace_parent = new_rpc_trace_parent();
        // Spark QueryExecution progresses independently across queries. cppgc
        // still requires one mutator per heap, so isolate that ownership at the
        // compilation boundary rather than serializing all application plans.
        // Declare the host before its roots: roots withdraw before the local
        // facade goes away. Escaping observers/futures retain the same Control.
        const auto planning_heap = [&] {
            StartupTrace timing("master", "spark_read.owner_setup");
            return planning_heap_ ? planning_heap_ : std::make_shared<e::PlanningHeapHost>();
        }();
        NativeReadPlanningRoots query_roots;
        const auto &roots = planning_heap_ ? roots_ : query_roots;
        if (!planning_heap_) {
            StartupTrace timing("master", "spark_read.roots_setup");
            planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                if (!trace_parent.empty()) capture_log([&] {
                    e::heap_detail::observe_current_heap_shutdown(trace_parent, emit_heap_shutdown);
                });
                query_roots.catalog = access.export_root(make_bound_native_read_catalog(access));
                query_roots.hints = access.export_root(access.cast<const c::HintErrorHandler>(c::NodeFactory<BoundReadHintErrorHandler>::make(access)));
                query_roots.experimental = access.export_root(c::NodeFactory<sql::ExperimentalMethods>::make(access));
                query_roots.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
            });
        }
        auto stage_ids = std::make_shared<NativeJobStageIds>();
        native_rdd_execution_detail::RangeCompilationReuse range_reuse;
        auto *reuse = !table_write && jobs && !query_conf->adaptive_execution_enabled() ? &range_reuse : nullptr;
        NativeAdaptiveRevisionDriverDecorator decorate_source_revision;
        std::optional<NativeReadCompilationResult> restored;
        std::string udf_bindings;
        auto construction = planning_heap->export_root([&, fixed=std::move(fixed), configure=std::move(configure)](e::PlanningOwnerAccess &access) mutable {
            return native_read_errors([&] {
                RpcTraceContext trace_scope(trace_parent);
                auto scope=request.activate_captured();
                auto rule_trace = observe_rule_executor_trace();
                StartupTrace timing("master", "spark_read.construct");
                    return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {
                check_cancelled();
                auto configuration=configure(access);
                decorate_source_revision = std::move(configuration.decorate_source_revision);
                auto session_connection = std::make_unique<duckdb::Connection>(runtime_->database());
                configure_native_query_dialect(*session_connection, query);
                auto connection=native_cancellation.create_connection(std::move(session_connection));
                const bool try_restore = recipe && !table_write && !bypass_cache && !planning_heap_ &&
                    !configuration.session.cache_host && !configuration.session.cache_runtime &&
                    !configuration.register_disk_cache && !decorate_source_revision &&
                    configuration.fixed_partition_values.empty();
                // The Session below consumes configuration.session before a
                // recipe miss. Keep only its scan sharing decision here.
                const bool share = configuration.split && configuration.session.preparations.exchange_reuse;
                const auto build_logical = [&] {
                    StartupTrace timing("master", "spark_read.build_logical");
                    auto split = configuration.split;
                    if (!split)
                        split = NativeFixedSplitProvider::make(access, std::tuple<>{},
                            +[](e::PlanningOwnerAccess &, const std::tuple<> &, physical::SourcePartitionDomain domain) {
                                return physical::fixed_source_domain_partitions(domain);
                            });
                    NativeFixedCatalogValue sources(std::move(fixed), std::move(configuration.fixed_costs));
                    return sources.build_query(connection, checked, std::move(split), share,
                        std::move(configuration.fixed_partition_values));
                };
                c::LogicalPlan::Ptr logical;
                if (!try_restore) logical = build_logical();
                check_cancelled();
                auto backend=c::NodeFactory<NativeSparkPlanRDDBackend>::make(access,
                    planning_services_.with_environment(*connection.get(),native_cancellation.cancellation()));
                if (configuration.register_disk_cache && (!planning_heap_ || table_write || bypass_cache))
                    throw ClusterQueryError("0A000","disk cache registration requires a shared planning owner and a read");
                if (!table_write && planning_heap_ && !configuration.session.cache_host)
                    configuration.session.cache_host = make_native_read_cache_host(access,access.borrow(roots.hints));
                const auto cache_policy = !table_write && planning_heap_ && configuration.session.cache_host
                    ? NativeReadCachePolicy::SharedRegistry : NativeReadCachePolicy::DisabledRegistration;
                if (cache_policy == NativeReadCachePolicy::SharedRegistry && !configuration.session.cache_runtime)
                    configuration.session.cache_runtime = make_native_disk_cache_runtime(access);
                auto native_session=NativeReadSession::create(access,connection,access.borrow(roots.catalog),access.borrow(roots.hints),
                    NativeReadSQLConfAttachment::acquire(query_conf),access.borrow(roots.experimental),backend,
                    access.borrow(roots.diagnostics),cache_policy,std::move(configuration.session));
                if (try_restore) {
                    // Configuration, runtime validation, cancellation and Session
                    // ownership are identical on hits and on fallback.
                    restored = bind_result_recipe(*recipe, access, native_session, context_, request);
                    check_cancelled();
                    if (restored) {
                        log_planning_decision("query_execution", "bound_result_reused", [](LogRecord &) {});
                        return e::PlanningBorrow<const NativeReadConstruction>{};
                    }
                    logical = build_logical();
                    check_cancelled();
                }
                if (ndv_ordinal) logical = build_native_ndv_aggregate(*connection.get(), logical, *ndv_ordinal, true);
                auto execution=native_session->execute_plan(logical);
                if (bypass_cache || table_write) execution=execution->without_cache_substitution();
                validate_native_optimizer_read_plan(*connection.get(), execution->logical(),
                    c::OptimizerReadPhase::Before, {}, &udf_bindings);
                if (configuration.register_disk_cache) {
                    auto active = native_session->activate_query();
                    std::optional<std::string> name;
                    if (!configuration.register_disk_cache->empty()) name = std::move(*configuration.register_disk_cache);
                    native_session->cache_manager()->cache_query(native_session, execution->analyzed(), std::move(name),
                        storage::StorageLevel::disk_only());
                }
                check_cancelled();
                return c::NodeFactory<NativeReadConstruction>::make(access,native_session,execution,backend,
                    configuration.source_coalesced_aqe,configuration.source_single_hash_aqe,configuration.source_preparation_aqe && !table_write);

                    });
                });
        });
        if (restored) {
            check_cancelled();
            return std::move(*restored);
        }
        bool cache_bypassed = bypass_cache || table_write;
        const PlanningCheck check_execution=[&] {
            planning_heap->invoke([&](e::PlanningOwnerAccess &) {
                auto scope=request.activate_captured();
                auto rule_trace = observe_rule_executor_trace();
                    return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {check_cancelled();

                    });
                });
        };
        const auto restart_without_cache = [&] {
            range_reuse.clear();
            check_execution();
            construction = planning_heap->export_root([&](e::PlanningOwnerAccess &access) {
                auto captured = request.activate_captured();
                auto rule_trace = observe_rule_executor_trace();
                return access.borrow(construction)->without_cache_substitution(access);
            });
            cache_bypassed = true;
        };
        for (;;) {
        try {
        for(;;) {
            check_execution();
            std::optional<PendingRangeInput> pending;
            std::optional<PendingSubqueryInput> subquery_pending;
            std::optional<NativePreparedExchangeJob> exchanges;
            std::vector<NativePreparedCacheJob> caches;
            std::optional<PendingCacheInput> plain_cache;
            const auto settle_preparation_failure = [&](e::PlanningOwnerAccess &access, std::exception_ptr error) {
                const auto services = access.borrow(construction)->active_preparation_services();
                if (!services) return;
                c::PlanningFailureHandle failure;
                try { failure = c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,error)); }
                catch (...) { /* Pending owners can still close their original futures. */ }
                if (exchanges) for (auto &exchange : exchanges->owners) if (!exchange.settled) {
                    try {
                        if (failure) exchange.producer.failure(failure);
                        else exchange.producer.close();
                        exchange.settled=true;
                    } catch (...) {}
                    try { access.borrow(exchange.submission)->deliver_ready(); } catch (...) {}
                }
                for (auto &cache : caches) if (!cache.settled) {
                    try { services->failed_cache(access,cache,failure); } catch (...) {}
                }
                access.borrow(construction)->close_preparation(access,error);
            };
            planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                native_read_errors([&] {
                    RpcTraceContext trace_scope(trace_parent);
                    auto scope=request.activate_captured();
                    auto rule_trace = observe_rule_executor_trace();
                    return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {
                        try {
                            access.borrow(construction)->next(access,*query_conf,pending,subquery_pending,exchanges,caches,plain_cache,
                                jobs?stage_ids:nullptr,identity,session,request,reuse,table_write);
                        } catch (...) {
                            try { settle_preparation_failure(access,std::current_exception()); } catch (...) {}
                            throw;
                        }

                    });
                });
            });
            if (plain_cache) {
                check_execution();
                bool accepted = false;
                bool published = false;
                try {
                    if (plain_cache->query) {
                        auto active = request.activate_captured();
                        auto rule_trace = observe_rule_executor_trace();
                        published = jobs->run_cache_fill(std::move(*plain_cache->query), *plain_cache->generation);
                        if (published) {
                            check_execution();
                            accepted = planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                                auto captured = request.activate_captured();
                                auto rule_trace = observe_rule_executor_trace();
                                const auto state = access.borrow(construction);
                                auto session_scope = state->session()->activate_query();
                                return state->session()->cache_runtime()->disk_fill_completed(
                                    access.borrow(plain_cache->rdd), *plain_cache->generation);
                            });
                        }
                    }
                } catch (...) {
                    if (published && !accepted) {
                        try { (void)plain_cache->generation->release(); } catch (...) {}
                    }
                    try { throw; }
                    catch (const CachePartitionUnavailable &) {
                        if (cache_bypassed) throw;
                        stage_ids = std::make_shared<NativeJobStageIds>();
                        restart_without_cache();
                        continue;
                    }
                }
                if (accepted) continue;
                if (published) {
                    try { (void)plain_cache->generation->release(); } catch (...) {}
                }
                if (cache_bypassed)
                    throw ClusterQueryError("0A000","cache preparation declined after cache bypass");
                restart_without_cache();
                continue;
            }
            if (exchanges || !caches.empty()) {
                bool cache_declined = false;
                try {
                    if (std::any_of(caches.begin(),caches.end(),[](const auto &cache) { return !cache.query; })) {
                        cache_declined = true;
                        throw ClusterQueryError("0A000","cache preparation has no current Worker-backed generation");
                    }
                    if (exchanges) {
                        auto &exchange = *exchanges;
                        check_execution();
                        auto captured=request.activate_captured();
                        auto rule_trace = observe_rule_executor_trace();
                        const auto receipt=jobs->run_exchanges(std::move(exchange.query),exchange.targets);
                        check_execution();
                        planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                            auto captured=request.activate_captured();
                            auto rule_trace = observe_rule_executor_trace();
                            access.borrow(construction)->active_preparation_services()->completed(access,exchange,receipt);
                        });
                    }
                    for (auto &cache : caches) {
                        check_execution();
                        auto captured=request.activate_captured();
                        auto rule_trace = observe_rule_executor_trace();
                        cache.published = jobs->run_cache_fill(std::move(*cache.query),*cache.generation);
                        check_execution();
                        const bool accepted = cache.published && planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                            auto captured=request.activate_captured();
                            auto rule_trace = observe_rule_executor_trace();
                            return access.borrow(construction)->active_preparation_services()->completed_cache(access,cache);
                        });
                        if (!accepted) {
                            cache_declined = true;
                            throw ClusterQueryError("0A000","cache preparation did not publish its complete generation");
                        }
                    }
                } catch (...) {
                    const auto error=std::current_exception();
                    try { std::rethrow_exception(error); }
                    catch (const CachePartitionUnavailable &) {
                        stage_ids = std::make_shared<NativeJobStageIds>();
                        cache_declined = true;
                    } catch (...) {}
                    for (auto &cache : caches) if (cache.published && !cache.settled) {
                        try { (void)cache.generation->release(); } catch (...) {}
                    }
                    try {
                        planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                            settle_preparation_failure(access,error);
                        });
                    } catch (...) { /* Preserve the actual preparation/cancellation failure. */ }
                    if (cache_declined && !cache_bypassed) {
                        restart_without_cache();
                        continue;
                    }
                    std::rethrow_exception(error);
                }
                continue;
            }
            if(subquery_pending) {
                try {
                    bool on_owner=false;
                    try { (void)e::CurrentAccess::get();on_owner=true; } catch(const std::logic_error &) {}
                    require_range(!on_owner,"subquery preparation must execute outside the planning owner");
                    auto active=request.activate_captured();
                    auto rule_trace = observe_rule_executor_trace();
                    if (!jobs) throw std::logic_error("pending subquery lost its preparation Job executor");
                    const auto delivered=lemo::diagnose_compilation("preparation.execute",__FILE__,__LINE__,[] {return "subquery preparation Job";},[&] {return jobs->run_job(std::move(subquery_pending->query));});
                    check_execution();
                    auto rows = lemo::diagnose_compilation("preparation.result.read", __FILE__, __LINE__,
                        [] { return "subquery result"; }, [&] {
                            return read_subquery_preparation(delivered, *subquery_pending, runtime_,
                                check_execution, *reader_pool_, check_cancelled);
                        });
                    planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                        auto scope=request.activate_captured();
                        auto rule_trace = observe_rule_executor_trace();
                        return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {
                        access.borrow(construction)->complete_subquery(access,std::move(rows));

                        });
                    });
                } catch (...) {
                    const auto error=std::current_exception();
                    try {
                        planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                            auto scope=request.activate_captured();
                            auto rule_trace = observe_rule_executor_trace();
                            access.borrow(construction)->close_preparation(access,error);
                        });
                    } catch (...) { /* Preserve the original scalar preparation failure. */ }
                    try { std::rethrow_exception(error); }
                    catch (const CachePartitionUnavailable &) {
                        if (cache_bypassed) throw;
                        stage_ids = std::make_shared<NativeJobStageIds>();
                        restart_without_cache();
                        continue;
                    } catch (...) {}
                    std::rethrow_exception(error);
                }
                continue;
            }
            if(!pending)break;
            bool on_owner=false;
            try { (void)e::CurrentAccess::get();on_owner=true; } catch(const std::logic_error &) {}
            require_range(!on_owner,"Range sampling must execute outside the planning owner");
            NativeRangeSamplingInput input(std::move(pending->query),pending->source,std::move(pending->keys),
                query_conf,request,*jobs,check_execution,std::move(pending->inputs),std::move(pending->captures),pending->general,jobs?stage_ids.get():nullptr,
                *reader_pool_,check_cancelled);
            constexpr const char *hint_key="spark.sql.execution.rangeExchange.sampleSizePerPartition";
            const auto hint=lemo::diagnose_compilation("preparation.config",__FILE__,__LINE__,[&] {return std::string("key=")+hint_key;},[&] {return internal::config::ConfigHelpers::to_int(query_conf->get_conf_string(hint_key,std::string("100")).value(),hint_key);});
            std::optional<NativeRangeShuffleFacts> facts;
            try {
                StartupTrace timing("master", "spark_read.range_partitioning");
                facts.emplace(lemo::diagnose_compilation("preparation.range",__FILE__,__LINE__,
                    [&] {return "requested_partitions="+std::to_string(pending->requested);},
                    [&] {return NativeRangeShuffleFacts(rdd::RangePartitioner<std::string>(pending->requested,input,true,hint));}));
            } catch (const CachePartitionUnavailable &) {
                if (cache_bypassed) throw;
                stage_ids = std::make_shared<NativeJobStageIds>();
                restart_without_cache();
                continue;
            }
            check_execution();
            planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                native_read_errors([&] {
                    RpcTraceContext trace_scope(trace_parent);
                    auto scope=request.activate_captured();
                    auto rule_trace = observe_rule_executor_trace();
                    return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {
                        access.borrow(construction)->complete(access,std::move(*facts));

                    });
                });
            });
        }
        return planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
            return native_read_errors([&] {
                RpcTraceContext trace_scope(trace_parent);
                auto scope=request.activate_captured();
                auto rule_trace = observe_rule_executor_trace();
                    return lemo::diagnose_compilation("query.compile.owner",__FILE__,__LINE__,[] { return "planning owner segment"; },[&] {
                StartupTrace timing("master", "spark_read.finalize");
                auto state=access.borrow(construction);
                auto rdd=[&] {
                    StartupTrace timing("master", "spark_read.to_rdd");
                    NativeRDDCompilationReuseScope compilation_reuse;
                    if (const auto controller=state->controller()) {
                        auto active=state->session()->activate_query();
                        const auto candidate=controller->provisional_result_plan();
                        require_range(bool(candidate),"prepared AQE has no admitted final computation");
                        candidate->bind_rdd_backend(state->backend());
                        const auto source=candidate->execute();
                        return e::PlanningRDD::Ptr(c::NodeFactory<e::SQLPlanningRDD>::make(access,source,*query_conf));
                    }
                    if (const auto fixed = state->fixed_terminal_plan()) {
                        auto active = state->session()->activate_query();
                        fixed->bind_rdd_backend(state->backend());
                        const auto source = fixed->execute();
                        return e::PlanningRDD::Ptr(c::NodeFactory<e::SQLPlanningRDD>::make(access,source,*query_conf));
                    }
                    return state->query()->to_rdd();
                }();
                if (table_write && rdd->core()->get_num_partitions()==0) {
                    // Spark FileFormatWriter/WriteFiles also issue one empty
                    // writer Task for a zero-partition input. Use the existing
                    // typed Coalesce(1), preserving its actual RDD provenance.
                    const auto sql=access.cast<const e::SQLPlanningRDD>(rdd);
                    if(!sql)throw std::logic_error("empty table input lost its actual SQLExecutionRDD");
                    const auto parent=sql->sql_rdd();
                    const auto empty=c::NodeFactory<e::CoalesceExec>::make(access,1,parent->region());
                    auto writer_input=state->backend()->coalesce(empty,parent);
                    rdd=access.cast<const e::PlanningRDD>(c::NodeFactory<e::SQLPlanningRDD>::make(access,writer_input,*query_conf));
                }
                check_cancelled();
                const auto sql_conf = state->session()->sql_conf();
                const bool allow_source_hash = !table_write && !state->controller() && !state->fixed_terminal_plan() &&
                    sql_conf->adaptive_execution_enabled() && state->source_single_hash_aqe();
                using Reuse = native_rdd_execution_detail::RangeCompilationReuse;
                std::shared_ptr<Reuse> source_reuse;
                auto result=[&] {
                    StartupTrace timing("master", "spark_read.lower_execution");
                    auto storage = storage_output_schema;
                    if (storage) {
                        // Bind-time column declarations are layout requests, not
                        // non-NULL proofs for the finalized physical plan. In
                        // particular, mapped Parquet reads may expose NULLs.
                        const auto sql = access.cast<const e::SQLPlanningRDD>(rdd);
                        if (!sql) throw std::logic_error("result layout requires the actual SQLExecutionRDD");
                        const auto root = access.cast<const NativeBatchPlanningRDD>(sql->sql_rdd());
                        if (!root) throw std::logic_error("result layout requires the actual native batch RDD");
                        const auto output = root->region()->output();
                        if (storage->size() != output.size())
                            throw std::invalid_argument("result layout width differs from physical output");
                        for (size_t i = 0; i < output.size(); ++i)
                            (*storage)[i].nullable = (*storage)[i].nullable || output[i]->nullable();
                    }
                    auto *final_reuse = reuse;
                    if (const auto services = state->prepared_services()) {
                        final_reuse = &services->compilation_reuse();
                    }
                    if (final_reuse) final_reuse->finish_preparation();
                    if (final_reuse && final_reuse->empty()) final_reuse = nullptr;
                    if (!final_reuse && allow_source_hash) {
                        source_reuse = std::make_shared<Reuse>(Reuse::Scope::SourceReplan);
                        final_reuse = source_reuse.get();
                    }
                    return lower_native_rdd_execution(rdd,identity,session,storage,access.dispatcher(),
                        nullptr,{},jobs?stage_ids.get():nullptr,final_reuse,&request);
                }();
                result.query.udf_bindings = std::move(udf_bindings);
                if (source_reuse) source_reuse->finish_preparation();
                if (state->controller()) {
                    auto native=std::make_shared<NativeJobCompilation>(*result.query.native_job);
                    native->source_plan_selected=true; result.query.native_job=std::move(native);
                }
                // Admission follows actual lowering-issued Shuffle cuts. Spark's
                // rules decide compatible read groups and profitable replans;
                // native compilation/installation still validates each candidate.
                // The fixed terminal plan has its own prepared RDD. QueryExecution
                // still owns the original plan; probing its to_rdd() here would
                // execute an unprepared Range Exchange that was already removed.
                const bool source_hash = allow_source_hash &&
                    state->session()->supports_source_hash_result_action(result,state->query());
                if (!table_write) result.query.result_action_factory=state->controller() ?
                    make_native_prepared_result_action(access,state->controller(),state->prepared_services(),state->session(),rdd->region(),result,request) :
                    state->source_coalesced_aqe() || source_hash ?
                    state->session()->make_source_hash_result_action(result,state->query(),request,decorate_source_revision,std::move(source_reuse)) :
                    make_native_result_action_factory(access,result,rdd,state->session(),request);
                if (source_hash) capture_log([&] {
                    // Preserve the shared-graph observation without using it
                    // as an admission condition.
                    std::map<uint32_t,std::set<std::pair<uint32_t,uint32_t>>> readers;
                    bool shared = false;
                    for (const auto &stage : result.query.stages)
                        for (const auto &task : stage.tasks)
                            for (const auto &port : task.input_ports)
                                if (port.kind == PartitionReadKind::Shuffle && port.exchange) {
                                    readers[port.exchange].insert({stage.id,port.port});
                                    shared |= readers[port.exchange].size() > 1;
                                }
                    LogRecord record("master", "native_read", "INFO",
                        shared ? "source_shared_hash_aqe_admitted" : "source_hash_aqe_admitted");
                    record.field("query_execution_id", state->query()->id()).field("stages", result.query.stages.size());
                    emit_log(std::clog, std::move(record));
                });
                check_cancelled();return std::move(static_cast<NativeReadCompilationResult &>(result));

                    });
                });
        });
        } catch (const NativeCacheReadMiss &) {
            if (cache_bypassed) throw;
            const auto failure = std::current_exception();
            try {
                planning_heap->invoke([&](e::PlanningOwnerAccess &access) {
                    auto scope = request.activate_captured();
                    auto rule_trace = observe_rule_executor_trace();
                    if (const auto services = access.borrow(construction)->prepared_services())
                        services->close(access,failure);
                });
            } catch (...) { /* Cache miss still requires its original computation. */ }
            restart_without_cache();
        }
        }
    }, &check_cancelled);
}
} // namespace lemo
