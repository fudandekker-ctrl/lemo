#include "lemo/common/startup_trace.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "native_rdd_graph_compiler.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/query/native_job.hpp"
#include <algorithm>

namespace lemo {
class NativeCachePreparationBuilder final {
public:
    static CompiledQuery lower(execution::columnar::InMemoryTableScanLike const &scan,
            execution::PlanningRDD::Ptr rdd, const std::vector<int32_t> &ids, const sql::internal::SQLConf &conf,
            physical::PlanIdentity identity, physical::SessionId session, NativeJobStageIds *stage_ids) {
        if (!rdd || scan.base_cache_rdd() != rdd || !rdd->core())
            throw std::invalid_argument("cache preparation requires its exact baseCacheRDD");
        const auto partitions = rdd->core()->partitions();
        if (!partitions || ids.size() != partitions->size())
            throw std::invalid_argument("cache preparation requires all baseCacheRDD partitions");
        for (size_t index = 0; index < ids.size(); ++index)
            if (ids[index] != partitions->at(index)->index())
                throw std::invalid_argument("cache preparation changed the baseCacheRDD partition order");
        auto access = execution::CurrentAccess::get();
        const auto sql = catalyst::NodeFactory<execution::SQLPlanningRDD>::make(access,rdd,conf);
        auto lowered = [&] {
            StartupTrace timing("master", "spark_read.lower_cache_fill");
            return lower_native_rdd_execution(sql,identity,session,{},access.dispatcher(),nullptr,{},stage_ids);
        }();
        auto &query = lowered.query;
        const auto result = std::find_if(query.stages.begin(),query.stages.end(),
            [&](const auto &stage) { return stage.id == query.result_stage; });
        if (!query.validation || !query.native_job || query.native_job->action != NativeJobCompilation::Action::Result ||
            result == query.stages.end() || !result->native_fragment || result->table_output ||
            !result->exchanges.empty() || result->tasks.size() != ids.size())
            throw std::invalid_argument("cache preparation did not lower a complete native Result");
        CompiledQuery action(std::move(static_cast<ExecutionPlan &>(query)));
        action.validation = std::move(query.validation);
        action.native_job = std::move(query.native_job);
        action.cache_generations = std::move(query.cache_generations);
        action.cache_preparation = std::shared_ptr<const NativeCachePreparation>(
            new NativeCachePreparation(action.validation,action.result_stage));
        return action;
    }
};
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr root,
    physical::PlanIdentity identity, physical::SessionId session, const std::optional<StorageSchema> &storage_output_schema,
    execution::PlanningDispatcher owner, NativeJobCaptures *captures, const std::vector<NativeRDDPath> &source_read_paths, NativeJobStageIds *stage_ids,
    native_rdd_execution_detail::RangeCompilationReuse *range_reuse, const PlanningRequestContext *request,
    NativeRDDResultPurpose purpose) {
    NativeRDDGraphCompiler::ObserverBuilder build_observer = [request](
            std::vector<NativeShuffleQueryStageBinding> bindings, execution::PlanningDispatcher dispatcher) {
        return make_native_shuffle_query_stage_observer(std::move(bindings), std::move(dispatcher), request);
    };
    return NativeRDDGraphCompiler::lower(root, identity, session, storage_output_schema, std::move(owner),
        captures, source_read_paths, build_observer, stage_ids, range_reuse, purpose, true);
}
CompiledQuery lower_native_exchange_preparation(execution::PlanningRDD::Ptr root,
        physical::PlanIdentity identity, physical::SessionId session, const std::optional<StorageSchema> &storage_output_schema,
        execution::PlanningDispatcher owner, NativeJobStageIds *stage_ids,
        native_rdd_execution_detail::RangeCompilationReuse *reuse, NativeRDDResultPurpose purpose) {
    if (purpose != NativeRDDResultPurpose::Public && purpose != NativeRDDResultPurpose::PreparedBroadcastHugeint)
        throw std::invalid_argument("Exchange preparation requires its ordinary or qualified broadcast output");
    NativeRDDGraphCompiler::ObserverBuilder no_result_observer;
    auto lowered = NativeRDDGraphCompiler::lower(root, identity, session, storage_output_schema, std::move(owner),
        nullptr, {}, no_result_observer, stage_ids, reuse, purpose, false);
    return std::move(lowered.query);
}
CompiledQuery lower_native_cache_fill(execution::PlanningBorrow<const execution::columnar::InMemoryTableScanLike> scan,
        execution::PlanningRDD::Ptr rdd, const std::vector<int32_t> &ids, const sql::internal::SQLConf &conf,
        physical::PlanIdentity identity, physical::SessionId session, NativeJobStageIds *stage_ids) {
    if (!scan) throw std::invalid_argument("cache preparation requires its actual cache scan");
    return NativeCachePreparationBuilder::lower(*scan,rdd,ids,conf,identity,session,stage_ids);
}

} // namespace lemo
