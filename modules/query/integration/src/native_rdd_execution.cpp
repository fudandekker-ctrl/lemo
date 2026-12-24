#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "native_rdd_graph_compiler.hpp"
#include "native_disk_cache_runtime.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "rdd_graph/input_analysis.hpp"
#include "rdd_graph/region_analysis.hpp"
#include "rdd_graph/computation_records.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include <map>
#include <algorithm>
#include <typeinfo>

namespace lemo {
namespace p = physical;
namespace e = execution;
using namespace native_rdd_execution_detail;
NativeRDDExecution NativeRDDGraphCompiler::lower(e::PlanningRDD::Ptr wrapped,
        p::PlanIdentity identity, p::SessionId session, const std::optional<StorageSchema> &storage_output_schema,
        execution::PlanningDispatcher planning_owner, NativeJobCaptures *action_captures,
        const std::vector<NativeRDDPath> &source_read_paths, ObserverBuilder &build_observer, NativeJobStageIds *stage_ids,
        RangeCompilationReuse *range_reuse, NativeRDDResultPurpose purpose, bool result_metadata) {
    return lemo::diagnose_compilation("ep.lower",__FILE__,__LINE__,[&] {
        return "plan_id="+std::to_string(identity.plan.value)+" revision="+std::to_string(identity.revision)+
            " session="+std::to_string(session.value)+" purpose="+std::to_string(int(purpose));
    },[&]() -> NativeRDDExecution {
    auto access = e::CurrentAccess::get();
    NativeRDDCompilationReuseScope compilation_reuse;
    if (planning_owner) planning_owner.assert_owner_thread();
    else planning_owner = access.dispatcher();
    require(bool(identity.plan) && bool(session), "native RDD EP requires its compilation identities");
    const auto sql_view = access.cast<const e::SQLPlanningRDD>(wrapped);
    require(bool(sql_view), "native RDD EP requires the true SQLExecutionRDD wrapper");
    const auto sql = sql_view->sql_core();
    require(sql && typeid(*sql) == typeid(e::SQLExecutionRDD),
        "native RDD EP requires the true SQLExecutionRDD wrapper");
    if(stage_ids)stage_ids->bind_context(sql->context());
    auto captured_conf = sql->captured_execution_conf_scope();
    unmaterialized(sql);
    const auto root = access.cast<const NativeBatchPlanningRDD>(sql_view->sql_rdd());
    require(bool(root), "SQLExecutionRDD has no known native Source/Narrow/Union/Coalesce/Shuffle/Inner-LeftOuter-RightOuter-FullOuter-Semi-Anti-SHJ/Sort/Partial-Final parent");
    one_to_one(sql, root->native_core());
    require(!root->region()->output().empty(), "native RDD EP does not expose a zero-column public result");
    if (storage_output_schema && purpose == NativeRDDResultPurpose::Public)
        compilation_reuse.request_direct_output(*root);
    const bool scalar_hugeint = purpose == NativeRDDResultPurpose::BoundedScalarHugeint;
    if (scalar_hugeint) {
        const auto limit = access.cast<const e::CollectLimitExec>(root->region());
        const auto output = root->region()->output();
        require(limit && limit->limit()==2 && limit->offset()==0 && root->get_num_partitions()<=1 &&
            output.size()==1 && output.front()->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT),
            "private HUGEINT result requires its actual bounded scalar CollectLimit");
    }
    if (purpose == NativeRDDResultPurpose::PreparedBroadcastHugeint) {
        const auto output=root->region()->output();
        require(std::any_of(output.begin(),output.end(),[](const auto &field) {
            return field->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT);
        }) && std::none_of(output.begin(),output.end(),[](const auto &field) {
            return field->data_type().IsAggregateState() || field->data_type()==duckdb::LogicalType::UHUGEINT;
        }), "prepared Broadcast requires its ordinary fields and qualified HUGEINT payload");
    }
    auto inputs = [&] {
        StartupTrace timing("master", "spark_read.analyze_inputs");
        return analyze_inputs(root,source_read_paths,result_metadata);
    }();
    auto descriptions = [&] {
        StartupTrace timing("master", "spark_read.describe_computations");
        return describe_computations(root,inputs,identity,session,storage_output_schema,
            purpose != NativeRDDResultPurpose::Public);
    }();
    StartupTrace timing("master", "spark_read.assemble_execution");
    std::map<uint64_t, std::shared_ptr<const DiskCacheGeneration>> caches;
    for (const auto &region : inputs.lineage) {
        const auto source = access.cast<const NativeDataSourcePlanningRDD>(region.boundary);
        if (!source || !source->cache_generation()) continue;
        const auto scan = access.cast<const e::columnar::InMemoryTableScanExec>(source->region());
        require(bool(scan), "cached RDD source has no actual cache scan");
        const auto runtime = scan->relation()->cache_builder()->runtime();
        require(bool(runtime), "cached RDD source has no owning runtime");
        auto generation = runtime->retain_disk_generation(scan->base_cache_rdd(),
            source->cache_generation(), static_cast<uint32_t>(source->get_num_partitions()));
        if (!generation) throw NativeCacheReadMiss();
        const auto &retained = caches.emplace(source->cache_generation(),generation).first->second;
        require(retained == generation && !retained.owner_before(generation) && !generation.owner_before(retained),
            "cached RDD source supplied another generation owner");
    }
    auto execution = assemble(wrapped,sql,identity,session,planning_owner,action_captures,build_observer,
        inputs,descriptions,stage_ids,range_reuse,result_metadata);
    if (scalar_hugeint) {
        const auto &query=execution.query;
        const auto result=std::find_if(query.stages.begin(),query.stages.end(),[&](const auto &stage) {
            return stage.id==query.result_stage;
        });
        require(result!=query.stages.end() && result->tasks.size()<=1,
            "private HUGEINT result requires one metadata-preserving result file");
    }
    for (auto &entry : caches)
        execution.query.cache_generations.push_back(std::move(entry.second));
    return execution;
    });
}
} // namespace lemo
