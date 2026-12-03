#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "native_rdd_graph_compiler.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "rdd_graph/input_analysis.hpp"
#include "rdd_graph/region_analysis.hpp"
#include "rdd_graph/computation_records.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include <typeinfo>

namespace lemo {
namespace p = physical;
namespace e = execution;
using namespace native_rdd_execution_detail;
NativeRDDExecution NativeRDDGraphCompiler::lower(e::PlanningRDD::Ptr wrapped,
        p::PlanIdentity identity, p::SessionId session, const std::optional<Schema> &storage_output_schema,
        execution::PlanningDispatcher planning_owner, NativeJobCaptures *action_captures,
        const std::vector<NativeRDDPath> &source_read_paths, ObserverBuilder &build_observer, NativeJobStageIds *stage_ids) {
    return lemo::diagnose_compilation("ep.lower",__FILE__,__LINE__,[&] { return "plan_id="+std::to_string(identity.plan.value)+" revision="+std::to_string(identity.revision)+" session="+std::to_string(session.value); },[&]() -> NativeRDDExecution {
    auto access = e::CurrentAccess::get();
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
    require(bool(root), "SQLExecutionRDD has no known native Source/Narrow/Union/Coalesce/Shuffle/Inner-LeftOuter-RightOuter-BuildLeft-FullOuter-Semi-Anti-SHJ/Sort/Partial-Final parent");
    one_to_one(sql, root->native_core());
    require(!root->region()->output().empty(), "native RDD EP does not expose a zero-column public result");
    auto inputs = [&] {
        StartupTrace timing("master", "spark_read.analyze_inputs");
        return analyze_inputs(root,source_read_paths);
    }();
    auto descriptions = [&] {
        StartupTrace timing("master", "spark_read.describe_computations");
        return describe_computations(root,inputs,identity,session,storage_output_schema);
    }();
    StartupTrace timing("master", "spark_read.assemble_execution");
    return assemble(wrapped,sql,identity,session,planning_owner,action_captures,build_observer,inputs,descriptions,stage_ids);
    });
}
} // namespace lemo
