#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "native_rdd_graph_compiler.hpp"

namespace lemo {
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr root,
    physical::PlanIdentity identity, physical::SessionId session, const std::optional<Schema> &storage_output_schema,
    execution::PlanningDispatcher owner, NativeJobCaptures *captures, const std::vector<NativeRDDPath> &source_read_paths, NativeJobStageIds *stage_ids) {
    return NativeRDDGraphCompiler::lower(root, identity, session, storage_output_schema, std::move(owner),
        captures, source_read_paths, make_native_shuffle_query_stage_observer, stage_ids);
}

} // namespace lemo
