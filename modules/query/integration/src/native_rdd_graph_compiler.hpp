#pragma once

#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include <map>

namespace lemo::execution { class SQLExecutionRDD; }
namespace lemo::physical { struct LoweringResult; }
namespace lemo::native_rdd_execution_detail { struct InputAnalysis; struct ComputationDescription; }

namespace lemo {
struct NativeRDDGraphCompiler {
    using ObserverBuilder = std::function<NativeMaterializationObserverFactory(
        std::vector<NativeShuffleQueryStageBinding>, execution::PlanningDispatcher)>;
    static NativeRDDExecution lower(execution::PlanningRDD::Ptr, physical::PlanIdentity,
        physical::SessionId, const std::optional<StorageSchema> &, execution::PlanningDispatcher,
        NativeJobCaptures *, const std::vector<NativeRDDPath> &, ObserverBuilder &, NativeJobStageIds *,
        native_rdd_execution_detail::RangeCompilationReuse *, NativeRDDResultPurpose, bool result_metadata);
private:
    static NativeRDDExecution assemble(const execution::PlanningRDD::Ptr &,
        const std::shared_ptr<execution::SQLExecutionRDD> &,
        physical::PlanIdentity, physical::SessionId,
        execution::PlanningDispatcher &, NativeJobCaptures *, ObserverBuilder &,
        native_rdd_execution_detail::InputAnalysis &, native_rdd_execution_detail::ComputationDescription &, NativeJobStageIds *,
        native_rdd_execution_detail::RangeCompilationReuse *, bool result_metadata);
    static void issue_read_bindings(NativeResultPlanBinding &, const CompiledQuery &,
        const native_rdd_execution_detail::InputAnalysis &, const native_rdd_execution_detail::ComputationDescription &,
        const std::map<std::pair<uint32_t,uint32_t>,uint32_t> &, const physical::LoweringResult &);
};
} // namespace lemo
