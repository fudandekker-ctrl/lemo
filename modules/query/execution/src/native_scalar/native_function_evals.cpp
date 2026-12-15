// Apache Spark 4.0.1 SparkStrategies.scala:PythonEvals, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/native_scalar/native_scalar_eval_exec.hpp"
#include "lemo/catalyst/plans/logical/native_scalar_eval.hpp"
namespace lemo::execution {
NativeFunctionEvals::Candidates NativeFunctionEvals::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    if (const auto eval = access.cast<const catalyst::NativeScalarEval>(plan))
        return {catalyst::NodeFactory<native_scalar::NativeScalarEvalExec>::make(access,
            eval->udfs(), eval->result_attrs(), plan_later(eval->child()))};
    return {};
}
} // namespace lemo::execution
