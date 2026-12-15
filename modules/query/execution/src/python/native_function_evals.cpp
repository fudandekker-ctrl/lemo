// Apache Spark 4.0.1 SparkStrategies.scala:PythonEvals, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/python/native_scalar_eval_exec.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
namespace lemo::execution {
NativeFunctionEvals::Candidates NativeFunctionEvals::apply(const catalyst::LogicalPlan::Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    if (const auto eval = access.cast<const catalyst::ArrowEvalPython>(plan))
        return {catalyst::NodeFactory<python::NativeArrowScalarEvalExec>::make(access,
            eval->udfs(), eval->result_attrs(), plan_later(eval->child()), eval->eval_type())};
    if (const auto eval = access.cast<const catalyst::BatchEvalPython>(plan))
        return {catalyst::NodeFactory<python::NativeBatchScalarEvalExec>::make(access,
            eval->udfs(), eval->result_attrs(), plan_later(eval->child()))};
    if (const auto eval = access.cast<const catalyst::BatchEvalPythonUDTF>(plan))
        return {catalyst::NodeFactory<python::BatchEvalPythonUDTFExec>::make(access,
            eval->python_udtf(), eval->required_child_output(), eval->result_attrs(), plan_later(eval->child()))};
    if (const auto eval = access.cast<const catalyst::ArrowEvalPythonUDTF>(plan))
        return {catalyst::NodeFactory<python::ArrowEvalPythonUDTFExec>::make(access,
            eval->python_udtf(), eval->required_child_output(), eval->result_attrs(), plan_later(eval->child()), eval->eval_type())};
    return {};
}
} // namespace lemo::execution
