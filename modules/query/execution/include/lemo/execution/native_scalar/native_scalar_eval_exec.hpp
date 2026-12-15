// Native scalar adaptation of Spark 4.0.1 EvalPythonExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
namespace lemo::execution::native_scalar {
struct ArgumentMetadata { int32_t offset; std::optional<std::string> name; };
// Frame-local planning views. Backends snapshot native definitions/expressions
// into their existing graph-free RDD cores; these borrows never enter Tasks.
struct EvalInputLayout {
    struct FunctionChain {
        std::vector<PlanningBorrow<const catalyst::NativeFunctionDefinition>> functions;
        catalyst::ExprId result_id;
    };
    catalyst::Expression::Children inputs;
    std::vector<std::vector<ArgumentMetadata>> arguments;
    std::vector<FunctionChain> chains;
};
class NativeScalarEvalExec final : public UnaryExecNode {
public:
    using UDFs = std::vector<PlanningBorrow<const catalyst::NativeScalarUDF>>;
    UDFs udfs() const;
    Attributes result_attrs() const;
    Attributes output() const override;
    catalyst::AttributeSet produced_attributes() const override;
    EvalInputLayout input_layout() const;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
private:
    using Fields = catalyst::PlanningFields<std::vector<cppgc::Member<const catalyst::NativeScalarUDF>>,
        std::vector<cppgc::Member<const catalyst::Attribute>>>;
    struct EvalArgs { GCBase base; Fields fields; };
    using GCArgs = EvalArgs;
    friend struct catalyst::NodeFactory<NativeScalarEvalExec>;
    static GCArgs prepare(PlanningOwnerAccess &, UDFs, Attributes, Ptr);
public:
    NativeScalarEvalExec(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    std::string node_name() const override { return "NativeScalarEval"; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return rebuild(udfs(), result_attrs(), children.at(0)); }
    Ptr rebuild(UDFs udfs, Attributes results, Ptr child) const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<NativeScalarEvalExec>::make(access, std::move(udfs), std::move(results), child);
    }
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    const Fields fields_;
};
} // namespace lemo::execution::native_scalar
