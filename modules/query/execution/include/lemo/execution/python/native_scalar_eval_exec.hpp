// Apache Spark 4.0.1 EvalPythonExec/EvalPythonUDTFExec and four concrete Eval
// operators, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/expressions/python_udtf.hpp"
namespace lemo::execution::python {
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
class NativeScalarEvalExec : public UnaryExecNode {
public:
    using UDFs = std::vector<PlanningBorrow<const catalyst::PythonUDF>>;
    UDFs udfs() const;
    Attributes result_attrs() const;
    virtual int32_t eval_type() const = 0;
    Attributes output() const override;
    catalyst::AttributeSet produced_attributes() const override;
    EvalInputLayout input_layout() const;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    using Fields = catalyst::PlanningFields<std::vector<cppgc::Member<const catalyst::PythonUDF>>,
        std::vector<cppgc::Member<const catalyst::Attribute>>>;
    struct EvalArgs { GCBase base; Fields fields; };
    static EvalArgs prepare_eval(PlanningOwnerAccess &, UDFs, Attributes, Ptr);
    NativeScalarEvalExec(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return rebuild(udfs(), result_attrs(), children.at(0)); }
    virtual Ptr rebuild(UDFs, Attributes, Ptr) const = 0;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    const Fields fields_;
};
class NativeBatchScalarEvalExec final : public NativeScalarEvalExec {
    struct GCArgs { EvalArgs base; };
    friend struct catalyst::NodeFactory<NativeBatchScalarEvalExec>;
    static GCArgs prepare(PlanningOwnerAccess &access, UDFs udfs, Attributes results, Ptr child) {
        return {prepare_eval(access, std::move(udfs), std::move(results), child)};
    }
public:
    NativeBatchScalarEvalExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NativeScalarEvalExec(access, std::move(args.base)) {}
    int32_t eval_type() const override { return 100; }
    std::string node_name() const override { return "NativeBatchScalarEval"; }
protected:
    Ptr rebuild(UDFs udfs, Attributes results, Ptr child) const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<NativeBatchScalarEvalExec>::make(access, std::move(udfs), std::move(results), child);
    }
};
class NativeArrowScalarEvalExec final : public NativeScalarEvalExec {
    struct GCArgs { EvalArgs base; int32_t eval_type; };
    friend struct catalyst::NodeFactory<NativeArrowScalarEvalExec>;
    static GCArgs prepare(PlanningOwnerAccess &access, UDFs udfs, Attributes results, Ptr child, int32_t eval_type) {
        return {prepare_eval(access, std::move(udfs), std::move(results), child), eval_type};
    }
public:
    NativeArrowScalarEvalExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeScalarEvalExec(access, std::move(args.base)), eval_type_(args.eval_type) {}
    int32_t eval_type() const override { return eval_type_; }
    std::string node_name() const override { return "NativeArrowScalarEval"; }
protected:
    Ptr rebuild(UDFs udfs, Attributes results, Ptr child) const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<NativeArrowScalarEvalExec>::make(access, std::move(udfs), std::move(results), child, eval_type());
    }
private:
    const int32_t eval_type_;
};
class EvalPythonUDTFExec : public UnaryExecNode {
public:
    PlanningBorrow<const catalyst::PythonUDTF> udtf() const;
    Attributes required_child_output() const;
    Attributes result_attrs() const;
    virtual int32_t eval_type() const = 0;
    Attributes output() const override;
    catalyst::AttributeSet produced_attributes() const override;
    EvalInputLayout input_layout() const;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::PythonUDTF>,
        std::vector<cppgc::Member<const catalyst::Attribute>>, std::vector<cppgc::Member<const catalyst::Attribute>>>;
    struct EvalArgs { GCBase base; Fields fields; };
    static EvalArgs prepare_eval(PlanningOwnerAccess &, PlanningBorrow<const catalyst::PythonUDTF>, Attributes, Attributes, Ptr);
    EvalPythonUDTFExec(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return rebuild(udtf(), required_child_output(), result_attrs(), children.at(0)); }
    virtual Ptr rebuild(PlanningBorrow<const catalyst::PythonUDTF>, Attributes, Attributes, Ptr) const = 0;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    const Fields fields_;
};
class BatchEvalPythonUDTFExec final : public EvalPythonUDTFExec {
    struct GCArgs { EvalArgs base; };
    friend struct catalyst::NodeFactory<BatchEvalPythonUDTFExec>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::PythonUDTF> function,
            Attributes required, Attributes results, Ptr child) {
        return {prepare_eval(access, function, std::move(required), std::move(results), child)};
    }
public:
    BatchEvalPythonUDTFExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept : EvalPythonUDTFExec(access, std::move(args.base)) {}
    int32_t eval_type() const override { return 300; }
    std::string node_name() const override { return "BatchEvalPythonUDTF"; }
protected:
    Ptr rebuild(PlanningBorrow<const catalyst::PythonUDTF> function, Attributes required, Attributes results, Ptr child) const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<BatchEvalPythonUDTFExec>::make(access, function, std::move(required), std::move(results), child);
    }
};
class ArrowEvalPythonUDTFExec final : public EvalPythonUDTFExec {
    struct GCArgs { EvalArgs base; int32_t eval_type; };
    friend struct catalyst::NodeFactory<ArrowEvalPythonUDTFExec>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const catalyst::PythonUDTF> function,
            Attributes required, Attributes results, Ptr child, int32_t eval_type) {
        return {prepare_eval(access, function, std::move(required), std::move(results), child), eval_type};
    }
public:
    ArrowEvalPythonUDTFExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : EvalPythonUDTFExec(access, std::move(args.base)), eval_type_(args.eval_type) {}
    int32_t eval_type() const override { return eval_type_; }
    std::string node_name() const override { return "ArrowEvalPythonUDTF"; }
protected:
    Ptr rebuild(PlanningBorrow<const catalyst::PythonUDTF> function, Attributes required, Attributes results, Ptr child) const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::NodeFactory<ArrowEvalPythonUDTFExec>::make(access, function, std::move(required), std::move(results), child, eval_type());
    }
private:
    const int32_t eval_type_;
};
} // namespace lemo::execution::python
