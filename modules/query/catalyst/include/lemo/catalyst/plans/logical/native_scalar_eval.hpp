// Apache Spark 4.0.1 pythonLogicalOperators.scala:233-314, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
namespace lemo::catalyst {
// Permanent native scalar projection boundary; local computation belongs to DuckDB.

class NativeScalarEval final : public UnaryNode {
public:
    using UDFs = std::vector<PlanningBorrow<const NativeScalarUDF>>;
    UDFs udfs() const {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const NativeScalarUDF>>>::read(access, fields_.get<0>());
    }
    Attributes result_attrs() const {
        auto access = CurrentAccess::get();
        return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, fields_.get<1>());
    }
    Attributes output() const override {
        auto result = child()->output(); const auto produced = result_attrs();
        result.insert(result.end(), produced.begin(), produced.end()); return result;
    }
    AttributeSet produced_attributes() const override {
        const auto produced = result_attrs(); return AttributeSet::from_expressions({produced.begin(), produced.end()});
    }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const NativeScalarUDF>>, std::vector<cppgc::Member<const Attribute>>>;
    struct EvalArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    using GCArgs = EvalArgs;
    friend struct NodeFactory<NativeScalarEval>;
    static GCArgs prepare(PlanningOwnerAccess &, UDFs, Attributes, Ptr);
public:
    NativeScalarEval(PlanningOwnerAccess &access, EvalArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    std::string node_name() const override { return "NativeScalarEval"; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return rebuild(udfs(), result_attrs(), children.at(0)); }
    Ptr rebuild(UDFs udfs, Attributes attributes, Ptr child) const {
        auto access = CurrentAccess::get();
        return NodeFactory<NativeScalarEval>::make(access, std::move(udfs), std::move(attributes), child);
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    // Fixed source pattern identity, not a Python execution capability.
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EVAL_PYTHON_UDF}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
