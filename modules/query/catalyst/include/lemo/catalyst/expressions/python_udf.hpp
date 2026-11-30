// Apache Spark 4.0.1 PythonUDF.scala (scalar expression portion), fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
namespace lemo::catalyst {
// Planning metadata only. Source PythonFunction is adapted to the existing
// native function descriptor; no Python process, pickle or callable is stored.
class PythonFuncExpression : public virtual UserDefinedExpression {
public:
    virtual PlanningBorrow<const NativeFunctionDefinition> function() const = 0;
    virtual int32_t eval_type() const = 0;
    virtual bool udf_deterministic() const = 0;
    virtual ExprId result_id() const = 0;
};
class PythonUDF final : public Unevaluable, public PythonFuncExpression {
    using Fields = PlanningFields<std::string, cppgc::Member<const NativeScalarFunction>,
        QualifiedNative<AnnotatedType>, std::vector<cppgc::Member<const Expression>>,
        int32_t, bool, ExprId>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<PythonUDF>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string,
        PlanningBorrow<const NativeScalarFunction>, AnnotatedType, Children, int32_t,
        bool, ExprId = ExprId::new_expr_id());
public:
    PythonUDF(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Unevaluable(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    PlanningBorrow<const NativeScalarFunction> scalar_function() const {
        auto access = CurrentAccess::get(); return access.local(fields_.get<1>());
    }
    PlanningBorrow<const NativeFunctionDefinition> function() const override { return scalar_function(); }
    const AnnotatedType &result_type() const { return fields_.get<2>().get(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<3>()); }
    int32_t eval_type() const override { return fields_.get<4>(); }
    bool udf_deterministic() const override { return fields_.get<5>(); }
    ExprId result_id() const override { return fields_.get<6>(); }
    duckdb::LogicalType data_type() const override { return result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return result_type().annotations; }
    bool nullable() const override { return true; }
    bool deterministic() const override;
    AttributePtr result_attribute() const;
    static bool is_scalar_python_udf(const Expression::Ptr &);
    std::string node_name() const override { return "PythonUDF"; }
    std::string simple_string(int32_t = 25) const override;
    std::string sql() const override;
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return simple_string(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Unevaluable::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::PYTHON_UDF}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
