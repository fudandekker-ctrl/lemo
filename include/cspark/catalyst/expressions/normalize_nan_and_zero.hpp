// C++ adaptation of Apache Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// optimizer/NormalizeFloatingNumbers.scala:189-235.
#pragma once
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
namespace cspark::catalyst {
// The native backend owns normalization. This interface has no value evaluator.
class NativeNormalizeNaNAndZeroDefinition : public NativeScalarFunction {
protected:
    explicit NativeNormalizeNaNAndZeroDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
};
class NormalizeNaNAndZero final : public InputTypesExpression<UnaryExpression> {
    using Fields = PlanningFields<cppgc::Member<const NativeNormalizeNaNAndZeroDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NormalizeNaNAndZero>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, execution::PlanningBorrow<const NativeNormalizeNaNAndZeroDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(access.member(function)))}};
    }
public:
    using Definition = execution::PlanningBorrow<const NativeNormalizeNaNAndZeroDefinition>;
    NormalizeNaNAndZero(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InputTypesExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const NativeNormalizeNaNAndZeroDefinition> function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    execution::PlanningBorrow<const NormalizeNaNAndZero> with_native_definition(Definition) const;
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::FLOAT),
            NativeInputType::exact(duckdb::LogicalType::DOUBLE)})};
    }
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "NormalizeNaNAndZero"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},
        {"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()?function()->hash_code():0; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { InputTypesExpression<UnaryExpression>::Trace(v); fields_.Trace(v); }
};
} // namespace cspark::catalyst
