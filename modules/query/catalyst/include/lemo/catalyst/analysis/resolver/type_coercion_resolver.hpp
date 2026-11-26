// Apache Spark 4.0.1 TypeCoercionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/timezone_aware_expression_resolver.hpp"
namespace lemo::catalyst {
class TypeCoercionResolver final : public execution::PlanningHeapObject, public TreeNodeResolver<Expression, Expression> {
public:
    enum class Kind { Collation, In, StringPromotion, DecimalPrecision, BooleanEquality, FunctionArgument,
        Concat, MapZipWith, Elt, CaseWhen, If, Stack, Division, IntegralDivision, Implicit,
        DateTimeOperations, WindowFrame, StringLiteral, GetDateField };
    using Transformation = PlanningClosure<Expression::Ptr(const Expression::Ptr &)>;
    using Transformations = std::vector<Transformation>;
    using ApplyDefault = PlanningClosure<Expression::Ptr(Kind, const Expression::Ptr &, bool ansi)>;
    static std::vector<Kind> default_order(bool ansi);
    // Closed adapters select exactly the source list used by a dedicated resolver.
    static Transformations select_transformations(PlanningOwnerAccess &, const std::vector<Kind> &,
        ApplyDefault, bool ansi);
private:
    using StoredTransformations = typename FieldCodec<Transformations>::Stored;
    using StoredDefault = typename FieldCodec<ApplyDefault>::Stored;
    struct GCArgs { std::tuple<cppgc::Member<const TimezoneAwareExpressionResolver>, StoredTransformations, StoredDefault, bool> fields; };
    friend struct NodeFactory<TypeCoercionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const TimezoneAwareExpressionResolver>, Transformations = {}, ApplyDefault = {}, bool ansi = true);
public:
    TypeCoercionResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); TreeNodeResolver<Expression, Expression>::Trace(visitor); fields_.Trace(visitor);
    }
    Expression::Ptr resolve(const Expression::Ptr &) const override;
private:
    Expression::Ptr apply_type_coercion(const Expression::Ptr &) const;
    PlanningBorrow<const TimezoneAwareExpressionResolver> timezone_resolver() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const TimezoneAwareExpressionResolver>, StoredTransformations, StoredDefault, bool> fields_;
};
} // namespace lemo::catalyst
