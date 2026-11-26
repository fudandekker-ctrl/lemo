// C++ adaptation of Apache Spark 4.0.1, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/type_coercion_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolves_expression_children.hpp"
#include "lemo/catalyst/expressions/conditional_expression.hpp"
namespace lemo::catalyst {
class ExpressionResolver;
class ConditionalExpressionResolver final : public execution::PlanningHeapObject,
        public TreeNodeResolver<ConditionalExpression, Expression, ExpressionResolver>, private ResolvesExpressionChildren {
    struct GCArgs { std::tuple<cppgc::Member<const TypeCoercionResolver>> fields; };
    friend struct NodeFactory<ConditionalExpressionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const TimezoneAwareExpressionResolver>,
        TypeCoercionResolver::ApplyDefault = {}, bool ansi = true);
public:
    ConditionalExpressionResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor);
        TreeNodeResolver<ConditionalExpression, Expression, ExpressionResolver>::Trace(visitor);
        fields_.Trace(visitor);
    }
    Expression::Ptr resolve(PlanningBorrow<const ExpressionResolver>, const PlanningBorrow<const ConditionalExpression> &) const override;
private:
    PlanningBorrow<const TypeCoercionResolver> type_coercion_resolver() const {
        auto access = CurrentAccess::get(); return access.local(fields_.get<0>());
    }
    PlanningFields<cppgc::Member<const TypeCoercionResolver>> fields_;
};
} // namespace lemo::catalyst
