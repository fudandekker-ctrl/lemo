// C++ adaptation of Apache Spark 4.0.1 ConditionalExpressionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/conditional_expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
namespace lemo::catalyst {
ConditionalExpressionResolver::GCArgs ConditionalExpressionResolver::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const TimezoneAwareExpressionResolver> timezone,
        TypeCoercionResolver::ApplyDefault apply, bool ansi) {
    // This dedicated source list replaces the generic 18/17 transformation list.
    // It is independent of ExpressionResolver's custom generic transformations.
    const auto transformations = TypeCoercionResolver::select_transformations(access,
        {TypeCoercionResolver::Kind::CaseWhen, TypeCoercionResolver::Kind::FunctionArgument, TypeCoercionResolver::Kind::If}, std::move(apply), ansi);
    const auto coercion = NodeFactory<TypeCoercionResolver>::make(access, timezone, transformations);
    return {{access.member(coercion)}};
}
Expression::Ptr ConditionalExpressionResolver::resolve(PlanningBorrow<const ExpressionResolver> owner,
        const PlanningBorrow<const ConditionalExpression> &expression) const {
    if (!owner || !expression) throw std::invalid_argument("null ConditionalExpressionResolver input");
    auto access = CurrentAccess::get();
    (void)access.member(owner);
    (void)access.member(expression);
    if (!access.same_identity(owner->conditional_expression_resolver(), local_self<ConditionalExpressionResolver>()))
        throw std::invalid_argument("ConditionalExpressionResolver owner mismatch");
    const auto resolved = with_resolved_children(expression,
        [&](const Expression::Ptr &child) { return owner->resolve(child); });
    return type_coercion_resolver()->resolve(resolved);
}
} // namespace lemo::catalyst
