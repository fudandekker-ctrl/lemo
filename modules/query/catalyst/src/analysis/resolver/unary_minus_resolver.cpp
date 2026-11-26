// C++ adaptation of Apache Spark 4.0.1 UnaryMinusResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/unary_minus_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
namespace lemo::catalyst {
UnaryMinusResolver::GCArgs UnaryMinusResolver::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const TimezoneAwareExpressionResolver> timezone,
        TypeCoercionResolver::ApplyDefault apply, bool ansi) {
    // This dedicated source list replaces the generic 18/17 transformation list.
    // It is independent of ExpressionResolver's custom generic transformations.
    const auto transformations = TypeCoercionResolver::select_transformations(access,
        {TypeCoercionResolver::Kind::Implicit, TypeCoercionResolver::Kind::DateTimeOperations}, std::move(apply), ansi);
    const auto coercion = NodeFactory<TypeCoercionResolver>::make(access, timezone, transformations);
    return {{access.member(coercion)}};
}
Expression::Ptr UnaryMinusResolver::resolve(PlanningBorrow<const ExpressionResolver> owner,
        const PlanningBorrow<const UnaryMinus> &expression) const {
    if (!owner || !expression) throw std::invalid_argument("null UnaryMinusResolver input");
    auto access = CurrentAccess::get();
    (void)access.member(owner);
    (void)access.member(expression);
    if (!access.same_identity(owner->unary_minus_resolver(), local_self<UnaryMinusResolver>()))
        throw std::invalid_argument("UnaryMinusResolver owner mismatch");
    const auto resolved = with_resolved_children(expression,
        [&](const Expression::Ptr &child) { return owner->resolve(child); });
    return type_coercion_resolver()->resolve(resolved);
}
} // namespace lemo::catalyst
