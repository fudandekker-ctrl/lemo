// Apache Spark 4.0.1 TypeCoercionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/type_coercion_resolver.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include <algorithm>
namespace lemo::catalyst {
std::vector<TypeCoercionResolver::Kind> TypeCoercionResolver::default_order(bool ansi) {
    if (ansi) return {Kind::Collation, Kind::In, Kind::StringPromotion, Kind::DecimalPrecision,
        Kind::FunctionArgument, Kind::Concat, Kind::MapZipWith, Kind::Elt, Kind::CaseWhen, Kind::If,
        Kind::Stack, Kind::Division, Kind::IntegralDivision, Kind::Implicit, Kind::DateTimeOperations,
        Kind::WindowFrame, Kind::GetDateField};
    return {Kind::Collation, Kind::In, Kind::StringPromotion, Kind::DecimalPrecision, Kind::BooleanEquality,
        Kind::FunctionArgument, Kind::Concat, Kind::MapZipWith, Kind::Elt, Kind::CaseWhen, Kind::If,
        Kind::Stack, Kind::Division, Kind::IntegralDivision, Kind::Implicit, Kind::DateTimeOperations,
        Kind::WindowFrame, Kind::StringLiteral};
}
TypeCoercionResolver::Transformations TypeCoercionResolver::select_transformations(
        PlanningOwnerAccess &access, const std::vector<Kind> &kinds, ApplyDefault apply, bool ansi) {
    if (kinds.empty()) throw std::invalid_argument("empty dedicated type coercion list");
    Transformations transformations;
    transformations.reserve(kinds.size());
    using Captures = std::tuple<ApplyDefault, Kind, bool>;
    for (const auto kind : kinds) {
        transformations.push_back(Transformation::make(access, Captures{apply, kind, ansi},
            [](PlanningOwnerAccess &, const Captures &stored, const Expression::Ptr &expression) {
                const auto &provider = std::get<0>(stored);
                if (!provider) throw UnsupportedAnalysisPath("single-pass dedicated type coercion transformations are not configured");
                return provider(std::get<1>(stored), expression, std::get<2>(stored));
            }));
    }
    return transformations;
}
TypeCoercionResolver::GCArgs TypeCoercionResolver::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const TimezoneAwareExpressionResolver> timezone, Transformations transformations, ApplyDefault defaults, bool ansi) {
    if (!timezone) throw std::invalid_argument("TypeCoercionResolver requires original timezone resolver");
    for (const auto &transformation : transformations) if (!transformation) throw std::invalid_argument("null type coercion transformation");
    return {{access.member(timezone), FieldCodec<Transformations>::store(access, transformations),
        FieldCodec<ApplyDefault>::store(access, defaults), ansi}};
}
Expression::Ptr TypeCoercionResolver::resolve(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null type coercion expression");
    return apply_type_coercion(apply_type_coercion(expression));
}
Expression::Ptr TypeCoercionResolver::apply_type_coercion(const Expression::Ptr &expression) const {
    const auto old_children = expression->children().to_vector();
    auto access = CurrentAccess::get();
    const auto transformations = FieldRead<StoredTransformations>::read(access, fields_.get<1>());
    auto result = expression;
    const auto accept = [&](Expression::Ptr next) {
        if (!next) throw std::logic_error("type coercion transformation returned null expression");
        (void)access.member(next);
        result = next;
    };
    if (!transformations.empty()) {
        for (const auto &transformation : transformations) accept(transformation(result));
    } else {
        const auto defaults = FieldRead<StoredDefault>::read(access, fields_.get<2>());
        if (!defaults) throw UnsupportedAnalysisPath("single-pass default type coercion transformations are not configured");
        for (const auto kind : default_order(fields_.get<3>())) accept(defaults(kind, result, fields_.get<3>()));
    }
    const auto new_children = result->children().to_vector();
    Expression::Children children;
    // Source zip is intentionally positional and truncating; the actual node's
    // withNewChildren retains its arity contract if a transformation changes it.
    for (size_t index = 0; index < std::min(new_children.size(), old_children.size()); ++index) {
        const auto child = new_children[index];
        if (access.cast<const Cast>(child) && !access.same_identity(child, old_children[index]))
            children.push_back(timezone_resolver()->with_resolved_timezone(child, timezone_resolver()->session_local_time_zone()));
        else children.push_back(child);
    }
    return result->with_new_children(std::move(children));
}
} // namespace lemo::catalyst
