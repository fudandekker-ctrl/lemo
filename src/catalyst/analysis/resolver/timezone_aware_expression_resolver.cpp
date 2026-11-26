// Apache Spark 4.0.1 TimezoneAwareExpressionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/timezone_aware_expression_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolver.hpp"
#include "lemo/catalyst/expressions/time_zone_aware_expression.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
namespace lemo::catalyst {
std::string TimezoneAwareExpressionResolver::session_local_time_zone() const {
    auto access = CurrentAccess::get();
    const auto zone = FieldRead<StoredZone>::read(access, fields_.get<0>());
    if (!zone) throw UnsupportedAnalysisPath("single-pass session time zone provider is not configured");
    return zone();
}
Expression::Ptr TimezoneAwareExpressionResolver::resolve(PlanningBorrow<const ExpressionResolver> owner, const Expression::Ptr &expression) const {
    auto access = CurrentAccess::get(); (void)access.member(owner);
    if (!owner || !access.same_identity(owner->timezone_resolver(), local_self<TimezoneAwareExpressionResolver>()))
        throw std::invalid_argument("TimezoneAwareExpressionResolver owner mismatch");
    if (!expression) throw std::invalid_argument("null timezone expression");
    if (!access.cast<const Cast>(expression) && !dynamic_cast<const TimeZoneAwareExpression *>(&*expression))
        throw std::invalid_argument("expected timezone-aware expression or native Cast");
    const auto result = with_resolved_children(expression, [&](const Expression::Ptr &child) { return owner->resolve(child); });
    return with_resolved_timezone_copy_tags(result, session_local_time_zone());
}
Expression::Ptr TimezoneAwareExpressionResolver::with_resolved_timezone(const Expression::Ptr &expression, const std::string &zone) const {
    if (!expression) throw std::invalid_argument("null timezone expression");
    auto access = CurrentAccess::get();
    if (const auto cast = access.cast<const Cast>(expression)) {
        const auto bind = FieldRead<StoredCast>::read(access, fields_.get<1>());
        if (!bind) throw UnsupportedAnalysisPath("single-pass native Cast environment binding is not configured");
        const auto result = bind(cast, zone);
        if (!result) throw std::logic_error("single-pass native Cast binding returned null descriptor");
        (void)access.member(result);
        if (!result->child()->fast_equals(*cast->child()) || result->mode() != cast->mode() ||
                !(AnnotatedType(result->data_type(), result->type_annotations()) == AnnotatedType(cast->data_type(), cast->type_annotations())) ||
                !result->binding_matches_input() || !result->resolved())
            throw std::logic_error("single-pass native Cast binding returned an incompatible descriptor");
        return result;
    }
    const auto aware = dynamic_cast<const TimeZoneAwareExpression *>(&*expression);
    if (aware && !aware->time_zone_id()) {
        const auto result = aware->with_time_zone(zone);
        if (!result) throw std::logic_error("timezone expression returned null descriptor");
        (void)access.member(result);
        return result;
    }
    return expression;
}
Expression::Ptr TimezoneAwareExpressionResolver::with_resolved_timezone_copy_tags(const Expression::Ptr &expression, const std::string &zone) const {
    const auto result = with_resolved_timezone(expression, zone);
    if (result != expression) result->copy_tags_from(*expression);
    return result;
}
} // namespace lemo::catalyst
