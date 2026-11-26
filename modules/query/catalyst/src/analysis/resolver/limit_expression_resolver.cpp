// Apache Spark 4.0.1 LimitExpressionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/limit_expression_resolver.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
namespace lemo::catalyst {
Expression::Ptr LimitExpressionResolver::resolve(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null LimitExpressionResolver expression");
    validate_limit_expression(expression, "limit");
    return expression;
}
void LimitExpressionResolver::validate_limit_expression(const Expression::Ptr &expression, const std::string &name) const {
    const auto reject = [&](const std::string &condition, std::map<std::string, std::string> parameters = {}) {
        parameters.emplace("name", name);
        parameters.emplace("expr", "\"" + to_pretty_sql(expression) + "\"");
        throw AnalysisException("INVALID_LIMIT_LIKE_EXPRESSION." + condition, "42K0E", std::move(parameters),
            expression->origin(), "Invalid limit expression: " + condition);
    };
    if (!expression->foldable()) reject("IS_UNFOLDABLE");
    if (expression->data_type() != duckdb::LogicalType::INTEGER)
        reject("DATA_TYPE", {{"dataType", "\"" + expression->data_type().ToString() + "\""}});
    const auto native = evaluator();
    if (!native) throw UnsupportedAnalysisPath("LimitExpressionResolver native constant evaluator is not configured");
    // Exactly one native evaluation, after foldability/type validation. The
    // original expression is returned unchanged, not replaced with a Literal.
    const auto result = native(expression);
    if (const auto error = result.error()) std::rethrow_exception(error);
    const auto value = result.value();
    if (!value) throw UnsupportedAnalysisPath("LimitExpressionResolver native expression evaluation unavailable");
    if (!value->type().EqualsIncludingCollation(expression->data_type()))
        throw CatalystInternalError("Native limit evaluation type differs from expression", expression->origin());
    if (value->IsNull()) reject("IS_NULL");
    if (value->GetValue<int32_t>() < 0) reject("IS_NEGATIVE", {{"v", value->ToSQLString()}});
}
} // namespace lemo::catalyst
