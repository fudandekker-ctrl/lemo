// Spark 4.0.1 sql/core catalyst/util/V2ExpressionBuilder.scala and
// DataSourceV2Strategy.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/expressions/general_scalar_expression.hpp"
#include "lemo/catalyst/expressions/v2_aggregate_translation.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_true.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_false.hpp"
#include "lemo/catalyst/connector/expressions/filter/logical_predicates.hpp"
namespace lemo::catalyst {
struct ColumnOrField {
    static std::optional<std::vector<std::string>> unapply(Expression::Ptr);
};
// Synchronous owner-local algorithm: it retains no graph, execution callback,
// evaluator or external Root beyond its caller's frame.
class V2ExpressionBuilder final {
public:
    explicit V2ExpressionBuilder(Expression::Ptr expression, bool is_predicate = false,
            std::optional<bool> dont_assert_on_predicate = {}, V2AggregateTranslation::Ptr aggregates = {})
        : expression_(expression), is_predicate_(is_predicate), dont_assert_(dont_assert_on_predicate), aggregates_(aggregates) {
        if (!expression) throw std::invalid_argument("null V2 expression builder input");
    }
    connector::Expression::Ptr build() const;
    connector::filter::PredicatePtr build_predicate() const;
private:
    connector::Expression::Ptr generate(Expression::Ptr, bool is_predicate = false) const;
    connector::Expression::Ptr named(const std::string &, const Expression::Children &,
        const duckdb::LogicalType &, bool is_predicate) const;
    Expression::Ptr expression_;
    bool is_predicate_;
    std::optional<bool> dont_assert_;
    V2AggregateTranslation::Ptr aggregates_;
};
struct PushablePredicate {
    static connector::filter::PredicatePtr unapply(Expression::Ptr,
        std::optional<bool> dont_assert_on_predicate = {});
};
// Mapping keeps the actual translated leaf objects and their original source
// expressions in the caller's frame; logical wrappers are rebuilt recursively.
using V2FilterMapping = std::vector<std::pair<connector::filter::PredicatePtr, Expression::Ptr>>;
connector::filter::PredicatePtr translate_filter_v2(Expression::Ptr,
    std::optional<bool> dont_assert_on_predicate = {});
connector::filter::PredicatePtr translate_filter_v2_with_mapping(Expression::Ptr, V2FilterMapping *,
    std::optional<bool> dont_assert_on_predicate = {});
Expression::Ptr rebuild_expression_from_filter(connector::filter::PredicatePtr, const V2FilterMapping &);
} // namespace lemo::catalyst
