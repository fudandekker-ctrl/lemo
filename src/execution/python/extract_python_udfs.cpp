// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala:35-158, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/python/extract_python_udfs.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <unordered_map>
namespace lemo::execution::python {
using namespace catalyst;
namespace {
LogicalPlan::Named require_named(const Expression::Ptr &expression) {
    const auto named = CurrentAccess::get().cast<const NamedExpression>(expression);
    if (!named) throw CatalystInternalError("Python aggregate extraction lost NamedExpression output", expression->origin());
    return named;
}
bool contains_python_aggregate(const TreePatternBits &bits) {
    return bits.contains_all_patterns({TreePattern::PYTHON_UDF, TreePattern::AGGREGATE});
}
}
bool ExtractPythonUDFFromAggregate::belongs_to_aggregate(const Expression::Ptr &expression,
        const Aggregate &aggregate) {
    if (CurrentAccess::get().cast<const AggregateExpression>(expression)) return true;
    for (auto grouping : aggregate.grouping_expressions())
        if (grouping->semantic_equals(*expression)) return true;
    return false;
}
bool ExtractPythonUDFFromAggregate::has_python_udf_over_aggregate(
        const Expression::Ptr &expression, const Aggregate &aggregate) {
    return expression->exists([&](const Expression::Ptr &candidate) {
        return PythonUDF::is_scalar_python_udf(candidate) &&
            (candidate->references().empty() || candidate->exists([&](const Expression::Ptr &nested) {
                return belongs_to_aggregate(nested, aggregate);
            }));
    });
}
LogicalPlan::Ptr ExtractPythonUDFFromAggregate::extract(const Aggregate &aggregate) {
    auto access = CurrentAccess::get();
    Project::ProjectList projections;
    Aggregate::AggregateList aggregates;
    for (auto expression : aggregate.aggregate_expressions()) {
        if (has_python_udf_over_aggregate(expression, aggregate)) {
            const auto rewritten = expression->transform_down([&](const Expression::Ptr &candidate)
                    -> std::optional<Expression::Ptr> {
                if (!belongs_to_aggregate(candidate, aggregate)) return {};
                auto named = access.cast<const NamedExpression>(candidate);
                if (!named) named = NodeFactory<Alias>::make(access, candidate, "agg");
                // Source deliberately appends every encountered aggregate;
                // there is no canonical deduplication in this rule.
                aggregates.push_back(named);
                return named->to_attribute();
            });
            projections.push_back(require_named(rewritten));
        } else {
            aggregates.push_back(expression);
            projections.push_back(expression->to_attribute());
        }
    }
    const auto child = NodeFactory<Aggregate>::make(access, aggregate.grouping_expressions(),
        std::move(aggregates), aggregate.child(), aggregate.hint());
    return NodeFactory<Project>::make(access, std::move(projections), child);
}
LogicalPlan::Ptr ExtractPythonUDFFromAggregate::apply(const Ptr &plan) const {
    return plan->transform_up_with_pruning(contains_python_aggregate, unknown_rule_id,
        [](const Ptr &node) -> std::optional<Ptr> {
            const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate) return {};
            for (auto expression : aggregate->aggregate_expressions())
                if (has_python_udf_over_aggregate(expression, *aggregate)) return extract(*aggregate);
            return {};
        });
}
bool ExtractGroupingPythonUDFFromAggregate::has_scalar_python_udf(const Expression::Ptr &expression) {
    return expression->exists(PythonUDF::is_scalar_python_udf);
}
LogicalPlan::Ptr ExtractGroupingPythonUDFFromAggregate::extract(const Aggregate &aggregate) {
    auto access = CurrentAccess::get();
    Project::ProjectList projections;
    Expression::Children groups;
    // Stack-local map: canonical structural equality, with original traversal
    // order retained in projections. No collector edge is hidden in a field.
    std::unordered_map<Expression::Ptr, LogicalPlan::Named,
        ExpressionHash, StructuralExpressionEquals> attributes;
    for (auto expression : aggregate.grouping_expressions()) {
        if (has_scalar_python_udf(expression)) {
            groups.push_back(expression->transform_down([&](const Expression::Ptr &candidate)
                    -> std::optional<Expression::Ptr> {
                const auto udf = access.cast<const PythonUDF>(candidate);
                if (!udf) return {};
                // Source asserts the declared UDF flag here, not an invented
                // full-subtree test. PullOutNondeterministic owns preparation.
                if (!udf->udf_deterministic())
                    throw CatalystInternalError("Non-deterministic PythonUDFs should not appear in grouping expression", udf->origin());
                const auto canonical = udf->canonicalized();
                const auto found = attributes.find(canonical);
                if (found != attributes.end()) return found->second;
                const auto alias = NodeFactory<Alias>::make(access, udf, "groupingPythonUDF");
                projections.push_back(alias);
                const auto attribute = alias->to_attribute();
                attributes.emplace(canonical, attribute);
                return attribute;
            }));
        } else groups.push_back(expression);
    }
    Aggregate::AggregateList aggregates;
    for (auto expression : aggregate.aggregate_expressions()) {
        const auto rewritten = expression->transform_up([&](const Expression::Ptr &candidate)
                -> std::optional<Expression::Ptr> {
            const auto udf = access.cast<const PythonUDF>(candidate);
            if (!udf || !udf->udf_deterministic()) return {};
            const auto found = attributes.find(udf->canonicalized());
            return found == attributes.end() ? std::optional<Expression::Ptr>{} :
                std::optional<Expression::Ptr>{found->second};
        });
        aggregates.push_back(require_named(rewritten));
    }
    // Alias results precede every original child output, including duplicates;
    // this is source column order, not a set union or attribute-id sort.
    for (auto attribute : aggregate.child()->output()) projections.push_back(attribute);
    const auto child = NodeFactory<Project>::make(access, std::move(projections), aggregate.child());
    return NodeFactory<Aggregate>::make(access, std::move(groups), std::move(aggregates), child, aggregate.hint());
}
LogicalPlan::Ptr ExtractGroupingPythonUDFFromAggregate::apply(const Ptr &plan) const {
    return plan->transform_up_with_pruning(contains_python_aggregate, unknown_rule_id,
        [](const Ptr &node) -> std::optional<Ptr> {
            const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate) return {};
            for (auto expression : aggregate->grouping_expressions())
                if (has_scalar_python_udf(expression)) return extract(*aggregate);
            return {};
        });
}
} // namespace lemo::execution::python
