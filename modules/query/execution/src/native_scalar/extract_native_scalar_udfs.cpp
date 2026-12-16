// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/native_scalar/extract_native_scalar_udfs.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/native_scalar_eval.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include <unordered_map>
namespace lemo::execution::native_scalar {
using namespace catalyst;
namespace {
LogicalPlan::Named require_named(const Expression::Ptr &expression) {
    const auto named = CurrentAccess::get().cast<const NamedExpression>(expression);
    if (!named) throw CatalystInternalError("Native scalar aggregate extraction lost NamedExpression output", expression->origin());
    return named;
}
bool contains_python_aggregate(const TreePatternBits &bits) {
    return bits.contains_all_patterns({TreePattern::PYTHON_UDF, TreePattern::AGGREGATE});
}
}
bool ExtractNativeScalarUDFFromAggregate::belongs_to_aggregate(const Expression::Ptr &expression,
        const Aggregate &aggregate) {
    if (CurrentAccess::get().cast<const AggregateExpression>(expression)) return true;
    for (auto grouping : aggregate.grouping_expressions())
        if (grouping->semantic_equals(*expression)) return true;
    return false;
}
bool ExtractNativeScalarUDFFromAggregate::has_native_scalar_udf_over_aggregate(
        const Expression::Ptr &expression, const Aggregate &aggregate) {
    return expression->exists([&](const Expression::Ptr &candidate) {
        return NativeScalarUDF::is_native_scalar_udf(candidate) &&
            (candidate->references().empty() || candidate->exists([&](const Expression::Ptr &nested) {
                return belongs_to_aggregate(nested, aggregate);
            }));
    });
}
LogicalPlan::Ptr ExtractNativeScalarUDFFromAggregate::extract(const Aggregate &aggregate) {
    auto access = CurrentAccess::get();
    Project::ProjectList projections;
    Aggregate::AggregateList aggregates;
    for (auto expression : aggregate.aggregate_expressions()) {
        if (has_native_scalar_udf_over_aggregate(expression, aggregate)) {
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
LogicalPlan::Ptr ExtractNativeScalarUDFFromAggregate::apply(const Ptr &plan) const {
    return plan->transform_up_with_pruning(contains_python_aggregate, unknown_rule_id,
        [](const Ptr &node) -> std::optional<Ptr> {
            const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate) return {};
            for (auto expression : aggregate->aggregate_expressions())
                if (has_native_scalar_udf_over_aggregate(expression, *aggregate)) return extract(*aggregate);
            return {};
        });
}
bool ExtractGroupingNativeScalarUDFFromAggregate::has_native_scalar_udf(const Expression::Ptr &expression) {
    return expression->exists(NativeScalarUDF::is_native_scalar_udf);
}
LogicalPlan::Ptr ExtractGroupingNativeScalarUDFFromAggregate::extract(const Aggregate &aggregate) {
    auto access = CurrentAccess::get();
    Project::ProjectList projections;
    Expression::Children groups;
    // Stack-local map: canonical structural equality, with original traversal
    // order retained in projections. No collector edge is hidden in a field.
    std::unordered_map<Expression::Ptr, LogicalPlan::Named,
        ExpressionHash, StructuralExpressionEquals> attributes;
    for (auto expression : aggregate.grouping_expressions()) {
        if (has_native_scalar_udf(expression)) {
            groups.push_back(expression->transform_down([&](const Expression::Ptr &candidate)
                    -> std::optional<Expression::Ptr> {
                const auto udf = access.cast<const NativeScalarUDF>(candidate);
                if (!udf) return {};
                // Source asserts the declared UDF flag here, not an invented
                // full-subtree test. PullOutNondeterministic owns preparation.
                if (!udf->udf_deterministic())
                    throw CatalystInternalError("Non-deterministic native scalar UDFs should not appear in grouping expression", udf->origin());
                const auto canonical = udf->canonicalized();
                const auto found = attributes.find(canonical);
                if (found != attributes.end()) return found->second;
                const auto alias = NodeFactory<Alias>::make(access, udf, "groupingNativeScalarUDF");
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
            const auto udf = access.cast<const NativeScalarUDF>(candidate);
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
LogicalPlan::Ptr ExtractGroupingNativeScalarUDFFromAggregate::apply(const Ptr &plan) const {
    return plan->transform_up_with_pruning(contains_python_aggregate, unknown_rule_id,
        [](const Ptr &node) -> std::optional<Ptr> {
            const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate) return {};
            for (auto expression : aggregate->grouping_expressions())
                if (has_native_scalar_udf(expression)) return extract(*aggregate);
            return {};
        });
}
namespace {
Expression::Ptr canonicalize_deterministic(PlanningBorrow<const NativeScalarUDF> udf) {
    return udf->deterministic() ? udf->canonicalized() : Expression::Ptr(udf);
}
bool has_scalar_udf(const Expression::Ptr &expression) {
    return expression->exists(NativeScalarUDF::is_native_scalar_udf);
}
bool same_output(const LogicalPlan::Attributes &left, const LogicalPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
}
bool ExtractNativeScalarUDFs::can_evaluate_native_scalar(PlanningBorrow<const NativeScalarUDF> udf) const {
    auto access = CurrentAccess::get();
    for (;;) {
        const auto children = udf->children();
        if (children.size() == 1) {
            if (const auto nested = access.cast<const NativeScalarUDF>(children.front())) {
                udf = nested; continue;
            }
        }
        for (auto child : children) if (has_scalar_udf(child)) return false;
        return true;
    }
}
std::vector<Expression::Ptr> ExtractNativeScalarUDFs::collect_evaluable_udfs(const LogicalPlan &plan) const {
    auto access = CurrentAccess::get();
    std::vector<Expression::Ptr> result;
    std::function<void(const Expression::Ptr &)> collect;
    collect = [&](const Expression::Ptr &expression) {
        const auto udf = access.cast<const NativeScalarUDF>(expression);
        if (udf && NativeScalarUDF::is_native_scalar_udf(udf) && can_evaluate_native_scalar(udf)) {
            result.push_back(udf); return;
        }
        for (auto child : expression->children()) collect(child);
    };
    for (auto expression : plan.expressions()) collect(expression);
    return result;
}
LogicalPlan::Ptr ExtractNativeScalarUDFs::extract(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    NativeScalarEval::UDFs udfs;
    const auto inputs = plan->input_set();
    for (auto expression : ExpressionSet(collect_evaluable_udfs(*plan)).iterator()) {
        if (expression->references().subset_of(inputs))
            udfs.push_back(access.cast<const NativeScalarUDF>(expression));
    }
    if (udfs.empty()) return plan;
    std::unordered_map<Expression::Ptr, Expression::Ptr, ExpressionHash, StructuralExpressionEquals> attributes;
    LogicalPlan::Children children;
    for (auto child : plan->children()) {
        NativeScalarEval::UDFs valid;
        const auto output = child->output_set();
        for (auto udf : udfs) if (udf->references().subset_of(output)) valid.push_back(udf);
        if (valid.empty()) { children.push_back(child); continue; }
        LogicalPlan::Attributes results;
        for (size_t i = 0; i < valid.size(); ++i) {
            const auto udf = valid[i];
            if (!NativeScalarUDF::is_native_scalar_udf(udf))
                throw std::invalid_argument("Can only extract native scalar UDFs");
            results.push_back(NodeFactory<AttributeReference>::make(access,
                "nativeScalarUDF" + std::to_string(i), udf->data_type(), true, Metadata{},
                ExprId::new_expr_id(), std::vector<std::string>{}, udf->type_annotations()));
        }
        const auto evaluation = NodeFactory<NativeScalarEval>::make(access, valid, results, child);
        for (size_t i = 0; i < valid.size(); ++i)
            attributes.insert_or_assign(canonicalize_deterministic(valid[i]), results[i]);
        children.push_back(evaluation);
    }
    for (auto udf : udfs) if (!attributes.count(canonicalize_deterministic(udf)))
        throw CatalystInternalError("Invalid NativeScalarUDF " + udf->simple_string() +
            ", requires attributes from more than one child.", plan->origin());
    const auto rewritten = plan->with_new_children(std::move(children))->transform_expressions(
        [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto udf = access.cast<const NativeScalarUDF>(expression);
            if (!udf) return {};
            const auto found = attributes.find(canonicalize_deterministic(udf));
            return found == attributes.end() ? std::optional<Expression::Ptr>{} : std::optional<Expression::Ptr>{found->second};
        });
    const auto next = extract(rewritten);
    if (same_output(next->output(), plan->output())) return next;
    Project::ProjectList output;
    for (auto attribute : plan->output()) output.push_back(attribute);
    return NodeFactory<Project>::make(access, std::move(output), next);
}
LogicalPlan::Ptr ExtractNativeScalarUDFs::apply(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    if (const auto subquery = access.cast<const Subquery>(plan); subquery && subquery->correlated()) return plan;
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PYTHON_UDF);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (access.cast<const NativeScalarEval>(node)) return node;
        return extract(node);
    });
}
} // namespace lemo::execution::native_scalar
