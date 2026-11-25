// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/execution/python/extract_python_udfs.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/python_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include <iostream>
#include <set>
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
namespace {
Expression::Ptr canonicalize_deterministic(PlanningBorrow<const PythonUDF> udf) {
    return udf->deterministic() ? udf->canonicalized() : Expression::Ptr(udf);
}
bool has_scalar_udf(const Expression::Ptr &expression) {
    return expression->exists(PythonUDF::is_scalar_python_udf);
}
bool same_output(const LogicalPlan::Attributes &left, const LogicalPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
}
int32_t ExtractPythonUDFs::correct_eval_type(PlanningBorrow<const PythonUDF> udf) const {
    if (udf->eval_type() != 101) return udf->eval_type();
    auto access = CurrentAccess::get();
    const auto types = access.local(types_);
    // Unknown native classification must not masquerade as "no UDT" and select
    // an incompatible Arrow path. The optional type plugin owns this fact.
    if (!types) throw CatalystInternalError("Arrow PythonUDF requires native UDT type classification", udf->origin());
    if (types->contains_udt(udf->result_type())) return 100;
    for (auto child : udf->children())
        if (types->contains_udt(AnnotatedType(child->data_type(), child->type_annotations()))) return 100;
    return 101;
}
bool ExtractPythonUDFs::can_evaluate_in_python(PlanningBorrow<const PythonUDF> udf) const {
    auto access = CurrentAccess::get();
    for (;;) {
        const auto children = udf->children();
        if (children.size() == 1) {
            if (const auto nested = access.cast<const PythonUDF>(children.front())) {
                if (correct_eval_type(udf) != correct_eval_type(nested)) return false;
                udf = nested; continue;
            }
        }
        for (auto child : children) if (has_scalar_udf(child)) return false;
        return true;
    }
}
std::vector<Expression::Ptr> ExtractPythonUDFs::collect_evaluable_udfs(const LogicalPlan &plan) const {
    auto access = CurrentAccess::get();
    std::optional<int32_t> first_type;
    std::vector<Expression::Ptr> result;
    std::function<void(const Expression::Ptr &)> collect;
    collect = [&](const Expression::Ptr &expression) {
        const auto udf = access.cast<const PythonUDF>(expression);
        if (udf && PythonUDF::is_scalar_python_udf(udf) && can_evaluate_in_python(udf)) {
            const auto type = correct_eval_type(udf);
            if (!first_type) { first_type = type; result.push_back(udf); return; }
            if (type != 204 && type == *first_type) { result.push_back(udf); return; }
        }
        for (auto child : expression->children()) collect(child);
    };
    for (auto expression : plan.expressions()) collect(expression);
    return result;
}
LogicalPlan::Ptr ExtractPythonUDFs::extract(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    BaseEvalPython::UDFs udfs;
    const auto inputs = plan->input_set();
    for (auto expression : ExpressionSet(collect_evaluable_udfs(*plan)).iterator()) {
        if (expression->references().subset_of(inputs))
            udfs.push_back(access.cast<const PythonUDF>(expression));
    }
    if (udfs.empty()) return plan;
    std::unordered_map<Expression::Ptr, Expression::Ptr, ExpressionHash, StructuralExpressionEquals> attributes;
    LogicalPlan::Children children;
    for (auto child : plan->children()) {
        BaseEvalPython::UDFs valid;
        const auto output = child->output_set();
        for (auto udf : udfs) if (udf->references().subset_of(output)) valid.push_back(udf);
        if (valid.empty()) { children.push_back(child); continue; }
        LogicalPlan::Attributes results;
        std::set<int32_t> eval_types;
        bool fallback = false;
        for (size_t i = 0; i < valid.size(); ++i) {
            const auto udf = valid[i];
            if (!PythonUDF::is_scalar_python_udf(udf))
                throw std::invalid_argument("Can only extract scalar vectorized udf or sql batch udf");
            results.push_back(NodeFactory<AttributeReference>::make(access,
                "pythonUDF" + std::to_string(i), udf->data_type(), true, Metadata{},
                ExprId::new_expr_id(), std::vector<std::string>{}, udf->type_annotations()));
            eval_types.insert(correct_eval_type(udf));
            fallback = fallback || udf->eval_type() != 100;
        }
        if (eval_types.size() != 1) {
            std::string types;
            for (auto type : eval_types) { if (!types.empty()) types += ','; types += std::to_string(type); }
            throw CatalystInternalError("Expected udfs have the same evalType but got different evalTypes: " + types, plan->origin());
        }
        const auto eval_type = *eval_types.begin();
        Ptr evaluation;
        switch (eval_type) {
        case 100:
            if (fallback) std::clog << "Arrow optimization disabled due to UDT input or return type. Falling back to non-Arrow-optimized UDF execution.\n";
            evaluation = NodeFactory<BatchEvalPython>::make(access, valid, results, child); break;
        case 101: case 200: case 204:
            evaluation = NodeFactory<ArrowEvalPython>::make(access, valid, results, child, eval_type); break;
        default: throw CatalystInternalError("Unexpected UDF evalType", plan->origin());
        }
        for (size_t i = 0; i < valid.size(); ++i)
            attributes.insert_or_assign(canonicalize_deterministic(valid[i]), results[i]);
        children.push_back(evaluation);
    }
    for (auto udf : udfs) if (!attributes.count(canonicalize_deterministic(udf)))
        throw CatalystInternalError("Invalid PythonUDF " + udf->simple_string() +
            ", requires attributes from more than one child.", plan->origin());
    const auto rewritten = plan->with_new_children(std::move(children))->transform_expressions(
        [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto udf = access.cast<const PythonUDF>(expression);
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
LogicalPlan::Ptr ExtractPythonUDFs::apply(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    if (const auto subquery = access.cast<const Subquery>(plan); subquery && subquery->correlated()) return plan;
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PYTHON_UDF);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (access.cast<const BatchEvalPython>(node) || access.cast<const ArrowEvalPython>(node)) return node;
        return extract(node);
    });
}
LogicalPlan::Ptr ExtractPythonUDTFs::apply(const Ptr &plan) const {
    auto access = CurrentAccess::get();
    if (const auto subquery = access.cast<const Subquery>(plan); subquery && subquery->correlated()) return plan;
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::GENERATE);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        const auto generate = access.cast<const Generate>(node);
        if (!generate) return {};
        const auto function = access.cast<const PythonUDTF>(generate->generator());
        if (!function) return {};
        switch (function->eval_type()) {
        case 300: return NodeFactory<BatchEvalPythonUDTF>::make(access, function,
            generate->required_child_output(), generate->generator_output(), generate->child());
        case 301: return NodeFactory<ArrowEvalPythonUDTF>::make(access, function,
            generate->required_child_output(), generate->generator_output(), generate->child(), function->eval_type());
        default: throw CatalystInternalError("Unexpected PythonUDTF evalType: " + std::to_string(function->eval_type()), function->origin());
        }
    });
}
} // namespace lemo::execution::python
