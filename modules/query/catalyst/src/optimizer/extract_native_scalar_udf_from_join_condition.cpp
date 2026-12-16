// Apache Spark 4.0.1 optimizer/joins.scala:245-282, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/optimizer/extract_native_scalar_udf_from_join_condition.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <iostream>
namespace lemo::catalyst {
bool ExtractNativeScalarUDFFromJoinCondition::has_unevaluable_native_scalar_udf(
        const Expression::Ptr &expression, const Join &join) {
    return expression->exists([&](const Expression::Ptr &candidate) {
        return NativeScalarUDF::is_native_scalar_udf(candidate) &&
            !can_evaluate(candidate, *join.left()) && !can_evaluate(candidate, *join.right());
    });
}
LogicalPlan::Ptr ExtractNativeScalarUDFFromJoinCondition::apply(const Ptr &plan) const {
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::PYTHON_UDF, TreePattern::JOIN});
    }, unknown_rule_id, [](const Ptr &node) -> std::optional<Ptr> {
        auto access = CurrentAccess::get();
        const auto join = access.cast<const Join>(node);
        if (!join || !join->condition() || !has_unevaluable_native_scalar_udf(*join->condition(), *join)) return {};
        if (!access.cast<const InnerLike>(join->join_type())) {
            throw AnalysisException("UNSUPPORTED_FEATURE.PYTHON_UDF_IN_ON_CLAUSE", "0A000",
                {{"joinType", join->join_type()->sql()}}, join->origin(),
                "Native scalar UDF in the ON clause of a " + join->join_type()->sql() + " join is not supported.");
        }
        Expression::Children udf, rest;
        for (auto predicate : split_conjunctive_predicates(*join->condition())) {
            (has_unevaluable_native_scalar_udf(predicate, *join) ? udf : rest).push_back(predicate);
        }
        const auto conjunction = [&](const Expression::Children &expressions) {
            auto result = expressions.front();
            for (size_t i = 1; i < expressions.size(); ++i)
                result = NodeFactory<And>::make(access, result, expressions[i]);
            return result;
        };
        std::optional<Expression::Ptr> condition;
        if (!rest.empty()) condition = conjunction(rest);
        else std::clog << "The join condition:" << (*join->condition())->simple_string()
            << " of the join plan contains NativeScalarUDF only, it will be moved out and the join plan will be turned to cross join.\n";
        const auto rewritten = NodeFactory<Join>::make(access, join->left(), join->right(),
            join->join_type(), condition, join->hint());
        return NodeFactory<Filter>::make(access, conjunction(udf), rewritten);
    });
}
} // namespace lemo::catalyst
