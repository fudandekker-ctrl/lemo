#include "merge_count_branches.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <algorithm>
#include <limits>

namespace lemo {
namespace {
namespace c = catalyst;
using Plan = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Terms = c::Expression::Children;
using Inputs = std::vector<execution::PlanningBorrow<const NativeFixedInput>>;
constexpr size_t max_branches = 16;

bool product(const c::Join &join) {
    auto access = c::CurrentAccess::get();
    if (!access.cast<const c::Inner>(join.join_type()) || !join.hint().is_empty()) return false;
    const auto condition = join.condition();
    if (!condition) return true;
    const auto literal = access.cast<const c::Literal>(*condition);
    return literal && literal->data_type() == duckdb::LogicalType::BOOLEAN &&
        !literal->value().IsNull() && literal->value().GetValue<bool>();
}

// Before predicate pushdown, native FROM lists are products with the join
// equalities still in WHERE. Compare the ordered leaves of those products.
bool collect_inputs(const Plan &node, Inputs &inputs) {
    auto access = c::CurrentAccess::get();
    if (const auto join = access.cast<const c::Join>(node))
        return product(*join) && collect_inputs(join->left(), inputs) && collect_inputs(join->right(), inputs);
    const auto alias = access.cast<const c::SubqueryAlias>(node);
    if (!alias) return false;
    const auto relation = access.cast<const c::DataSourceRelation>(alias->child());
    if (!relation) return false;
    const auto table = access.cast<const NativeQueryTable>(relation->table());
    if (!table) return false;
    const auto &source = *table;
    if (typeid(source) != typeid(NativeQueryTable)) return false;
    const auto input = native_fixed_read_input(*table, relation->options());
    if (!input || !input->definition().snapshot || input->definition().snapshot->catalog_revision <= 0)
        return false;
    inputs.push_back(input);
    return true;
}

// A predicate can now be evaluated on rows admitted by another branch.
// Admit only total, deterministic comparisons and Boolean combinations.
// The sole arithmetic exception proves that literal INTEGER addition fits;
// the original bound expression still performs the actual calculation.
bool safe_term(const Expr &expr) {
    auto access = c::CurrentAccess::get();
    if (access.cast<const c::Literal>(expr) || access.cast<const c::AttributeReference>(expr))
        return expr->data_type().IsIntegral() || expr->data_type() == duckdb::LogicalType::VARCHAR;
    if (const auto add = access.cast<const c::Add>(expr)) {
        const auto lhs = access.cast<const c::Literal>(add->left());
        const auto rhs = access.cast<const c::Literal>(add->right());
        if (!lhs || !rhs || !add->binding_matches_input() || lhs->nullable() || rhs->nullable() ||
                lhs->data_type() != duckdb::LogicalType::INTEGER || rhs->data_type() != duckdb::LogicalType::INTEGER ||
                add->data_type() != duckdb::LogicalType::INTEGER) return false;
        const int64_t sum = int64_t(lhs->value().GetValue<int32_t>()) + rhs->value().GetValue<int32_t>();
        return sum >= std::numeric_limits<int32_t>::min() && sum <= std::numeric_limits<int32_t>::max();
    }
    if (const auto cast = access.cast<const c::Cast>(expr))
        return cast->binding_matches_input() && !cast->throwable() && safe_term(cast->child());
    if (const auto cmp = access.cast<const c::BinaryComparison>(expr)) {
        if (!cmp->binding_matches_input() || cmp->native_binding()->can_throw) return false;
    } else if (!access.cast<const c::And>(expr) && !access.cast<const c::Or>(expr)) return false;
    for (const auto &child : expr->children()) if (!safe_term(child)) return false;
    return true;
}

struct Branch {
    Plan input;
    Inputs sources;
    Terms terms;
    execution::PlanningBorrow<const c::AggregateExpression> count;
    execution::PlanningBorrow<const c::Alias> field;
};

bool read_branch(const Plan &plan, Branch &branch) {
    auto access = c::CurrentAccess::get();
    const auto alias = access.cast<const c::SubqueryAlias>(plan);
    if (!alias) return false;
    const auto project = access.cast<const c::Project>(alias->child());
    if (!project || project->project_list().size() != 1) return false;
    const auto aggregate = access.cast<const c::Aggregate>(project->child());
    if (!aggregate || aggregate->hint() || !aggregate->grouping_expressions().empty() ||
            aggregate->aggregate_expressions().size() != 1) return false;
    branch.field = access.cast<const c::Alias>(project->project_list().front());
    if (!branch.field || !branch.field->child()->fast_equals(*aggregate->output().front())) return false;
    const auto result = access.cast<const c::Alias>(aggregate->aggregate_expressions().front());
    if (!result) return false;
    branch.count = access.cast<const c::AggregateExpression>(result->child());
    if (!branch.count || branch.count->mode() != c::AggregateMode::Complete || branch.count->filter() ||
            branch.count->is_distinct() || native_count_role(*branch.count->aggregate_function()) != NativeCountRole::Star)
        return false;
    const auto filter = access.cast<const c::Filter>(aggregate->child());
    if (!filter || !filter->condition()->deterministic() || !safe_term(filter->condition())) return false;
    branch.input = filter->child();
    if (!collect_inputs(branch.input, branch.sources)) return false;
    branch.terms = c::PredicateHelper::split_conjunctive_predicates(filter->condition());
    return true;
}

// Varying a join predicate can turn equijoins into a Cartesian product.
// All residuals together must refer to just one occurrence of a fixed input.
bool local_to_one_input(const Plan &plan, const c::AttributeSet &references) {
    auto access = c::CurrentAccess::get();
    if (const auto join = access.cast<const c::Join>(plan))
        return local_to_one_input(join->left(), references) || local_to_one_input(join->right(), references);
    return references.subset_of(plan->output_set());
}

bool align(Branch &branch, const Branch &first) {
    if (branch.sources != first.sources || branch.terms.size() != first.terms.size()) return false;
    const auto source = branch.input->output(), target = first.input->output();
    if (source.size() != target.size()) return false;
    c::AttributeMap<c::AttributePtr>::Entries entries;
    for (size_t i = 0; i < source.size(); ++i) {
        if (source[i]->nullable() != target[i]->nullable() ||
                !source[i]->data_type().EqualsIncludingCollation(target[i]->data_type()) ||
                !c::same_type_annotations(source[i]->type_annotations(), target[i]->type_annotations())) return false;
        entries.emplace_back(source[i], target[i]);
    }
    auto access = c::CurrentAccess::get();
    const c::AttributeMap<c::AttributePtr> mapping(std::move(entries));
    bool mapped = true;
    for (auto &term : branch.terms) {
        term = term->transform([&](const Expr &node) -> std::optional<Expr> {
            if (const auto attr = access.cast<const c::AttributeReference>(node)) {
                const auto replacement = mapping.get(*attr);
                if (!replacement) mapped = false;
                else return *replacement;
            }
            return {};
        });
        if (!mapped || !term->resolved()) return false;
    }
    return true;
}

struct Predicates : c::PredicateHelper {
    template<class T> static Expr combine(Terms parts) {
        return build_balanced_predicate(std::move(parts), [](const Expr &a, const Expr &b) -> Expr {
            auto access = c::CurrentAccess::get();
            return c::NodeFactory<T>::make(access, a, b);
        });
    }
};
} // namespace

MergeCountBranches::Ptr MergeCountBranches::apply(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto root = access.cast<const c::Project>(plan);
    if (!root) return plan;
    auto node = root->child();
    std::vector<Plan> leaves;
    while (const auto join = access.cast<const c::Join>(node)) {
        if (leaves.size() >= max_branches - 1 || !product(*join)) return plan;
        leaves.push_back(join->right());
        node = join->left();
    }
    if (leaves.empty()) return plan;
    leaves.push_back(node);
    std::reverse(leaves.begin(), leaves.end());
    std::vector<Branch> branches(leaves.size());
    const auto &first = branches.front();
    for (size_t i = 0; i < leaves.size(); ++i)
        if (!read_branch(leaves[i], branches[i]) || (i && !align(branches[i], first))) return plan;

    Terms common, filters;
    std::vector<Terms> residuals(branches.size());
    for (size_t i = 0; i < first.terms.size(); ++i) {
        const auto &term = first.terms[i];
        if (std::all_of(branches.begin() + 1, branches.end(), [&](const auto &arm) {
            return term->fast_equals(*arm.terms[i]);
        })) common.push_back(term);
        else for (size_t j = 0; j < branches.size(); ++j) residuals[j].push_back(branches[j].terms[i]);
    }
    if (residuals.front().empty()) return plan;
    const auto outputs = root->child()->output();
    c::Aggregate::AggregateList fields;
    for (size_t i = 0; i < branches.size(); ++i) {
        const auto &branch = branches[i];
        const auto guard = Predicates::combine<c::And>(std::move(residuals[i]));
        filters.push_back(guard);
        const auto value = c::NodeFactory<c::AggregateExpression>::make(access, branch.count->aggregate_function(),
            c::AggregateMode::Complete, false, guard, branch.count->result_id());
        const auto field = c::NodeFactory<c::Alias>::make(access, value, outputs[i]->name(), outputs[i]->expr_id(),
            outputs[i]->qualifier(), branch.field->explicit_metadata(), branch.field->non_inheritable_metadata_keys());
        if (!field->to_attribute()->fast_equals(*outputs[i])) return plan;
        fields.push_back(field);
    }
    // Preserve filtering before the join. Overlapping windows must still
    // increment each matching counter, and UNKNOWN must increment none.
    const auto references = c::AttributeSet::from_expressions(filters);
    if (references.empty() || !local_to_one_input(first.input, references)) return plan;
    common.push_back(Predicates::combine<c::Or>(std::move(filters)));
    const auto input = c::NodeFactory<c::Filter>::make(access, Predicates::combine<c::And>(std::move(common)), first.input);
    const auto combined = c::NodeFactory<c::Aggregate>::make(access, Terms{}, std::move(fields), input);
    if (!combined->resolved()) return plan;
    return root->with_new_children({combined});
}
} // namespace lemo
