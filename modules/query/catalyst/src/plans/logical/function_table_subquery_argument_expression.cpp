// Fixed Spark 4.0.1 FunctionTableSubqueryArgumentExpression.scala; Apache 2.0.
#include "lemo/catalyst/expressions/function_table_subquery_argument_expression.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include <limits>
namespace lemo::catalyst {
namespace {
template<class T> std::vector<cppgc::Member<const T>> store_nodes(PlanningOwnerAccess &access,
        const std::vector<PlanningBorrow<const T>> &nodes) {
    std::vector<cppgc::Member<const T>> result;
    for (auto node : nodes) {
        if (!node) throw std::invalid_argument("null TABLE argument property");
        result.push_back(access.member(node));
    }
    return result;
}
template<class T> int64_t last_index(const std::vector<PlanningBorrow<const T>> &values, const Expression::Ptr &expression) {
    for (size_t i = values.size(); i > 0; --i) if (values[i - 1]->fast_equals(*expression)) return int64_t(i - 1);
    return -1;
}
int32_t source_index(size_t value) {
    if (value > size_t(std::numeric_limits<int32_t>::max())) throw std::overflow_error("TABLE argument index exceeds source Int domain");
    return int32_t(value);
}
template<class T> bool same_nodes(const std::vector<PlanningBorrow<const T>> &left,
        const std::vector<PlanningBorrow<const T>> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
}
FunctionTableSubqueryArgumentExpression::GCArgs FunctionTableSubqueryArgumentExpression::prepare(
        PlanningOwnerAccess &access, PlanPtr plan, Expressions outer, ExprId id,
        Expressions partition, bool single, SortOrder::Ordering order, Selected selected) {
    if (single && !partition.empty()) throw std::invalid_argument("WITH SINGLE PARTITION is mutually exclusive with PARTITION BY");
    auto base = prepare_base(access, plan, std::move(outer), id, Expressions{}, std::shared_ptr<const HintInfo>{});
    auto partitions = store_nodes(access, partition);
    auto orders = store_nodes(access, order);
    auto selections = store_nodes(access, selected);
    return {std::move(base), LocalFields({std::move(partitions), single, std::move(orders), std::move(selections)})};
}
Expression::Children FunctionTableSubqueryArgumentExpression::partition_by_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, fields_.get<0>());
}
SortOrder::Ordering FunctionTableSubqueryArgumentExpression::order_by_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<2>());
}
FunctionTableSubqueryArgumentExpression::Selected FunctionTableSubqueryArgumentExpression::selected_input_expressions() const {
    auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const TableFunctionSelectedExpression>>>::read(access, fields_.get<3>());
}
FunctionTableSubqueryArgumentExpression::Aliases FunctionTableSubqueryArgumentExpression::extra_projected_partitioning_expressions() const {
    auto access = CurrentAccess::get();
    if (!cache_.get<0>()) {
        std::vector<cppgc::Member<const Alias>> aliases;
        const auto output = plan()->output(); const bool selecting = !fields_.get<3>().empty();
        for (auto expression : partition_by_expressions()) {
            if (last_index(output, expression) < 0 || selecting) {
                auto alias = NodeFactory<Alias>::make(access, expression, "partition_by_" + std::to_string(aliases.size()));
                aliases.push_back(access.member(alias));
            }
        }
        cache_.get<0>() = std::move(aliases);
    }
    return FieldRead<std::vector<cppgc::Member<const Alias>>>::read(access, *cache_.get<0>());
}
std::vector<int32_t> FunctionTableSubqueryArgumentExpression::partitioning_expression_indexes() const {
    if (!cache_.get<1>()) {
        std::vector<int32_t> indexes;
        const auto output = plan()->output(); const auto extra = extra_projected_partitioning_expressions();
        for (auto expression : partition_by_expressions()) {
            const auto original = last_index(output, expression);
            if (original >= 0) { indexes.push_back(source_index(size_t(original))); continue; }
            // Scala toMap retains the last duplicate extra expression.
            int64_t found = -1;
            for (size_t i = extra.size(); i > 0; --i)
                if (extra[i - 1]->child()->fast_equals(*expression)) { found = int64_t(i - 1); break; }
            if (found < 0) throw std::logic_error("TABLE partition expression has no projected occurrence");
            indexes.push_back(source_index(output.size() + size_t(found)));
        }
        cache_.get<1>() = std::move(indexes);
    }
    return *cache_.get<1>();
}
FunctionTableSubqueryArgumentExpression::PlanPtr FunctionTableSubqueryArgumentExpression::evaluable(
        BindStruct bind_struct, PartitionExpressionOptions options) const {
    auto access = CurrentAccess::get();
    if (cache_.get<2>()) return access.local(*cache_.get<2>());
    auto subquery = plan(); const auto extra = extra_projected_partitioning_expressions();
    if (!fields_.get<0>().empty()) {
        Project::ProjectList projects;
        for (auto attribute : subquery->output()) projects.push_back(attribute);
        for (auto alias : extra) projects.push_back(alias);
        subquery = NodeFactory<Project>::make(access, std::move(projects), subquery);
        const auto output = subquery->output(); Expressions keys; SortOrder::Ordering order;
        for (auto index : partitioning_expression_indexes()) {
            const auto attribute = output.at(size_t(index)); keys.push_back(attribute);
            order.push_back(NodeFactory<SortOrder>::make(access, attribute, SortDirection::ascending()));
        }
        const auto explicit_order = order_by_expressions(); order.insert(order.end(), explicit_order.begin(), explicit_order.end());
        subquery = NodeFactory<RepartitionByExpression>::make(access, std::move(keys), subquery,
            std::optional<int32_t>{}, std::optional<int64_t>{}, options);
        subquery = NodeFactory<Sort>::make(access, std::move(order), false, subquery);
    }
    if (with_single_partition()) {
        subquery = NodeFactory<Repartition>::make(access, 1, true, subquery);
        if (!fields_.get<2>().empty()) subquery = NodeFactory<Sort>::make(access, order_by_expressions(), false, subquery);
    }
    if (!fields_.get<3>().empty()) {
        Project::ProjectList projects;
        for (auto selected : selected_input_expressions()) {
            if (selected->alias()) projects.push_back(NodeFactory<Alias>::make(access, selected->expression(), *selected->alias()));
            else if (auto attribute = access.cast<const Attribute>(selected->expression())) projects.push_back(attribute);
            else throw AnalysisException("UDTF_INVALID_REQUESTED_SELECTED_EXPRESSION_FROM_ANALYZE_METHOD_REQUIRES_ALIAS", "",
                {{"expression", selected->expression()->sql()}}, selected->expression()->origin(), "UDTF select expression requires an alias");
        }
        for (auto alias : extra) projects.push_back(alias);
        subquery = NodeFactory<Project>::make(access, std::move(projects), subquery);
    }
    Expressions values; for (auto attribute : subquery->output()) values.push_back(attribute);
    auto structure = CreateStruct::apply(std::move(values));
    if (bind_struct && structure->children_resolved()) {
        const auto bound = bind_struct(structure);
        if (!bound || !bound->binding_matches_input() || bound->children().size() != structure->children().size())
            throw std::logic_error("TABLE argument native STRUCT binding is not qualified");
        for (size_t i = 0; i < bound->children().size(); ++i)
            if (!bound->children()[i]->fast_equals(*structure->children()[i]))
                throw std::logic_error("TABLE argument native STRUCT binding changed field identity/order");
        structure = bound;
    }
    auto result = NodeFactory<Project>::make(access,
        Project::ProjectList{NodeFactory<Alias>::make(access, structure, "c")}, subquery);
    cache_.get<2>() = access.member(result); return result;
}
PlanningBorrow<const FunctionTableSubqueryArgumentExpression> FunctionTableSubqueryArgumentExpression::with_plan_and_outer_attrs(
        PlanPtr next, Expressions outer) const {
    auto access = CurrentAccess::get();
    return NodeFactory<FunctionTableSubqueryArgumentExpression>::make(access, next, std::move(outer), expr_id(),
        partition_by_expressions(), with_single_partition(), order_by_expressions(), selected_input_expressions());
}
PlanningBorrow<const FunctionTableSubqueryArgumentExpression> FunctionTableSubqueryArgumentExpression::with_properties(
        Expressions partition, bool single, SortOrder::Ordering order, Selected selected) const {
    auto access = CurrentAccess::get();
    return NodeFactory<FunctionTableSubqueryArgumentExpression>::make(access, plan(), outer_attrs(), expr_id(),
        std::move(partition), single, std::move(order), std::move(selected));
}
PlanningBorrow<const PlanExpression<LogicalPlan>> FunctionTableSubqueryArgumentExpression::with_new_plan(PlanPtr next) const {
    return with_plan_and_outer_attrs(next, outer_attrs());
}
PlanningBorrow<const SubqueryExpression<LogicalPlan>> FunctionTableSubqueryArgumentExpression::with_new_outer_attrs(Expressions outer) const {
    return with_plan_and_outer_attrs(plan(), std::move(outer));
}
PlanningBorrow<const SubqueryExpression<LogicalPlan>> FunctionTableSubqueryArgumentExpression::with_new_hint(std::shared_ptr<const HintInfo>) const {
    return with_plan_and_outer_attrs(plan(), outer_attrs()); // Source deliberately ignores hints.
}
Expression::Ptr FunctionTableSubqueryArgumentExpression::copy_with_children(Children children) const {
    return with_plan_and_outer_attrs(plan(), std::move(children));
}
Expression::Ptr FunctionTableSubqueryArgumentExpression::compute_canonicalized() const {
    Expressions outer; for (auto expression : outer_attrs()) outer.push_back(expression->canonicalized());
    auto access = CurrentAccess::get();
    // Source keeps partition/order unchanged and omits selectedInputExpressions.
    return NodeFactory<FunctionTableSubqueryArgumentExpression>::make(access, plan()->canonicalized(), std::move(outer), ExprId(0),
        partition_by_expressions(), with_single_partition(), order_by_expressions());
}
bool FunctionTableSubqueryArgumentExpression::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const FunctionTableSubqueryArgumentExpression &>(expression);
    if (expr_id() != other.expr_id() || !plan()->fast_equals(*other.plan()) ||
            with_single_partition() != other.with_single_partition() || outer_attrs().size() != other.outer_attrs().size() ||
            !same_nodes(partition_by_expressions(), other.partition_by_expressions()) ||
            !same_nodes(order_by_expressions(), other.order_by_expressions())) return false;
    const auto left = selected_input_expressions(), right = other.selected_input_expressions();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->equals(*right[i])) return false;
    return true;
}
size_t FunctionTableSubqueryArgumentExpression::parameter_hash() const {
    size_t hash = expr_id().hash_code() ^ plan()->hash_code() ^ outer_attrs().size() ^ size_t(with_single_partition());
    for (auto expression : partition_by_expressions()) hash = hash * 31 + expression->hash_code();
    for (auto order : order_by_expressions()) hash = hash * 31 + order->hash_code();
    for (auto selected : selected_input_expressions()) hash = hash * 31 + selected->hash_code();
    return hash;
}
} // namespace lemo::catalyst
