#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
namespace c = cspark::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
// Planning metadata only. This fixture is neither COUNT nor a local aggregate kernel.
class Function final : public c::AggregateFunction {
public:
    explicit Function(Expr argument, bool deterministic = true) : args_{std::move(argument)}, deterministic_(deterministic) {}
    const Children &children() const override { return args_; }
    bool deterministic() const override { return deterministic_ && args_[0]->deterministic(); }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state", d::LogicalType::BLOB}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "AggregationPatternFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &e) const override { return deterministic_ == static_cast<const Function &>(e).deterministic_; }
    size_t parameter_hash() const override { return deterministic_; }
    Expr copy_with_children(Children args) const override { return std::make_shared<Function>(args.at(0), deterministic_); }
private:
    Children args_; bool deterministic_;
};
auto alias(Expr e, const char *name) { return std::make_shared<c::Alias>(std::move(e), name); }
c::ExprId attr_id(Expr expr) {
    const auto *a = dynamic_cast<const c::Attribute *>(expr.get());
    if (!a) throw std::runtime_error("expected rewritten attribute");
    return a->expr_id();
}
void run() {
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<c::AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto relation = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{a, b});
    auto fn = std::make_shared<Function>(b);
    auto first = fn->to_aggregate_expression(); auto second = fn->to_aggregate_expression();
    check(first->result_id() != second->result_id(), "distinct result identities before semantic dedup");
    auto expression = std::make_shared<c::And>(first, second);
    auto output = alias(expression, "both");
    auto grouping = std::make_shared<c::Not>(a);
    auto grouping_result = alias(std::make_shared<c::Not>(a), "group");
    auto plan = std::make_shared<c::Aggregate>(c::Expression::Children{a, grouping}, c::Aggregate::AggregateList{a, grouping_result, output}, relation);
    auto result = c::PhysicalAggregation::unapply(plan);
    check(result && result->child == relation && result->grouping_expressions.size() == 2 && result->grouping_expressions[0] == a &&
        result->aggregate_expressions.size() == 1 && result->aggregate_expressions[0] == first, "names retained, unnamed group aliased, first aggregate representative retained");
    const auto *named_group = dynamic_cast<const c::Alias *>(result->grouping_expressions[1].get());
    check(named_group && named_group->child() == grouping && named_group->name() == grouping->simple_string(), "source alias name derives from expression description");
    const auto *rewritten = dynamic_cast<const c::Alias *>(result->result_expressions[2].get());
    const auto *both = dynamic_cast<const c::And *>(rewritten->child().get());
    check(attr_id(both->left()) == first->result_id() && attr_id(both->right()) == first->result_id() && rewritten->expr_id() == output->expr_id(),
        "all duplicate aggregate occurrences refer to first result attribute, outer output identity preserved");
    const auto *rewritten_group = dynamic_cast<const c::Alias *>(result->result_expressions[1].get());
    check(attr_id(rewritten_group->child()) == result->grouping_expressions[1]->expr_id(), "semantically matching group expression replaced by named grouping attribute");
    auto cosmetic = a->with_name("cosmetic")->with_qualifier({"q"});
    auto cosmetic_plan = std::make_shared<c::Aggregate>(c::Expression::Children{a}, c::Aggregate::AggregateList{cosmetic}, relation);
    check(c::PhysicalAggregation::unapply(cosmetic_plan)->result_expressions[0]->name() == "a", "group replacement is semantic, not structural");
    auto volatile_fn = std::make_shared<Function>(b, false);
    auto v1 = volatile_fn->to_aggregate_expression(); auto v2 = volatile_fn->to_aggregate_expression();
    auto volatile_plan = std::make_shared<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{alias(std::make_shared<c::And>(v1, v2), "v")}, relation);
    auto volatile_result = c::PhysicalAggregation::unapply(volatile_plan);
    auto volatile_alias = dynamic_cast<const c::Alias *>(volatile_result->result_expressions[0].get());
    auto volatile_and = dynamic_cast<const c::And *>(volatile_alias->child().get());
    check(volatile_result->aggregate_expressions.size() == 2 && attr_id(volatile_and->left()) == v1->result_id() && attr_id(volatile_and->right()) == v2->result_id(),
        "nondeterministic aggregate occurrences stay separate");
    auto distinct = fn->to_aggregate_expression(true);
    auto filtered = fn->to_aggregate_expression(false, a);
    auto mixed = std::make_shared<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{alias(first, "x"), alias(distinct, "d"), alias(filtered, "f")}, relation);
    check(c::PhysicalAggregation::unapply(mixed)->aggregate_expressions.size() == 3, "DISTINCT and FILTER are part of aggregate semantic identity");
    auto lit = c::Literal::true_literal(); auto constant_group = alias(lit, "k");
    auto foldable = std::make_shared<c::Not>(lit); auto constant_result = alias(foldable, "r");
    auto constant_plan = std::make_shared<c::Aggregate>(c::Expression::Children{a, constant_group}, c::Aggregate::AggregateList{a, constant_result, alias(first, "c")}, relation);
    auto constants = c::PhysicalAggregation::unapply(constant_plan);
    auto constant_alias = dynamic_cast<const c::Alias *>(constants->result_expressions[1].get());
    auto constant_not = dynamic_cast<const c::Not *>(constant_alias->child().get());
    check(constants->grouping_expressions.size() == 2 && constants->aggregate_expressions.size() == 1 && constant_not->child() == lit,
        "SPARK-35014: foldable function parameter remains Literal even when grouped by aliased constant");
    auto duplicate_group_plan = std::make_shared<c::Aggregate>(c::Expression::Children{grouping, grouping}, c::Aggregate::AggregateList{grouping_result}, relation);
    auto duplicates = c::PhysicalAggregation::unapply(duplicate_group_plan);
    auto duplicate_alias = dynamic_cast<const c::Alias *>(duplicates->result_expressions[0].get());
    check(duplicates->grouping_expressions.size() == 2 && attr_id(duplicate_alias->child()) == duplicates->grouping_expressions.back()->expr_id(),
        "source structural toMap last duplicate wins while grouping sequence preserves both entries");
    check(!c::PhysicalAggregation::unapply(relation), "non-Aggregate does not match");
    auto empty = std::make_shared<c::Aggregate>(c::Expression::Children{}, c::Aggregate::AggregateList{}, relation);
    check(c::PhysicalAggregation::unapply(empty)->result_expressions.empty(), "empty global grouping and output are representable");
    check(dynamic_cast<const c::And *>(output->child().get())->left() == first, "extractor does not mutate original logical tree");
}
}
int main() { try { run(); std::cout << "PhysicalAggregation contracts passed\n"; return 0; }
catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; } }
