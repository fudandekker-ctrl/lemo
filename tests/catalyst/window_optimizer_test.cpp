#include "cspark/catalyst/optimizer/collapse_window.hpp"
#include "cspark/catalyst/optimizer/transpose_window.hpp"
#include "cspark/catalyst/optimizer/eliminate_window_partitions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// Optimizer.scala:1377-1406,1413-1439; EliminateWindowPartitions.scala;
// CollapseWindowSuite, TransposeWindowSuite, EliminateWindowPartitionsSuite.
// Function descriptions below carry references/determinism only, with no row
// evaluation, native callable qualification or replacement optimizer machinery.
namespace {
using namespace cspark::catalyst;
namespace native = duckdb;
using LP = LogicalPlan::Ptr;
using Exprs = Expression::Children;
using Named = std::shared_ptr<const NamedExpression>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Function final : public UnevaluableExpression<UnaryExpression>, public WindowFunction {
public:
    Function(Ptr child, std::string label, bool deterministic = true)
        : UnevaluableExpression(std::move(child)), label_(std::move(label)), deterministic_(deterministic) {}
    bool deterministic() const override { return deterministic_ && child()->deterministic(); }
    native::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "WindowFunctionFixture"; }
    std::string arg_string(size_t fields) const override { return label_ + ',' + child()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Function>(children.at(0), label_, deterministic_); }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const Function &>(expression); return label_ == other.label_ && deterministic_ == other.deterministic_;
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(label_) * 31 + deterministic_; }
private:
    const std::string label_;
    const bool deterministic_;
};
struct Fixture {
    AttributePtr a = std::make_shared<AttributeReference>("a", native::LogicalType::INTEGER);
    AttributePtr b = std::make_shared<AttributeReference>("b", native::LogicalType::INTEGER);
    AttributePtr c = std::make_shared<AttributeReference>("c", native::LogicalType::INTEGER);
    AttributePtr d = std::make_shared<AttributeReference>("d", native::LogicalType::INTEGER);
    std::shared_ptr<const LocalRelation> relation = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b,c,d});
};
auto ascending(Expression::Ptr key) { return std::make_shared<SortOrder>(std::move(key), SortDirection::ascending()); }
auto descending(Expression::Ptr key) { return std::make_shared<SortOrder>(std::move(key), SortDirection::descending()); }
auto frame() { return std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<CurrentRow>()); }
Named named_window(std::string label, Expression::Ptr value, const Exprs &partitions, const SortOrder::Ordering &orders, bool deterministic = true) {
    auto spec = std::make_shared<WindowSpecDefinition>(partitions, orders, frame());
    auto function = std::make_shared<Function>(std::move(value), label, deterministic);
    return std::make_shared<Alias>(std::make_shared<WindowExpression>(function, spec), std::move(label));
}
auto window(Named expression, Exprs partitions, SortOrder::Ordering orders, LP child) {
    return std::make_shared<Window>(Window::WindowExpressions{std::move(expression)}, std::move(partitions), std::move(orders), std::move(child));
}
auto as_window(LP plan) {
    auto result = std::dynamic_pointer_cast<const Window>(plan); check(bool(result), "expected Window node"); return result;
}
auto as_project(LP plan) {
    auto result = std::dynamic_pointer_cast<const Project>(plan); check(bool(result), "expected schema-restoring Project"); return result;
}
void same_output(LP actual, LP original) {
    const auto left = actual->output(), right = original->output();
    check(left.size() == right.size(), "window rewrite preserves output width");
    for (size_t i = 0; i < left.size(); ++i)
        check(left[i]->fast_equals(*right[i]), "window rewrite preserves output order, names, qualifiers and ExprIds");
}
class BatchExecutor final : public RuleExecutor<LogicalPlan> {
public:
    explicit BatchExecutor(std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules) : rules_(std::move(rules)) {}
protected:
    std::string name() const override { return "WindowOptimizerFixture"; }
    std::vector<Batch> batches() const override { return {{"window rules", fixed_point(10), rules_}}; }
private:
    const std::vector<std::shared_ptr<const Rule<LogicalPlan>>> rules_;
};
void collapse_contracts() {
    Fixture f; const Exprs partitions{f.c}; const SortOrder::Ordering orders{ascending(f.c)};
    std::vector<Named> expressions;
    LP chain = f.relation;
    for (const auto &name : {"min_a", "max_a", "sum_b", "avg_b"}) {
        auto expression = named_window(name, f.a, partitions, orders); expressions.push_back(expression);
        chain = window(expression, partitions, orders, chain);
    }
    CollapseWindow rule;
    auto merged = as_window(rule.apply(chain));
    check(merged->child() == f.relation && merged->window_expressions() == expressions, "adjacent windows concatenate lower-before-upper expressions in source order");
    same_output(merged, chain);
    check(rule.apply(merged)->fast_equals(*merged), "CollapseWindow repeated apply is stable");
    BatchExecutor executor({std::make_shared<CollapseWindow>()});
    check(executor.execute(chain)->fast_equals(*merged), "real FixedPoint batch collapses a multiple-window chain");
    auto lower_expression = named_window("lower", f.a, partitions, orders);
    auto upper_expression = named_window("upper", f.b, partitions, orders);
    auto lower = window(lower_expression, partitions, orders, f.relation);
    auto renamed = std::make_shared<Alias>(lower_expression->to_attribute(), "renamed_lower");
    Project::ProjectList projects{f.a,f.b,f.c,f.d,renamed};
    auto project = std::make_shared<Project>(projects, lower);
    auto outer = window(upper_expression, partitions, orders, project);
    auto projected = as_project(rule.apply(outer)); auto inner = as_window(projected->child());
    check(inner->child() == f.relation && inner->window_expressions() == Window::WindowExpressions({lower_expression, upper_expression}), "SPARK-34565 collapses across Project without losing lower alias");
    same_output(projected, outer);
    auto qualified_lower = window(lower_expression, {f.c->with_qualifier({"left"})}, {ascending(f.c->with_qualifier({"left"}))}, f.relation);
    auto qualified_upper = window(upper_expression, {f.c->with_qualifier({"right"})}, {ascending(f.c->with_qualifier({"right"}))}, qualified_lower);
    auto qualified = as_window(rule.apply(qualified_upper));
    check(qualified->window_expressions().size() == 2 && qualified->child() == f.relation, "SPARK-42525 spec semanticEquals ignores qualifier differences");
    same_output(qualified, qualified_upper);
    const auto unchanged = [&](LP plan) { check(rule.apply(plan) == plan, "incompatible/dependent/empty windows remain unchanged"); };
    unchanged(window(upper_expression, {f.d}, orders, lower));
    unchanged(window(upper_expression, partitions, {descending(f.c)}, lower));
    unchanged(window(named_window("dependent", lower_expression->to_attribute(), partitions, orders), partitions, orders, lower));
    unchanged(std::make_shared<Window>(Window::WindowExpressions{}, partitions, orders, lower));
    auto empty_lower = std::make_shared<Window>(Window::WindowExpressions{}, partitions, orders, f.relation);
    unchanged(window(upper_expression, partitions, orders, empty_lower));
    auto generated = std::make_shared<Alias>(f.a, "new_column");
    auto generating_project = std::make_shared<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,lower_expression->to_attribute(),generated}, lower);
    unchanged(window(named_window("uses_generated", generated->to_attribute(), partitions, orders), partitions, orders, generating_project));
}
void transpose_contracts() {
    Fixture f;
    AliasProjectionOptions rule_options; rule_options.candidate_limit = 7; rule_options.empty_to_null_ordering_compatible = true;
    AliasProjectionOptions project_options; project_options.candidate_limit = 2;
    TransposeWindow rule(rule_options);
    const auto run = [&](Exprs small, Exprs large, bool project_between) {
        const SortOrder::Ordering lower_order{descending(f.d)}, upper_order{ascending(f.d)};
        auto lower_expression = named_window("lower", f.c, large, lower_order);
        auto upper_expression = named_window("upper", f.c, small, upper_order);
        auto lower = window(lower_expression, large, lower_order, f.relation);
        LP middle = lower;
        if (project_between) {
            auto alias = std::make_shared<Alias>(lower_expression->to_attribute(), "lower_alias");
            middle = std::make_shared<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,alias}, lower, project_options);
        }
        auto original = window(upper_expression, small, upper_order, middle);
        auto result = as_project(rule.apply(original));
        const auto expected_options = project_between ? project_options : rule_options;
        check(result->projection_options().candidate_limit == expected_options.candidate_limit &&
            result->projection_options().empty_to_null_ordering_compatible == expected_options.empty_to_null_ordering_compatible,
            "transpose restoring Project retains source options or configured options for a new Project");
        auto new_outer = as_window(result->child()); auto new_inner = as_window(new_outer->child());
        check(new_outer->window_expressions()[0] == lower_expression && new_inner->window_expressions()[0] == upper_expression &&
            new_inner->child() == f.relation, "transpose swaps windows with strictly shorter contained partitions");
        same_output(result, original);
        check(rule.apply(result)->fast_equals(*result), "transpose does not oscillate under repeated apply");
        BatchExecutor executor({std::make_shared<TransposeWindow>(rule_options)});
        check(executor.execute(original)->fast_equals(*result), "real FixedPoint batch converges to transposed plan");
    };
    run({f.a}, {f.a,f.b}, false);
    run({f.a,f.b}, {f.b,f.a,f.d}, false);
    run({f.d}, {f.b,f.a,f.d}, false); // SPARK-38034: not a prefix.
    run({}, {f.a}, false);
    run({f.a}, {f.a,f.b}, true);
    const Exprs large{f.a,f.b}, small{f.a}; const SortOrder::Ordering orders{};
    auto lower_expression = named_window("lower", f.c, large, orders);
    auto lower = window(lower_expression, large, orders, f.relation);
    const auto unchanged = [&](LP plan) { check(rule.apply(plan) == plan, "transpose guards reject incompatible or dependent windows"); };
    unchanged(window(named_window("equal", f.c, large, orders), large, orders, lower));
    unchanged(window(named_window("disjoint", f.c, {f.d}, orders), {f.d}, orders, lower));
    unchanged(window(named_window("depends", lower_expression->to_attribute(), small, orders), small, orders, lower));
    unchanged(window(named_window("random_outer", f.c, small, orders, false), small, orders, lower));
    auto nondeterministic_lower = window(named_window("random_lower", f.c, large, orders, false), large, orders, f.relation);
    unchanged(window(named_window("upper", f.c, small, orders), small, orders, nondeterministic_lower));
    auto generated = std::make_shared<Alias>(f.c, "new_column");
    auto project = std::make_shared<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,lower_expression->to_attribute(),generated}, lower);
    unchanged(window(named_window("uses_generated", generated->to_attribute(), small, orders), small, orders, project));
}
void eliminate_contracts() {
    Fixture f; EliminateWindowPartitions rule;
    auto one = std::make_shared<Literal>(native::Value::INTEGER(1));
    auto null_constant = std::make_shared<Literal>(native::Value(native::LogicalType::INTEGER));
    auto order = std::make_shared<SortOrder>(f.b, SortDirection::descending(), NullOrdering::nulls_last(), Exprs{},
        NativeOrderingBinding{native::LogicalType::INTEGER,native::LogicalType::INTEGER});
    auto preserved_frame = frame();
    // This metadata is a description fixture, not backend qualification.
    NativeRangeFrameBinding binding{native::LogicalType::INTEGER,native::LogicalType::INTEGER,false};
    const SortOrder::Ordering orders{order};
    for (const auto &partitions : std::vector<Exprs>{{one}, {f.a,one}, {one,f.a,null_constant}}) {
        auto spec = std::make_shared<WindowSpecDefinition>(partitions, orders, preserved_frame, binding);
        auto function = std::make_shared<Function>(f.b, "function");
        auto expression = std::make_shared<Alias>(std::make_shared<WindowExpression>(function, spec), "window_result");
        auto original = window(expression, partitions, orders, f.relation);
        auto result = as_window(rule.apply(original));
        const size_t expected = partitions.size() == 1 ? 0 : 1;
        check(result->partition_spec().size() == expected && (expected == 0 || result->partition_spec()[0] == f.a), "foldable partition fields are removed from logical Window");
        auto alias = std::dynamic_pointer_cast<const Alias>(result->window_expressions()[0]);
        auto rewritten = std::dynamic_pointer_cast<const WindowExpression>(alias->child());
        auto new_spec = rewritten->window_spec();
        check(new_spec->partition_spec().size() == expected && new_spec->frame_specification() == preserved_frame &&
            new_spec->order_spec()[0] == order && new_spec->native_binding() == spec->native_binding() &&
            new_spec->order_spec()[0]->native_binding() == order->native_binding(), "internal WindowSpec changes partitions while retaining frame/order/native metadata");
        same_output(result, original);
        check(rule.apply(result)->fast_equals(*result), "EliminateWindowPartitions repeated apply is stable");
        BatchExecutor executor({std::make_shared<EliminateWindowPartitions>()});
        check(executor.execute(original)->fast_equals(*result), "real FixedPoint elimination batch reaches the same result");
        // The source rule's outer LP guard must not rewrite internal constants
        // when the logical partitionSpec itself contains no foldable expression.
        auto unguarded = window(expression, {f.a}, orders, f.relation);
        check(rule.apply(unguarded) == unguarded, "no logical foldable partition means internal WindowSpec remains untouched");
    }
    LP chain = f.relation;
    const Exprs mixed_partitions{f.a, one};
    for (const auto &name : {"first", "second", "third"})
        chain = window(named_window(name, f.b, mixed_partitions, orders), mixed_partitions, orders, chain);
    BatchExecutor combined({std::make_shared<EliminateWindowPartitions>(), std::make_shared<CollapseWindow>()});
    auto combined_result = as_window(combined.execute(chain));
    check(combined_result->partition_spec() == Exprs{f.a} && combined_result->window_expressions().size() == 3 &&
        combined_result->child() == f.relation, "real FixedPoint batch combines elimination and multi-window collapse");
    same_output(combined_result, chain);
    check(combined.execute(combined_result)->fast_equals(*combined_result), "combined structural rules remain stable on repeated execution");
}
} // namespace
int main() {
    try { collapse_contracts(); transpose_contracts(); eliminate_contracts(); std::cout << "Window optimizer structural contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
