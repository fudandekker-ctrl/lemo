#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/collapse_window.hpp"
#include "lemo/catalyst/optimizer/transpose_window.hpp"
#include "lemo/catalyst/optimizer/eliminate_window_partitions.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <optional>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// Optimizer.scala:1377-1406,1413-1439; EliminateWindowPartitions.scala;
// CollapseWindowSuite, TransposeWindowSuite, EliminateWindowPartitionsSuite.
// Function descriptions below carry references/determinism only, with no row
// evaluation, native callable qualification or replacement optimizer machinery.
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace native = duckdb;
using LP = LogicalPlan::Ptr;
using Exprs = Expression::Children;
using Named = PlanningBorrow<const NamedExpression>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Function final : public UnevaluableExpression<UnaryExpression>, public WindowFunction {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<std::string,bool> fields;};friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,std::string label,bool deterministic=true) {
        return {capture_origin(),prepare_children(access,Children{child}),{std::move(label),deterministic}};
    }
    const std::string &label() const {return fields_.get<0>();}
    bool deterministic_flag() const {return fields_.get<1>();}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);WindowFunction::Trace(v);fields_.Trace(v);}
    bool deterministic() const override { return deterministic_flag() && child()->deterministic(); }
    native::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "WindowFunctionFixture"; }
    std::string arg_string(int32_t fields) const override { return label() + ',' + child()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Function>(children.at(0), label(), deterministic_flag()); }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const Function &>(expression); return label() == other.label() && deterministic_flag() == other.deterministic_flag();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(label()) * 31 + deterministic_flag(); }
private:
    PlanningFields<std::string,bool> fields_;
};
struct Fixture {
    AttributePtr a = make<AttributeReference>("a", native::LogicalType::INTEGER);
    AttributePtr b = make<AttributeReference>("b", native::LogicalType::INTEGER);
    AttributePtr c = make<AttributeReference>("c", native::LogicalType::INTEGER);
    AttributePtr d = make<AttributeReference>("d", native::LogicalType::INTEGER);
    PlanningBorrow<const LocalRelation> relation = make<LocalRelation>(LogicalPlan::Attributes{a,b,c,d});
};
auto ascending(Expression::Ptr key) { return make<SortOrder>(std::move(key), SortDirection::ascending()); }
auto descending(Expression::Ptr key) { return make<SortOrder>(std::move(key), SortDirection::descending()); }
auto frame() { return make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(), make<CurrentRow>()); }
Named named_window(std::string label, Expression::Ptr value, const Exprs &partitions, const SortOrder::Ordering &orders, bool deterministic = true) {
    auto spec = make<WindowSpecDefinition>(partitions, orders, frame());
    auto function = make<Function>(std::move(value), label, deterministic);
    return make<Alias>(make<WindowExpression>(function, spec), std::move(label));
}
auto window(Named expression, Exprs partitions, SortOrder::Ordering orders, LP child) {
    return make<Window>(Window::WindowExpressions{std::move(expression)}, std::move(partitions), std::move(orders), std::move(child));
}
auto as_window(LP plan) {
    auto result = cast<const Window>(plan); check(bool(result), "expected Window node"); return result;
}
auto as_project(LP plan) {
    auto result = cast<const Project>(plan); check(bool(result), "expected schema-restoring Project"); return result;
}
void same_output(LP actual, LP original) {
    const auto left = actual->output(), right = original->output();
    check(left.size() == right.size(), "window rewrite preserves output width");
    for (size_t i = 0; i < left.size(); ++i)
        check(left[i]->fast_equals(*right[i]), "window rewrite preserves output order, names, qualifiers and ExprIds");
}
class BatchExecutor final : public RuleExecutor<LogicalPlan> {
    using Rules=std::vector<PlanningBorrow<const Rule<LogicalPlan>>>;
    using Stored=std::vector<cppgc::Member<const Rule<LogicalPlan>>>;
    struct GCArgs {std::tuple<Stored> fields;};friend struct NodeFactory<BatchExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &access,Rules rules) {return {{FieldCodec<Rules>::store(access,rules)}};}
public:
    BatchExecutor(PlanningOwnerAccess &access,GCArgs &&args) noexcept : RuleExecutor(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {RuleExecutor::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override {return "WindowOptimizerFixture";}
    std::vector<Batch> batches() const override {auto access=CurrentAccess::get();return {{"window rules",fixed_point(10),FieldRead<Stored>::read(access,fields_.get<0>())}};}
private:PlanningFields<Stored> fields_;
};
void collapse_contracts() {
    Fixture f; const Exprs partitions{f.c}; const SortOrder::Ordering orders{ascending(f.c)};
    std::vector<Named> expressions;
    LP chain = f.relation;
    for (const auto &name : {"min_a", "max_a", "sum_b", "avg_b"}) {
        auto expression = named_window(name, f.a, partitions, orders); expressions.push_back(expression);
        chain = window(expression, partitions, orders, chain);
    }
    auto rule=make<CollapseWindow>();
    auto merged = as_window(rule->apply(chain));
    check(merged->child() == f.relation && merged->window_expressions() == expressions, "adjacent windows concatenate lower-before-upper expressions in source order");
    same_output(merged, chain);
    check(rule->apply(merged)->fast_equals(*merged), "CollapseWindow repeated apply is stable");
    auto executor=make<BatchExecutor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<CollapseWindow>()});
    check(executor->execute(chain)->fast_equals(*merged), "real FixedPoint batch collapses a multiple-window chain");
    auto lower_expression = named_window("lower", f.a, partitions, orders);
    auto upper_expression = named_window("upper", f.b, partitions, orders);
    auto lower = window(lower_expression, partitions, orders, f.relation);
    auto renamed = make<Alias>(lower_expression->to_attribute(), "renamed_lower");
    Project::ProjectList projects{f.a,f.b,f.c,f.d,renamed};
    auto project = make<Project>(projects, lower);
    auto outer = window(upper_expression, partitions, orders, project);
    auto projected = as_project(rule->apply(outer)); auto inner = as_window(projected->child());
    check(inner->child() == f.relation && inner->window_expressions() == Window::WindowExpressions({lower_expression, upper_expression}), "SPARK-34565 collapses across Project without losing lower alias");
    same_output(projected, outer);
    auto qualified_lower = window(lower_expression, {f.c->with_qualifier({"left"})}, {ascending(f.c->with_qualifier({"left"}))}, f.relation);
    auto qualified_upper = window(upper_expression, {f.c->with_qualifier({"right"})}, {ascending(f.c->with_qualifier({"right"}))}, qualified_lower);
    auto qualified = as_window(rule->apply(qualified_upper));
    check(qualified->window_expressions().size() == 2 && qualified->child() == f.relation, "SPARK-42525 spec semanticEquals ignores qualifier differences");
    same_output(qualified, qualified_upper);
    const auto unchanged = [&](LP plan) { check(rule->apply(plan) == plan, "incompatible/dependent/empty windows remain unchanged"); };
    unchanged(window(upper_expression, {f.d}, orders, lower));
    unchanged(window(upper_expression, partitions, {descending(f.c)}, lower));
    unchanged(window(named_window("dependent", lower_expression->to_attribute(), partitions, orders), partitions, orders, lower));
    unchanged(make<Window>(Window::WindowExpressions{}, partitions, orders, lower));
    auto empty_lower = make<Window>(Window::WindowExpressions{}, partitions, orders, f.relation);
    unchanged(window(upper_expression, partitions, orders, empty_lower));
    auto generated = make<Alias>(f.a, "new_column");
    auto generating_project = make<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,lower_expression->to_attribute(),generated}, lower);
    unchanged(window(named_window("uses_generated", generated->to_attribute(), partitions, orders), partitions, orders, generating_project));
}
void transpose_contracts() {
    Fixture f;
    AliasProjectionOptions rule_options; rule_options.candidate_limit = 7; rule_options.empty_to_null_ordering_compatible = true;
    AliasProjectionOptions project_options; project_options.candidate_limit = 2;
    auto rule=make<TransposeWindow>(rule_options);
    const auto run = [&](Exprs small, Exprs large, bool project_between) {
        const SortOrder::Ordering lower_order{descending(f.d)}, upper_order{ascending(f.d)};
        auto lower_expression = named_window("lower", f.c, large, lower_order);
        auto upper_expression = named_window("upper", f.c, small, upper_order);
        auto lower = window(lower_expression, large, lower_order, f.relation);
        LP middle = lower;
        if (project_between) {
            auto alias = make<Alias>(lower_expression->to_attribute(), "lower_alias");
            middle = make<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,alias}, lower, project_options);
        }
        auto original = window(upper_expression, small, upper_order, middle);
        auto result = as_project(rule->apply(original));
        const auto expected_options = project_between ? project_options : rule_options;
        check(result->projection_options().candidate_limit == expected_options.candidate_limit &&
            result->projection_options().empty_to_null_ordering_compatible == expected_options.empty_to_null_ordering_compatible,
            "transpose restoring Project retains source options or configured options for a new Project");
        auto new_outer = as_window(result->child()); auto new_inner = as_window(new_outer->child());
        check(new_outer->window_expressions()[0] == lower_expression && new_inner->window_expressions()[0] == upper_expression &&
            new_inner->child() == f.relation, "transpose swaps windows with strictly shorter contained partitions");
        same_output(result, original);
        check(rule->apply(result)->fast_equals(*result), "transpose does not oscillate under repeated apply");
        auto executor=make<BatchExecutor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<TransposeWindow>(rule_options)});
        check(executor->execute(original)->fast_equals(*result), "real FixedPoint batch converges to transposed plan");
    };
    run({f.a}, {f.a,f.b}, false);
    run({f.a,f.b}, {f.b,f.a,f.d}, false);
    run({f.d}, {f.b,f.a,f.d}, false); // SPARK-38034: not a prefix.
    run({}, {f.a}, false);
    run({f.a}, {f.a,f.b}, true);
    const Exprs large{f.a,f.b}, small{f.a}; const SortOrder::Ordering orders{};
    auto lower_expression = named_window("lower", f.c, large, orders);
    auto lower = window(lower_expression, large, orders, f.relation);
    const auto unchanged = [&](LP plan) { check(rule->apply(plan) == plan, "transpose guards reject incompatible or dependent windows"); };
    unchanged(window(named_window("equal", f.c, large, orders), large, orders, lower));
    unchanged(window(named_window("disjoint", f.c, {f.d}, orders), {f.d}, orders, lower));
    unchanged(window(named_window("depends", lower_expression->to_attribute(), small, orders), small, orders, lower));
    unchanged(window(named_window("random_outer", f.c, small, orders, false), small, orders, lower));
    auto nondeterministic_lower = window(named_window("random_lower", f.c, large, orders, false), large, orders, f.relation);
    unchanged(window(named_window("upper", f.c, small, orders), small, orders, nondeterministic_lower));
    auto generated = make<Alias>(f.c, "new_column");
    auto project = make<Project>(Project::ProjectList{f.a,f.b,f.c,f.d,lower_expression->to_attribute(),generated}, lower);
    unchanged(window(named_window("uses_generated", generated->to_attribute(), small, orders), small, orders, project));
}
void eliminate_contracts() {
    Fixture f; auto rule=make<EliminateWindowPartitions>();
    auto one = make<Literal>(native::Value::INTEGER(1));
    auto null_constant = make<Literal>(native::Value(native::LogicalType::INTEGER));
    auto order = make<SortOrder>(f.b, SortDirection::descending(), NullOrdering::nulls_last(), Exprs{},
        NativeOrderingBinding{native::LogicalType::INTEGER,native::LogicalType::INTEGER});
    auto preserved_frame = frame();
    // This metadata is a description fixture, not backend qualification.
    NativeRangeFrameBinding binding{native::LogicalType::INTEGER,native::LogicalType::INTEGER,false};
    const SortOrder::Ordering orders{order};
    for (const auto &partitions : std::vector<Exprs>{{one}, {f.a,one}, {one,f.a,null_constant}}) {
        Origin spec_origin;
        spec_origin.line = 71;
        spec_origin.object_name = u"window_partition_origin";
        const TreeNodeTag<std::string> spec_tag{"window_partition_tag"};
        auto spec = CurrentOrigin::with_origin(spec_origin, [&] {
            return make<WindowSpecDefinition>(partitions, orders, preserved_frame, binding);
        });
        spec->set_tag_value(spec_tag, std::string("preserved"));
        auto function = make<Function>(f.b, "function");
        auto expression = make<Alias>(make<WindowExpression>(function, spec), "window_result");
        auto original = window(expression, partitions, orders, f.relation);
        auto result = as_window(rule->apply(original));
        const size_t expected = partitions.size() == 1 ? 0 : 1;
        check(result->partition_spec().size() == expected && (expected == 0 || result->partition_spec()[0] == f.a), "foldable partition fields are removed from logical Window");
        auto alias = cast<const Alias>(result->window_expressions()[0]);
        auto rewritten = cast<const WindowExpression>(alias->child());
        auto new_spec = rewritten->window_spec();
        check(new_spec->partition_spec().size() == expected && new_spec->frame_specification() == preserved_frame &&
            new_spec->order_spec()[0] == order && new_spec->native_binding() == spec->native_binding() &&
            new_spec->order_spec()[0]->native_binding() == order->native_binding(), "internal WindowSpec changes partitions while retaining frame/order/native metadata");
        check(new_spec != spec && new_spec->origin().line == spec_origin.line &&
            new_spec->origin().object_name == spec_origin.object_name &&
            new_spec->get_tag_value(spec_tag) == spec->get_tag_value(spec_tag),
            "rewritten WindowSpec retains its own origin and tags rather than the enclosing expression origin");
        check(spec->partition_spec().to_vector() == partitions && spec->frame_specification() == preserved_frame &&
            spec->get_tag_value(spec_tag) == std::optional<std::string>{"preserved"},
            "Window partition rewrite preserves the original specification and metadata");
        same_output(result, original);
        check(rule->apply(result)->fast_equals(*result), "EliminateWindowPartitions repeated apply is stable");
        auto executor=make<BatchExecutor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<EliminateWindowPartitions>()});
        check(executor->execute(original)->fast_equals(*result), "real FixedPoint elimination batch reaches the same result");
        // The source rule's outer LP guard must not rewrite internal constants
        // when the logical partitionSpec itself contains no foldable expression.
        auto unguarded = window(expression, {f.a}, orders, f.relation);
        check(rule->apply(unguarded) == unguarded, "no logical foldable partition means internal WindowSpec remains untouched");
    }
    LP chain = f.relation;
    const Exprs mixed_partitions{f.a, one};
    for (const auto &name : {"first", "second", "third"})
        chain = window(named_window(name, f.b, mixed_partitions, orders), mixed_partitions, orders, chain);
    auto combined=make<BatchExecutor>(std::vector<PlanningBorrow<const Rule<LogicalPlan>>>{make<EliminateWindowPartitions>(), make<CollapseWindow>()});
    auto combined_result = as_window(combined->execute(chain));
    check(combined_result->partition_spec() == Exprs{f.a} && combined_result->window_expressions().size() == 3 &&
        combined_result->child() == f.relation, "real FixedPoint batch combines elimination and multi-window collapse");
    same_output(combined_result, chain);
    check(combined->execute(combined_result)->fast_equals(*combined_result), "combined structural rules remain stable on repeated execution");
}
} // namespace

TEST(CatalystWindowOptimizer, CollapseContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { collapse_contracts(); });
}

TEST(CatalystWindowOptimizer, TransposeContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { transpose_contracts(); });
}

TEST(CatalystWindowOptimizer, EliminateContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { eliminate_contracts(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
