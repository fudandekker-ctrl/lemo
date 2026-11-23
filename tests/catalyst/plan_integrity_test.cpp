#include "cspark/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "cspark/catalyst/plans/logical/plan_helper.hpp"
#include "cspark/catalyst/plans/logical/udtf.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using P = LogicalPlan::Ptr;
using E = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void analysis_error(F action, const std::string &condition, const std::string &state) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == condition && e.sql_state == state, "source analysis error identity"); return;
    }
    throw std::runtime_error("expected analysis error " + condition);
}
class Function final : public AggregateFunction {
public:
    explicit Function(Children arguments) : arguments_(std::move(arguments)) {}
    const Children &children() const override { return arguments_; }
    bool nullable() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    d::LogicalType agg_buffer_schema() const override { return d::LogicalType::STRUCT({{"state", d::LogicalType::BIGINT}}); }
    BufferAttributes agg_buffer_attributes() const override { return {}; }
    BufferAttributes input_agg_buffer_attributes() const override { return {}; }
    std::string node_name() const override { return "MetadataAggregateFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<Function>(std::move(c)); }
private:
    Children arguments_;
};
std::shared_ptr<const AggregateExpression> agg(E argument, std::optional<E> filter = {}) {
    return std::make_shared<Function>(Expression::Children{std::move(argument)})->to_aggregate_expression(false, std::move(filter));
}
class Nondeterministic final : public LeafExpression {
public:
    bool deterministic() const override { return false; }
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "MetadataNondeterministicFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<Nondeterministic>(); }
};
class Node final : public UnaryNode {
public:
    Node(P child, Expressions expressions = {}, bool ready = true, std::optional<Attributes> output = {})
        : UnaryNode(std::move(child)), expressions_(std::move(expressions)), ready_(ready), output_(std::move(output)) {}
    Attributes output() const override { return output_.value_or(child()->output()); }
    bool resolved() const override { return ready_; }
    std::string node_name() const override { return "IntegrityNodeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return expressions_; }
    P copy_with_expressions(Expressions e) const override { return std::make_shared<Node>(child(), std::move(e), ready_, output_); }
    P copy_with_children(Children c) const override { return std::make_shared<Node>(c.at(0), expressions_, ready_, output_); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &other = static_cast<const Node &>(p); return ready_ == other.ready_ && output_ == other.output_;
    }
    size_t parameter_hash() const override { return ready_ ? 1 : 0; }
private:
    Expressions expressions_; bool ready_; std::optional<Attributes> output_;
};
class GeneratorFixture final : public Generator {
public:
    explicit GeneratorFixture(E input) : children_{std::move(input)} {}
    const Children &children() const override { return children_; }
    d::LogicalType element_schema() const override { return d::LogicalType::STRUCT({{"flag", d::LogicalType::BOOLEAN}}); }
    std::string node_name() const override { return "MetadataGeneratorFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<GeneratorFixture>(c.at(0)); }
private:
    Children children_;
};
class UdtfFixture final : public BaseEvalUDTF {
public:
    UdtfFixture(P child, std::shared_ptr<const Generator> function, Attributes result)
        : BaseEvalUDTF(std::move(child)), function_(std::move(function)), result_(std::move(result)) {}
    std::shared_ptr<const Generator> udtf() const override { return function_; }
    Attributes required_child_output() const override { return child()->output(); }
    Attributes result_attrs() const override { return result_; }
    std::string node_name() const override { return "MetadataUdtfFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {function_}; }
    P copy_with_expressions(Expressions) const override { return copy_with_children({child()}); }
    P copy_with_children(Children c) const override { return std::make_shared<UdtfFixture>(c.at(0), function_, result_); }
    bool same_parameters(const LogicalPlan &p) const override { return function_->fast_equals(*static_cast<const UdtfFixture &>(p).function_); }
    size_t parameter_hash() const override { return function_->hash_code(); }
private:
    std::shared_ptr<const Generator> function_; Attributes result_;
};
class BreakPlan final : public Rule<LogicalPlan> {
public:
    explicit BreakPlan(bool unresolved) : Rule("tests.BreakValidatedPlan"), unresolved_(unresolved) {}
    P apply(const P &p) const override {
        auto output = p->output(); if (!unresolved_) output[0] = output[0]->with_name("changed");
        return std::make_shared<Node>(p, LogicalPlan::Expressions{}, !unresolved_, output);
    }
private:
    bool unresolved_;
};
// Tests the real full/lightweight validator with RuleExecutor; does not claim
// the still-unported Optimizer catalog, rule catalog or complete batches.
class ExecutorFixture final : public RuleExecutor<LogicalPlan> {
public:
    ExecutorFixture(bool full, ExprUtils::GroupingTypeCheck check) : full_(full), check_(std::move(check)) {}
protected:
    std::string name() const override { return "FullIntegrityFixture"; }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings s; s.full_validation = full_; s.lightweight_validation = !full_; return s;
    }
    std::vector<Batch> batches() const override { return {{"Validation", once, {std::make_shared<BreakPlan>(!full_)}}}; }
    std::optional<std::string> validate_plan_changes(const P &p, const P &n) const override { return LogicalPlanIntegrity::validate_optimized_plan(p, n, false, check_); }
    std::optional<std::string> validate_plan_changes_lightweight(const P &p, const P &n) const override { return LogicalPlanIntegrity::validate_optimized_plan(p, n, true, check_); }
private:
    bool full_; ExprUtils::GroupingTypeCheck check_;
};
void aggregation(const ExprUtils::GroupingTypeCheck &types) {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto b = std::make_shared<AttributeReference>("b", d::LogicalType::BOOLEAN);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    const auto make = [&](Expression::Children grouping, E expression) {
        return std::make_shared<Aggregate>(std::move(grouping), Aggregate::AggregateList{std::make_shared<Alias>(std::move(expression), "out")}, leaf);
    };
    auto valid = make({a}, agg(b)); ExprUtils::assert_valid_aggregation(*valid, types);
    check(!LogicalPlanIntegrity::validate_aggregate_expressions(valid, types), "valid grouped native type and aggregate expression");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, a), types); }, "MISSING_GROUP_BY", "42803");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, b), types); }, "MISSING_AGGREGATION", "42803");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, agg(agg(a))), types); }, "NESTED_AGGREGATE_FUNCTION", "42607");
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({agg(a)}, Literal::true_literal()), {}); }, "GROUP_BY_AGGREGATE", "42903");
    auto random = std::make_shared<Nondeterministic>();
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, a), [](const auto &) {
        return TypeCheckResult{TypeCheckResult::Kind::DataTypeMismatch, "native type rejection", {}};
    }); }, "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822");
    auto nondeterministic_group = make({random}, Literal::true_literal());
    try { LogicalPlanIntegrity::validate_aggregate_expressions(nondeterministic_group, types);
          throw std::runtime_error("expected internal grouping invariant failure"); }
    catch (const CatalystInternalError &e) { check(e.condition == "INTERNAL_ERROR" && e.sql_state == "XX000",
          "internal failures escape analysis-only integrity conversion"); }
    Origin origin; origin.line = 31;
    auto located = CurrentOrigin::with_origin(origin, [&] { return make({}, a); });
    try { ExprUtils::assert_valid_aggregation(*located, types); throw std::runtime_error("expected located analysis error"); }
    catch (const AnalysisException &e) { check(e.origin.line == 31, "MISSING_GROUP_BY preserves Aggregate origin"); }
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({}, agg(random)), types); }, "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION", "42845");
    auto bad_group = make({random}, Literal::true_literal());
    try { LogicalPlanIntegrity::validate_aggregate_expressions(bad_group, types); throw std::runtime_error("expected internal error"); }
    catch (const CatalystInternalError &) {}
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*bad_group, [](const auto &) { return TypeCheckResult{TypeCheckResult::Kind::Failure, "fixture rejected", {}}; }); },
                   "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822");
    auto grouped_expression = std::make_shared<Not>(a);
    ExprUtils::assert_valid_aggregation(*make({grouped_expression}, std::make_shared<Not>(a)), types);
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({grouped_expression}, a), types); }, "MISSING_AGGREGATION", "42803");
    auto scalar = std::make_shared<ScalarSubquery>(leaf, Expression::Children{a});
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, scalar), types); }, "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION", "0A000");
    ExprUtils::assert_valid_aggregation(*make({scalar}, scalar), types);
    auto join_only_scalar = std::make_shared<ScalarSubquery>(leaf, Expression::Children{}, ExprId::new_expr_id(), Expression::Children{a});
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, join_only_scalar), types); }, "SCALAR_SUBQUERY_IS_IN_GROUP_BY_OR_AGGREGATE_FUNCTION", "0A000");
    ExprUtils::assert_valid_aggregation(*make({}, agg(Literal::true_literal(), agg(b))), types);
    auto spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{},
        std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<CurrentRow>(), std::make_shared<CurrentRow>()));
    analysis_error([&] { ExprUtils::assert_valid_aggregation(*make({a}, std::make_shared<WindowExpression>(std::make_shared<Not>(b), spec)), types); }, "MISSING_AGGREGATION", "42803");
    // collectFirst stops at the first matching Aggregate even when it passes.
    auto bad_child = make({}, a);
    auto outer = std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{std::make_shared<Alias>(Literal::true_literal(), "ok")}, bad_child);
    check(!LogicalPlanIntegrity::validate_aggregate_expressions(outer, types), "aggregate matched-None boundary is preserved");
    check(LogicalPlanIntegrity::validate_aggregate_expressions(std::make_shared<Node>(bad_child), types).has_value(), "nonaggregate wrapper descends to invalid aggregate");
    bool native_error = false;
    try { ExprUtils::assert_valid_aggregation(*valid, [](const auto &) -> TypeCheckResult { throw std::runtime_error("native probe failure"); }); }
    catch (const std::runtime_error &e) { native_error = std::string(e.what()) == "native probe failure"; }
    check(native_error, "native capability errors are not turned into validation success");
    try { ExprUtils::assert_valid_aggregation(*valid); throw std::runtime_error("expected missing backend rejection"); } catch (const std::logic_error &) {}
}
void location_and_chain(const ExprUtils::GroupingTypeCheck &types) {
    auto a = std::make_shared<AttributeReference>("a", d::LogicalType::BOOLEAN);
    auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto aggregate = agg(a);
    auto filter = std::make_shared<Filter>(aggregate, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*filter).size() == 1, "filter cannot host aggregates");
    auto metrics = std::make_shared<CollectMetrics>("event", CollectMetrics::Metrics{std::make_shared<Alias>(aggregate, "metric")}, leaf, 0);
    check(PlanHelper::special_expressions_in_unsupported_operator(*metrics).empty(), "metrics can host aggregate expressions");
    auto lateral = std::make_shared<LateralSubquery>(std::make_shared<OneRowRelation>(), Expression::Children{aggregate});
    auto join = std::make_shared<LateralJoin>(leaf, lateral, std::make_shared<Inner>(), std::nullopt);
    check(PlanHelper::special_expressions_in_unsupported_operator(*join).empty(), "lateral outer expression allowance without aggregate join predicates");
    auto join_bad = std::make_shared<LateralJoin>(leaf, lateral, std::make_shared<Inner>(), aggregate);
    check(PlanHelper::special_expressions_in_unsupported_operator(*join_bad).size() == 2, "aggregate condition invalidates lateral allowance for every aggregate expression");
    auto right_bad = std::make_shared<LateralSubquery>(std::make_shared<OneRowRelation>(), Expression::Children{}, ExprId::new_expr_id(), Expression::Children{aggregate});
    check(PlanHelper::special_expressions_in_unsupported_operator(*std::make_shared<LateralJoin>(leaf, right_bad, std::make_shared<Inner>(), std::nullopt)).size() == 1,
          "lateral right joinCond aggregate is checked");
    auto generator = std::make_shared<GeneratorFixture>(a);
    auto result = std::make_shared<AttributeReference>("generated", d::LogicalType::BOOLEAN);
    auto generate = std::make_shared<Generate>(generator, std::vector<int32_t>{}, false, std::nullopt,
                                               LogicalPlan::Attributes{result}, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*generate).empty(), "Generate is an allowed generator location");
    auto udtf = std::make_shared<UdtfFixture>(leaf, generator, LogicalPlan::Attributes{result});
    check(PlanHelper::special_expressions_in_unsupported_operator(*udtf).empty() && udtf->output().size() == 2 && udtf->produced_attributes() == AttributeSet(result),
          "source UDTF framework exception maps to native Generator-backed logical family");
    check(!PlanHelper::special_expressions_in_unsupported_operator(*std::make_shared<Node>(leaf, LogicalPlan::Expressions{generator})).empty(), "generator elsewhere is invalid");
    auto frame = std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<CurrentRow>(), std::make_shared<CurrentRow>());
    auto spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, frame);
    auto window_expression = std::make_shared<WindowExpression>(aggregate, spec);
    auto window_alias = std::make_shared<Alias>(window_expression, "window");
    auto window = std::make_shared<Window>(Window::WindowExpressions{window_alias}, Expression::Children{}, SortOrder::Ordering{}, leaf);
    check(PlanHelper::special_expressions_in_unsupported_operator(*window).empty(), "Window admits window and nested aggregate descriptions");
    check(PlanHelper::special_expressions_in_unsupported_operator(*std::make_shared<Node>(leaf, LogicalPlan::Expressions{window_expression})).size() == 2,
          "ordinary node rejects both window and aggregate expression in preorder");
    auto hidden = std::make_shared<ScalarSubquery>(filter);
    check(PlanHelper::special_expressions_in_unsupported_operator(*std::make_shared<Node>(leaf, LogicalPlan::Expressions{hidden})).empty(), "position check does not traverse embedded plan scope");
    auto full = LogicalPlanIntegrity::validate_optimized_plan(filter, filter, false, types);
    check(full && full->find("Special expressions are placed") == 0 && full->find("Previous schema:") != std::string::npos, "full chain special-position check precedes remaining validators and adds source context");
    check(!LogicalPlanIntegrity::validate_optimized_plan(filter, filter, true, {}), "lightweight check only cares about resolution regression");
    auto bad_aggregate = std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{a}, leaf);
    check(LogicalPlanIntegrity::validate_optimized_plan(bad_aggregate, bad_aggregate, false, types)->find("Aggregate: ") == 0,
          "full chain reaches aggregation after other structural checks pass");
    auto reused = std::make_shared<Project>(Project::ProjectList{
        std::make_shared<Alias>(std::make_shared<Not>(a), "changed", a->expr_id())}, leaf);
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, reused, false, types)->find("An alias reuses") == 0,
          "ExprId errors precede simultaneous schema changes");
    auto unresolved = std::make_shared<Node>(leaf, LogicalPlan::Expressions{}, false);
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, unresolved, true).has_value() &&
          !LogicalPlanIntegrity::validate_optimized_plan(unresolved, unresolved, true), "source lightweight transition matrix");
    auto dangling = std::make_shared<AttributeReference>("dangling", d::LogicalType::BOOLEAN);
    auto bad_refs = std::make_shared<Node>(leaf, LogicalPlan::Expressions{dangling});
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, bad_refs, false, types)->find("Aliases ") == 0, "full chain checks dangling refs after unchanged schema");
    auto schema_bad = std::make_shared<Node>(leaf, LogicalPlan::Expressions{dangling}, true, LogicalPlan::Attributes{a->with_name("changed")});
    check(LogicalPlanIntegrity::validate_optimized_plan(leaf, schema_bad, false, types)->find("The plan output schema has changed") == 0, "schema error has priority over dangling references");
    for (bool full_mode : {true, false}) {
        try { ExecutorFixture(full_mode, types).execute(leaf); throw std::runtime_error("expected executor failure"); }
        catch (const PlanValidationError &e) { check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH" && e.parameters().at("batch") == "Validation", "RuleExecutor uses real full/lightweight hooks"); }
    }
    try { ExecutorFixture(true, types).execute(unresolved); throw std::runtime_error("expected input validation failure"); }
    catch (const PlanValidationError &e) { check(e.error_class() == "PLAN_VALIDATION_FAILED_RULE_EXECUTOR", "full input validation runs before rules"); }
}
} // namespace
int main() {
    try {
        d::DuckDB db(nullptr); d::Connection connection(db); cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
        ExprUtils::GroupingTypeCheck types = [&](const auto &type) { return compiler.check_grouping_type(type); };
        aggregation(types); location_and_chain(types);
        auto variant = std::make_shared<AttributeReference>("v", d::LogicalType::VARIANT());
        auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{variant});
        auto grouped = std::make_shared<Aggregate>(Expression::Children{variant}, Aggregate::AggregateList{variant}, leaf);
        ExprUtils::assert_valid_aggregation(*grouped, types);
        auto actual = connection.Query("SELECT count(*)::BIGINT FROM (SELECT v FROM (VALUES (1::VARIANT), (1::VARIANT), (2::VARIANT)) t(v) GROUP BY v)");
        if (actual->HasError()) throw std::runtime_error(actual->GetError());
        auto batch = actual->Fetch();
        check(batch && batch->size() == 1 && batch->GetValue(0, 0).GetValue<int64_t>() == 2,
              "native VARIANT grouping has native capability and actual native grouping evidence");
        std::cout << "Full logical plan integrity and native grouping contracts passed\n"; return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
