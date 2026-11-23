#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/common/cancellation.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using Expr = c::Expression::Ptr;
using Plan = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal: " + text);
}
Expr lit(d::Value value) { return std::make_shared<c::Literal>(std::move(value)); }
Expr number(int n) { return lit(d::Value::INTEGER(n)); }
Expr null_value(const d::LogicalType &type) { return lit(d::Value(type)); }
Plan project(Expr e, Plan child = std::make_shared<c::OneRowRelation>()) {
    return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(e, "out")}, child);
}
Expr result(const Plan &plan) {
    return std::dynamic_pointer_cast<const c::Alias>(
        std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();
}
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    Executor(c::ConstantFolding::Evaluator evaluator, bool enabled = true, bool fixed = false)
        : evaluator_(std::move(evaluator)), enabled_(enabled), fixed_(fixed) {}
protected:
    std::string name() const override { return "ConstantFoldingFixture"; }
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled_) rules.push_back(std::make_shared<c::ConstantFolding>(evaluator_));
        return {{"Constant Folding", fixed_ ? fixed_point(50) : once, std::move(rules)}};
    }
private:
    c::ConstantFolding::Evaluator evaluator_;
    bool enabled_, fixed_;
};
class ConditionalExecutor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    ConditionalExecutor(c::ConstantFolding::Evaluator evaluator, c::SimplifyConditionals::EqualityFactory equality)
        : evaluator_(std::move(evaluator)), equality_(std::move(equality)) {}
protected:
    std::string name() const override { return "NativeConditionalBatchFixture"; }
    std::vector<Batch> batches() const override {
        return {{"Conditional expressions", fixed_point(10), {
            std::make_shared<c::ConstantFolding>(evaluator_),
            std::make_shared<c::SimplifyConditionals>(equality_)}}};
    }
private:
    const c::ConstantFolding::Evaluator evaluator_;
    const c::SimplifyConditionals::EqualityFactory equality_;
};
void run() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto a = std::make_shared<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto p = std::make_shared<c::AttributeReference>("p", d::LogicalType::BOOLEAN);
    auto text = std::make_shared<c::AttributeReference>("text", d::LogicalType::VARCHAR);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a, p, text}));
    size_t calls = 0;
    c::ConstantFolding::Evaluator evaluator = [&](const Expr &expression) {
        ++calls;
        return compiler.evaluate_for_folding(expression);
    };
    c::ConstantFolding rule(evaluator);
    auto simplify = [&](const Expr &expression) { return result(rule.apply(project(expression))); };
    auto equal_value = [&](const Expr &expression, const d::Value &expected) {
        auto simplified = simplify(expression);
        auto folded = std::dynamic_pointer_cast<const c::Literal>(simplified);
        if (!folded || !d::Value::NotDistinctFrom(folded->value(), expected))
            throw std::runtime_error("folded native value differs: " + expression->tree_string() +
                "expected: " + expected.ToString() + ", actual: " + simplified->tree_string());
    };
    auto bad_cast = [&] { return compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER)); };
    auto coalesce = [](c::Expression::Children children) { return std::make_shared<c::Coalesce>(std::move(children)); };
    auto literal = number(7);
    check(simplify(literal) == literal && calls == 0, "literal bypass avoids evaluation/allocation");
    auto cast = compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("42")), d::LogicalType::INTEGER));
    equal_value(cast, d::Value::INTEGER(42));
    auto try_cast = compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER, c::CastMode::Try));
    equal_value(coalesce({try_cast, number(3)}), d::Value::INTEGER(3));
    equal_value(std::make_shared<c::IsNull>(null_value(d::LogicalType::INTEGER)), d::Value::BOOLEAN(true));
    equal_value(std::make_shared<c::IsNotNull>(null_value(d::LogicalType::INTEGER)), d::Value::BOOLEAN(false));
    equal_value(std::make_shared<c::Not>(null_value(d::LogicalType::BOOLEAN)), d::Value(d::LogicalType::BOOLEAN));
    auto bound_equal = compiler.bind_comparison(std::make_shared<c::EqualTo>(number(1), number(1)));
    equal_value(bound_equal, d::Value::BOOLEAN(true));
    auto partial = coalesce({a, cast});
    auto partially_folded = std::dynamic_pointer_cast<const c::Coalesce>(simplify(partial));
    check(partially_folded && partially_folded->children()[0] == a &&
        std::dynamic_pointer_cast<const c::Literal>(partially_folded->children()[1]), "nonfoldable parent folds its constant child");
    auto safe_short_circuit = std::make_shared<c::If>(c::Literal::true_literal(), number(7), bad_cast());
    const size_t before_short_circuit = calls;
    equal_value(safe_short_circuit, d::Value::INTEGER(7));
    check(calls == before_short_circuit + 1 && !safe_short_circuit->false_value()->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
        "foldable conditional evaluates whole expression once, without pre-evaluating unreachable child");
    equal_value(coalesce({number(9), bad_cast()}), d::Value::INTEGER(9));
    auto whole_bad = std::make_shared<c::If>(compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::BOOLEAN)), number(7), number(8));
    rejects([&] { simplify(whole_bad); }, "Could not convert");
    auto failed = bad_cast();
    auto conditional = std::make_shared<c::If>(p, failed, number(7));
    const size_t before_failure = calls;
    check(simplify(conditional) == conditional && failed->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE).has_value(),
        "nonfoldable conditional retains native conversion failure and adds source tag");
    check(calls == before_failure + 1, "failing branch is attempted exactly once");
    check(simplify(conditional) == conditional && calls == before_failure + 1,
        "failed-evaluation tag prevents repeated evaluation in a new plan");
    // Tag precedence applies outside the original conditional too, as in source.
    check(simplify(failed) == failed, "failed tag is persistent expression metadata");
    auto direct_bad = bad_cast();
    rejects([&] { simplify(direct_bad); }, "Could not convert");
    check(!direct_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE), "unconditional failure propagates without tag");
    auto inner_predicate_bad = compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("bad")), d::LogicalType::BOOLEAN));
    auto conditional_predicate = std::make_shared<c::If>(std::make_shared<c::And>(p, inner_predicate_bad), number(7), number(8));
    check(simplify(conditional_predicate) == conditional_predicate &&
        inner_predicate_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
        "source marks all children of nonfoldable conditional, including predicate, conditional");
    auto tagged = std::make_shared<c::If>(p, cast, number(8));
    tagged->set_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE, std::monostate{});
    auto tagged_result = std::dynamic_pointer_cast<const c::If>(simplify(tagged));
    check(std::dynamic_pointer_cast<const c::Literal>(tagged_result->true_value()) != nullptr,
        "nonfoldable conditional case precedes tag guard");
    auto safe_array = std::make_shared<c::CreateArray>(c::Expression::Children{a, number(4)});
    auto size = std::make_shared<c::Size>(safe_array);
    size->set_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE, std::monostate{});
    const size_t before_size = calls;
    equal_value(size, d::Value::INTEGER(2));
    check(calls == before_size, "source safe structural array length shortcut precedes tag guard and needs no evaluator");
    auto unsafe_element = compiler.bind_cast(std::make_shared<c::Cast>(text, d::LogicalType::INTEGER));
    auto unsafe_size = std::make_shared<c::Size>(std::make_shared<c::CreateArray>(c::Expression::Children{unsafe_element}));
    check(simplify(unsafe_size) == unsafe_size, "native throwing CAST cannot be removed using Spark's non-ANSI shortcut");
    auto safe_element = compiler.bind_cast(std::make_shared<c::Cast>(text, d::LogicalType::INTEGER, c::CastMode::Try));
    equal_value(std::make_shared<c::Size>(std::make_shared<c::CreateArray>(c::Expression::Children{safe_element})), d::Value::INTEGER(1));
    auto dynamic_map = std::make_shared<c::CreateMap>(c::Expression::Children{a, number(1)});
    auto map_size = std::make_shared<c::Size>(dynamic_map);
    check(simplify(map_size) == map_size, "native MAP NULL-key validation cannot be removed by a structural cardinality shortcut");
    auto duplicate_map = std::make_shared<c::CreateMap>(c::Expression::Children{number(1), number(2), number(1), number(3)});
    rejects([&] { simplify(std::make_shared<c::Size>(duplicate_map)); }, "unique");
    auto map = std::make_shared<c::CreateMap>(c::Expression::Children{number(1), number(2)});
    bool observed_fresh = false;
    c::ConstantFolding fresh_rule([&](const Expr &expression) {
        observed_fresh = expression != map && expression->fast_equals(*map);
        return compiler.evaluate_for_folding(expression);
    });
    check(std::dynamic_pointer_cast<const c::Literal>(result(fresh_rule.apply(project(map)))) && observed_fresh,
        "stateful expression is copied before native evaluation");
    const auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"x", d::LogicalType::INTEGER, false, {}, {}}});
    Expr struct_null = std::make_shared<c::Literal>(d::Value(struct_type), annotations);
    auto annotated_fold = simplify(coalesce({struct_null, struct_null}));
    check(c::same_type_annotations(annotated_fold->type_annotations(), annotations), "folding preserves nested annotations on literal result");
    auto local_empty = std::make_shared<c::LocalLimit>(number(0), project(number(1)));
    auto local_scalar = std::make_shared<c::ScalarSubquery>(local_empty);
    check(simplify(local_scalar) == local_scalar, "local partition bound is not a zero-global-row proof");
    auto empty = std::make_shared<c::GlobalLimit>(number(0), local_empty);
    auto scalar = std::make_shared<c::ScalarSubquery>(empty);
    equal_value(scalar, d::Value(d::LogicalType::INTEGER));
    auto nonempty = std::make_shared<c::ScalarSubquery>(project(number(1)));
    check(simplify(nonempty) == nonempty, "nonempty scalar subquery is not executed by constant folder");
    auto count_bug = std::make_shared<c::ScalarSubquery>(empty, c::Expression::Children{}, c::ExprId::new_expr_id(),
        c::Expression::Children{}, nullptr, true);
    check(simplify(count_bug) == count_bug, "source COUNT bug guard precedes zero-row substitution");
    c::ConstantFolding unguarded(evaluator, false);
    check(std::dynamic_pointer_cast<const c::Literal>(result(unguarded.apply(project(count_bug)))) != nullptr,
        "captured COUNT guard option independently controls its source branch");
    auto comparison = compiler.bind_comparison(std::make_shared<c::EqualTo>(scalar, number(1)));
    auto folded_same_pass = result(Executor(evaluator).execute(project(comparison)));
    check(std::dynamic_pointer_cast<const c::Literal>(folded_same_pass) && folded_same_pass->nullable(),
        "SPARK-53360: retry newly foldable parent after zero-row subquery replacement in same pass");
    auto scalar_conditional = coalesce({std::make_shared<c::ScalarSubquery>(empty), number(9)});
    auto one_pass = result(Executor(evaluator).execute(project(scalar_conditional)));
    check(std::dynamic_pointer_cast<const c::Coalesce>(one_pass) != nullptr,
        "source nonfoldable conditional maps children without immediate whole-expression retry");
    auto fixed = result(Executor(evaluator, true, true).execute(project(scalar_conditional)));
    check(std::dynamic_pointer_cast<const c::Literal>(fixed)->value() == d::Value::INTEGER(9),
        "real FixedPoint consumes later conditional folding");
    auto original = project(cast);
    check(Executor(evaluator, false).execute(original) == original, "optional rule exclusion leaves valid original plan");
    auto ineligible = std::make_shared<c::GetArrayItem>(std::make_shared<c::CreateArray>(c::Expression::Children{number(1)}), number(0), true);
    check(ineligible->foldable() && simplify(ineligible) == ineligible &&
        !ineligible->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE), "native lambda/invoke ineligibility is distinct from evaluation failure");
    c::ConstantFolding missing({});
    rejects([&] { missing.apply(project(cast)); }, "requires native constant evaluation");
    c::ConstantFolding invalid_type([](const Expr &) { return c::ConstantEvaluation::evaluated(d::Value("wrong")); });
    rejects([&] { invalid_type.apply(project(cast)); }, "result type differs");
    for (int failure_kind = 0; failure_kind < 3; ++failure_kind) {
        auto expression = bad_cast();
        c::ConstantFolding fatal([&](const Expr &) -> c::ConstantEvaluation {
            if (failure_kind == 0) throw cspark::Cancelled();
            if (failure_kind == 1) throw std::bad_alloc();
            throw std::logic_error("binding contract failure");
        });
        bool propagated = false;
        try { fatal.apply(project(std::make_shared<c::If>(p, expression, number(1)))); }
        catch (const std::exception &) { propagated = true; }
        check(propagated && !expression->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
            "cancellation, OOM and binding errors propagate even inside conditional");
    }
    rejects([&] { rule.apply(nullptr); }, "null constant folding");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] { rejects([&] { rule.apply(project(cast)); }, "transform method called in Analyzer"); });

    // Real native execution of a deferred failure on a safe and an unsafe row.
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::BOOLEAN, d::LogicalType::VARCHAR});
    input.SetChildCardinality(1);
    input.data[0].SetValue(0, d::Value::INTEGER(1));
    input.data[1].SetValue(0, d::Value::BOOLEAN(false));
    input.data[2].SetValue(0, d::Value("valid"));
    auto native = compiler.compile(conditional);
    d::Vector output(d::LogicalType::INTEGER);
    auto execute = [&] { connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output);
    }); };
    execute();
    check(output.GetValue(0) == d::Value::INTEGER(7), "deferred failure is skipped by native runtime on unreachable branch");
    input.data[1].SetValue(0, d::Value::BOOLEAN(true));
    rejects(execute, "Could not convert");
    // Retaining native map validation is observable even with known length.
    input.data[0].SetValue(0, d::Value(d::LogicalType::INTEGER));
    auto native_map_size = compiler.compile(simplify(map_size));
    rejects([&] { connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native_map_size); executor.ExecuteExpression(input, output);
    }); }, "NULL");
    auto discarded_bad = bad_cast();
    auto original_case = std::make_shared<c::CaseWhen>(c::CaseWhen::Branches{
        {c::Literal::false_literal(), discarded_bad}, {p, number(7)}}, number(7));
    auto original_plan = project(original_case);
    ConditionalExecutor combined(evaluator, [&](const Expr &left, const Expr &right) {
        return std::dynamic_pointer_cast<const c::EqualNullSafe>(compiler.bind_comparison(
            std::make_shared<c::EqualNullSafe>(left, right)));
    });
    auto optimized_plan = combined.execute(original_plan);
    auto combined_literal = std::dynamic_pointer_cast<const c::Literal>(result(optimized_plan));
    check(combined_literal && combined_literal->value() == d::Value::INTEGER(7) &&
        discarded_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE) &&
        optimized_plan->output()[0]->expr_id() == original_plan->output()[0]->expr_id(),
        "real FixedPoint composes native folding and source conditional simplification without changing output identity");
    auto before_native = compiler.compile(original_case), after_native = compiler.compile(result(optimized_plan));
    for (const auto &condition_value : {d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN)}) {
        input.data[1].SetValue(0, condition_value);
        d::Vector before_output(d::LogicalType::INTEGER), after_output(d::LogicalType::INTEGER);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor before_executor(*connection.context, *before_native);
            d::ExpressionExecutor after_executor(*connection.context, *after_native);
            before_executor.ExecuteExpression(input, before_output);
            after_executor.ExecuteExpression(input, after_output);
        });
        check(before_output.GetValue(0) == d::Value::INTEGER(7) && before_output.GetValue(0) == after_output.GetValue(0),
            "combined native batch preserves three-valued conditional result and unreachable-error behavior");
    }

    {
        auto membership=compiler.bind_in_set(std::make_shared<c::InSet>(number(1),
            c::LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        equal_value(membership,d::Value::BOOLEAN(true));
        auto null_membership=compiler.bind_in_set(std::make_shared<c::InSet>(number(2),
            c::LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        equal_value(null_membership,d::Value(d::LogicalType::BOOLEAN));
        auto disabled=Executor(evaluator,false).execute(project(membership));
        check(result(disabled)==membership && compiler.evaluate_constant(membership).GetValue<bool>(),
            "disabled ConstantFolding preserves a valid native InSet description");
        auto dependent=compiler.bind_in_set(std::make_shared<c::InSet>(a,c::LiteralValueSet({d::Value::INTEGER(1)})));
        check(simplify(dependent)->fast_equals(*dependent),"input-dependent InSet is not replaced by a planner constant");
        auto failing=compiler.bind_in_set(std::make_shared<c::InSet>(bad_cast(),c::LiteralValueSet({d::Value::INTEGER(1)})));
        rejects([&]{simplify(failing);},"Could not convert");
        auto conditional=simplify(std::make_shared<c::If>(p,failing,c::Literal::true_literal()));
        check(conditional->find([](const Expr &node){return node->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE).has_value();})!=nullptr,
            "conditional InSet failure uses source ConstantFolding deferred-error tags");
    }

    {
        c::StatisticsOptions options;options.constant_evaluator=evaluator;
        auto native_limit=compiler.bind_cast(std::make_shared<c::Cast>(lit(d::Value("2")),d::LogicalType::INTEGER));
        auto one=std::make_shared<c::OneRowRelation>();
        check(std::make_shared<c::GlobalLimit>(native_limit,one)->stats(options)==c::Statistics(16,2),
            "statistics row boundary evaluates native constant with same engine provider as ConstantFolding");
        rejects([&]{std::make_shared<c::Offset>(bad_cast(),one)->stats(options);},"Could not convert");
        options.cbo_enabled=true;
        auto known=std::make_shared<c::GlobalLimit>(number(2),one);
        auto alias=std::make_shared<c::Alias>(native_limit,"native_constant_alias");
        auto stats=std::make_shared<c::Project>(c::Project::ProjectList{alias},known)->stats(options);
        auto column=stats.attribute_stats.get(*alias->to_attribute());
        check(stats.size_in_bytes==24 && stats.row_count==2 && column && column->distinct_count==1 && column->min==d::Value::INTEGER(2),
            "CBO alias statistics are produced by real native constant Cast evaluation");
        auto empty=std::make_shared<c::GlobalLimit>(number(0),one);
        auto invalid_alias=std::make_shared<c::Alias>(bad_cast(),"invalid_constant");
        rejects([&]{std::make_shared<c::Project>(c::Project::ProjectList{invalid_alias},empty)->stats(options);},"Could not convert");
    }

}
}
int main() {
    try { run(); std::cout << "ConstantFolding source traversal, native evaluation and deferred failures passed\n"; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
