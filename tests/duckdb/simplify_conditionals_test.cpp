#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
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
    throw std::runtime_error("expected rejection: " + text);
}
class Flagged final : public c::UnaryExpression {
public:
    Flagged(Expr child, bool deterministic, bool throwable = false)
        : UnaryExpression(std::move(child)), deterministic_(deterministic), throwable_(throwable) {}
    bool nullable() const override { return child()->nullable(); }
    bool deterministic() const override { return deterministic_; }
    bool throwable() const override { return throwable_; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "ConditionalEffectFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &e) const override {
        const auto &f = static_cast<const Flagged &>(e);
        return deterministic_ == f.deterministic_ && throwable_ == f.throwable_;
    }
    size_t parameter_hash() const override { return deterministic_ | (throwable_ << 1); }
    Expr copy_with_children(Children children) const override {
        return std::make_shared<Flagged>(children.at(0), deterministic_, throwable_);
    }
private:
    const bool deterministic_, throwable_;
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
public:
    explicit Executor(c::SimplifyConditionals::EqualityFactory equality = {}, bool enabled = true)
        : equality_(std::move(equality)), enabled_(enabled) {}
protected:
    std::string name() const override { return "SimplifyConditionalsFixture"; }
    std::vector<Batch> batches() const override {
        std::vector<std::shared_ptr<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled_) rules.push_back(std::make_shared<c::SimplifyConditionals>(equality_));
        return {{"Simplify Conditionals", fixed_point(50), std::move(rules)}};
    }
private:
    c::SimplifyConditionals::EqualityFactory equality_;
    bool enabled_;
};
Expr integer(int n) { return std::make_shared<c::Literal>(d::Value::INTEGER(n)); }
Expr null_value(const d::LogicalType &type) { return std::make_shared<c::Literal>(d::Value(type)); }
Expr if_then(Expr condition, Expr yes, Expr no) { return std::make_shared<c::If>(condition, yes, no); }
Expr when(c::CaseWhen::Branches branches, Expr otherwise = {}) {
    return std::make_shared<c::CaseWhen>(std::move(branches), otherwise);
}
Plan project(Expr expression) {
    return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(expression, "out")},
        std::make_shared<c::OneRowRelation>());
}
Expr result(const Plan &plan) {
    return std::dynamic_pointer_cast<const c::Alias>(
        std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();
}
void source_contracts() {
    const Expr t = c::Literal::true_literal(), f = c::Literal::false_literal();
    const Expr n = null_value(d::LogicalType::BOOLEAN), v = integer(7), w = integer(9);
    const Expr p = std::make_shared<c::AttributeReference>("p", d::LogicalType::BOOLEAN, false);
    const Expr q = std::make_shared<c::AttributeReference>("q", d::LogicalType::BOOLEAN);
    const Expr volatile_p = std::make_shared<Flagged>(p, false);
    const Expr volatile_q = std::make_shared<Flagged>(q, false);
    auto simplify = [&](const Expr &e) { return result(Executor().execute(project(e))); };
    auto equivalent = [&](const Expr &e, const Expr &expected) {
        check(simplify(e)->semantic_equals(*expected), "source structural conditional result differs");
    };
    equivalent(if_then(t, v, w), v);
    equivalent(if_then(f, v, w), w);
    equivalent(if_then(n, v, w), w);
    equivalent(if_then(p, t, f), p);
    equivalent(if_then(p, f, t), std::make_shared<c::Not>(p));
    equivalent(if_then(p, v, integer(7)), v);
    auto unstable_if = if_then(volatile_p, v, v);
    check(simplify(unstable_if) == unstable_if, "non-deterministic If predicate is retained");
    equivalent(if_then(std::make_shared<Flagged>(p, true, true), v, v), v);
    auto volatile_output = if_then(p, volatile_q, volatile_q);
    check(simplify(volatile_output) == volatile_output, "pointer-identical volatile values are not semantically equal");
    equivalent(when({}, v), v);
    equivalent(if_then(p, n, f), std::make_shared<c::And>(p, n));
    equivalent(if_then(p, n, t), std::make_shared<c::Or>(std::make_shared<c::Not>(p), n));
    equivalent(if_then(p, f, n), std::make_shared<c::And>(std::make_shared<c::Not>(p), n));
    equivalent(if_then(p, t, n), std::make_shared<c::Or>(p, n));
    for (const auto &b : {t, f}) {
        auto yes_null = if_then(q, n, b), no_null = if_then(q, b, n);
        check(simplify(yes_null) == yes_null && simplify(no_null) == no_null,
            "nullable predicate excludes NULL/Boolean And/Or rewrites");
    }
    equivalent(when({{f, v}, {p, w}, {n, v}}), when({{p, w}}));
    equivalent(when({{f, v}, {n, w}}, v), v);
    equivalent(when({{f, v}, {n, w}}), null_value(d::LogicalType::INTEGER));
    equivalent(when({{t, v}, {p, w}}), v);
    equivalent(when({{p, w}, {t, v}, {q, w}}, w), when({{p, w}, {t, v}}));
    equivalent(when({{p, v}, {q, integer(7)}}, integer(7)), v);
    equivalent(when({{q, null_value(d::LogicalType::INTEGER)}}), null_value(d::LogicalType::INTEGER));
    auto nondet = std::dynamic_pointer_cast<const c::CaseWhen>(simplify(
        when({{volatile_p, v}, {p, v}, {volatile_q, v}, {q, v}, {p, v}}, integer(7))));
    check(nondet && nondet->branches().size() == 3 &&
        nondet->branches()[0].first == volatile_p && nondet->branches()[1].first == p &&
        nondet->branches()[2].first == volatile_q && nondet->else_value(),
        "retain original prefix through last nondeterministic condition, discard only deterministic tail");
    auto null_nondet = std::dynamic_pointer_cast<const c::CaseWhen>(simplify(
        when({{volatile_p, n}, {p, n}}, n)));
    check(null_nondet && null_nondet->branches().size() == 1 && !null_nondet->else_value(),
        "all NULL outputs retain volatile condition and omit explicit NULL else");
    equivalent(when({{q, v}}, null_value(d::LogicalType::INTEGER)), when({{q, v}}));
    equivalent(when({{p, t}}, f), p);
    equivalent(when({{p, f}}, t), std::make_shared<c::Not>(p));
    auto one_pass = project(when({{t, v}, {f, w}}));
    auto intermediate = result(c::SimplifyConditionals().apply(one_pass));
    check(std::dynamic_pointer_cast<const c::CaseWhen>(intermediate) &&
        result(Executor().execute(one_pass)) == v, "source first-match precedence requires a later pass after false-branch pruning");
    auto nested = project(if_then(p, if_then(t, v, w), v));
    check(result(c::SimplifyConditionals().apply(nested)) == v, "expression traversal is bottom-up inside one plan visit");
    auto no_op = project(v);
    check(c::SimplifyConditionals().apply(no_op) == no_op && Executor({}, false).execute(one_pass) == one_pass,
        "pattern pruning and independent rule exclusion preserve exact plan");
    auto limited = std::make_shared<c::LocalLimit>(integer(1), one_pass);
    auto rewritten = std::dynamic_pointer_cast<const c::LocalLimit>(Executor().execute(limited));
    check(rewritten && result(rewritten->child()) == v, "plan traversal reaches nested expressions");
    rejects([&] { simplify(if_then(q, t, f)); }, "requires native NULL-safe equality");
    c::SimplifyConditionals invalid([](const Expr &l, const Expr &r) {
        return std::make_shared<c::EqualNullSafe>(l, r);
    });
    rejects([&] { invalid.apply(project(if_then(q, t, f))); }, "invalid native NULL-safe equality");
    rejects([&] { c::SimplifyConditionals().apply(nullptr); }, "null conditional");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] {
        rejects([&] { c::SimplifyConditionals().apply(one_pass); }, "transform method called in Analyzer");
    });
    auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"x", d::LogicalType::INTEGER, false, {}, {}}});
    Expr struct_null = std::make_shared<c::Literal>(d::Value(struct_type), annotations);
    auto generated = simplify(when({{f, struct_null}}));
    check(generated->data_type() == struct_type && generated->nullable() &&
        c::same_type_annotations(generated->type_annotations(), annotations), "typed NULL retains native nested type annotations");
}
void native_truth_tables() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto p = std::make_shared<c::AttributeReference>("p", d::LogicalType::BOOLEAN, false);
    auto q = std::make_shared<c::AttributeReference>("q", d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({p, q}));
    size_t bindings = 0;
    c::SimplifyConditionals::EqualityFactory factory = [&](const Expr &l, const Expr &r) {
        ++bindings;
        return std::dynamic_pointer_cast<const c::EqualNullSafe>(
            compiler.bind_comparison(std::make_shared<c::EqualNullSafe>(l, r)));
    };
    Executor optimizer(factory);
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BOOLEAN, d::LogicalType::BOOLEAN});
    input.SetChildCardinality(6);
    const std::vector<d::Value> values{d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN)};
    for (d::idx_t i = 0; i < 6; ++i) {
        input.data[0].SetValue(i, d::Value::BOOLEAN(i < 3));
        input.data[1].SetValue(i, values[i % 3]);
    }
    auto evaluate = [&](const Expr &e) {
        auto native = compiler.compile(e);
        auto output = d::make_uniq<d::DataChunk>();
        output->Initialize(d::Allocator::DefaultAllocator(), {native->GetReturnType()});
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            executor.Execute(input, *output);
        });
        return output;
    };
    std::vector<Expr> literals{c::Literal::true_literal(), c::Literal::false_literal(), null_value(d::LogicalType::BOOLEAN)};
    size_t checked = 0;
    for (const Expr &condition : std::vector<Expr>{p, q}) for (const auto &yes : literals) for (const auto &no : literals) {
        for (const auto &original : {if_then(condition, yes, no), when({{condition, yes}}, no)}) {
            auto simplified = result(optimizer.execute(project(original)));
            auto before = evaluate(original), after = evaluate(simplified);
            check(before->size() == 6 && after->size() == 6, "native expression execution retains row cardinality");
            for (d::idx_t i = 0; i < 6; ++i) {
                check(d::Value::NotDistinctFrom(before->GetValue(0, i), after->GetValue(0, i)),
                    "original and simplified native results differ on complete Boolean/NULL matrix");
                ++checked;
            }
        }
    }
    check(checked == 216 && bindings == 4, "all 216 values checked; only four nullable Boolean-shape rewrites bind equality");
    auto bad = compiler.bind_cast(std::make_shared<c::Cast>(std::make_shared<c::Literal>(d::Value("bad")), d::LogicalType::INTEGER));
    auto unreachable = if_then(c::Literal::true_literal(), integer(7), bad);
    auto observed = compiler.evaluate_constant(result(optimizer.execute(project(unreachable))));
    check(observed == d::Value::INTEGER(7), "unreachable native throwing branch is eliminated");
    auto still_reachable = if_then(p, bad, integer(7));
    check(result(optimizer.execute(project(still_reachable))) == still_reachable, "reachable throwing branch remains in plan");
    auto expected = connection.Query("SELECT CASE WHEN true THEN 7 ELSE CAST('bad' AS INTEGER) END");
    check(!expected->HasError() && expected->Fetch()->GetValue(0, 0) == observed, "unreachable-error behavior agrees with native SQL oracle");
}
void native_comparison_case_order() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto text = std::make_shared<c::AttributeReference>("text", d::LogicalType::VARCHAR);
    cspark::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({text}));
    auto predicate = compiler.bind_cast(std::make_shared<c::Cast>(text, d::LogicalType::BOOLEAN));
    auto conditional = if_then(predicate, integer(1), integer(2));
    auto missing = null_value(d::LogicalType::INTEGER);
    auto equal = [&](Expr left, Expr right) {
        return compiler.bind_comparison(std::make_shared<c::EqualTo>(std::move(left), std::move(right)));
    };
    auto null_safe = [&](Expr left, Expr right) {
        return compiler.bind_comparison(std::make_shared<c::EqualNullSafe>(std::move(left), std::move(right)));
    };
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR});
    input.SetValue(0, 0, d::Value("invalid_boolean"));
    input.SetCardinality(1);
    auto execute = [&](const Expr &expression) {
        auto native = compiler.compile(expression);
        d::DataChunk output;
        output.Initialize(d::Allocator::DefaultAllocator(), {native->GetReturnType()});
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*connection.context, *native);
            executor.Execute(input, output);
        });
        check(output.size() == 1, "native CASE evaluation retains cardinality");
        return output.GetValue(0, 0);
    };
    // A foldable, deterministic, nonthrowing left operand can still suppress
    // evaluation of the right CASE. Moving CASE above it introduces an error.
    check(missing->foldable() && missing->deterministic() && !missing->throwable(), "NULL literal satisfies weak pushdown guards");
    check(execute(equal(missing, conditional)).IsNull(), "native ordinary comparison skips right CASE after constant NULL");
    auto distributed = if_then(predicate, equal(missing, integer(1)), equal(missing, integer(2)));
    rejects([&] { execute(distributed); }, "Could not convert");
    // SPECIAL_HANDLING null-safe equality does evaluate the CASE in both forms.
    rejects([&] { execute(null_safe(missing, conditional)); }, "Could not convert");
    auto distributed_null_safe = if_then(predicate, null_safe(missing, integer(1)), null_safe(missing, integer(2)));
    rejects([&] { execute(distributed_null_safe); }, "Could not convert");
}
}
int main() {
    try {
        source_contracts(); native_truth_tables(); native_comparison_case_order();
        std::cout << "SimplifyConditionals source cases and 216 native Boolean/NULL results passed\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
