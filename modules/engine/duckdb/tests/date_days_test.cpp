#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "lemo/catalyst/analysis/binary_arithmetic_with_datetime_resolver.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/common/types/date.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected explicit rejection");
}
E lit(d::Value value) { return planning_node<Literal>(std::move(value)); }
E number(int32_t value) { return lit(d::Value::INTEGER(value)); }
E date(const char *value) { return lit(d::Value::DATE(d::Date::FromString(value))); }
P project(E expression) {
    return planning_node<Project>(Project::ProjectList{planning_node<Alias>(expression, "value")}, planning_node<OneRowRelation>());
}
E value(const P &plan) {
    return planning_cast<const Alias>(planning_cast<const Project>(plan)->project_list()[0])->child();
}
d::Value oracle(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    check(!result->HasError(), "independent SQL oracle failed");
    auto chunk = result->Fetch();
    check(chunk && chunk->size() == 1, "oracle cardinality");
    return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) {
    return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b);
}
void descriptions_and_resolution() {
    auto rule=planning_node<ResolveBinaryArithmetic>();
    const auto start = date("2016-02-28");
    for (auto mode : {EvalMode::Ansi, EvalMode::Legacy, EvalMode::Try}) {
        auto original = project(planning_node<Add>(start, number(1), mode));
        const auto original_alias = planning_cast<const Alias>(planning_cast<const Project>(original)->project_list()[0]);
        const TreeNodeTag<int> tag{"date_resolution"};
        original->set_tag_value(tag, 42);
        auto result = rule->apply(original);
        auto add = planning_cast<const DateAdd>(value(result));
        check(add && add->resolved() && add->start_date() == start && add->null_intolerant() && add->throwable(), "DateAdd permanent source contract");
        auto result_alias = planning_cast<const Alias>(planning_cast<const Project>(result)->project_list()[0]);
        check(result_alias->expr_id() == original_alias->expr_id() && result->get_tag_value(tag) == 42, "output identity and plan tags preserved");
        check(dynamic_cast<const Add *>(value(original).operator->()) && rule->apply(result)->fast_equals(*result), "original plan unchanged and rule idempotent");
    }
    auto reverse = value(rule->apply(project(planning_node<Add>(number(1), start))));
    check(planning_cast<const DateAdd>(reverse)->start_date() == start, "source DateAdd reversed addition branch");
    auto sub = value(rule->apply(project(planning_node<Subtract>(start, number(1)))));
    check(planning_cast<const DateSub>(sub)->days()->fast_equals(*number(1)), "source DateSub fallback");
    auto nested = value(rule->apply(project(planning_node<Add>(planning_node<Add>(start, number(1)), number(2)))));
    check(dynamic_cast<const DateAdd *>(nested.operator->()) && dynamic_cast<const DateAdd *>(nested->children()[0].operator->()), "bottom-up resolution makes outer date branch ready");
    auto numeric = planning_node<Add>(number(1), number(2));
    check(BinaryArithmeticWithDatetimeResolver::resolve(numeric) == numeric, "ordinary arithmetic is left for source coercion/binding");
    auto string = planning_node<Add>(start, lit(d::Value("1")));
    check(BinaryArithmeticWithDatetimeResolver::resolve(string) == string, "source string exclusion retained");
    auto pending = project(planning_node<Add>(start, planning_node<UnresolvedAttribute>(std::vector<std::string>{"days"})));
    check(rule->apply(pending)->fast_equals(*pending), "unresolved children wait");
    auto analyzed = project(planning_node<Add>(start, number(1)));
    analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "analyzed subtree is skipped");
    auto invalid = BinaryArithmeticWithDatetimeResolver::resolve(planning_node<Add>(start, start));
    check(dynamic_cast<const DateAdd *>(invalid.operator->()) && !invalid->resolved(), "Date plus Date reaches source input check");
    auto interval = lit(d::Value(d::LogicalType::INTERVAL));
    rejects([&] { rule->apply(project(planning_node<Add>(start, interval))); });
    rejects([&] { rule->apply(project(planning_node<Multiply>(interval, number(2)))); });
    rejects([&] { rule->apply(project(planning_node<Subtract>(start, start))); });
    rejects([&] { rule->apply(project(planning_node<Subtract>(lit(d::Value(d::LogicalType::TIMESTAMP)), number(1)))); });
    rejects([&] { BinaryArithmeticWithDatetimeResolver::resolve(start); });
    rejects([&] { rule->apply(P{}); });
}
void native_values() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    for (const auto &days : {d::Value::TINYINT(1), d::Value::SMALLINT(1), d::Value::INTEGER(1),
         d::Value::INTEGER(-365), d::Value::INTEGER(32768), d::Value::INTEGER(-32769)}) {
        const auto text = days.ToString();
        auto add = planning_node<DateAdd>(date("2016-02-28"), lit(days));
        auto sub = planning_node<DateSub>(date("2016-02-28"), lit(days));
        check(same(compiler.evaluate_constant(add), oracle(connection, "SELECT DATE '2016-02-28' + (" + text + ")::INTEGER")), "native DateAdd against SQL");
        check(same(compiler.evaluate_constant(sub), oracle(connection, "SELECT DATE '2016-02-28' - (" + text + ")::INTEGER")), "native DateSub against SQL");
        check(add->clone()->fast_equals(*add) && add->pretty_name() == "date_add" && sub->pretty_name() == "date_sub", "copy and source names");
    }
    for (int mask = 1; mask < 4; ++mask) {
        auto start = mask & 1 ? lit(d::Value(d::LogicalType::DATE)) : date("2016-02-28");
        auto days = mask & 2 ? lit(d::Value(d::LogicalType::INTEGER)) : number(1);
        check(compiler.evaluate_constant(planning_node<DateAdd>(start, days)).IsNull() &&
              compiler.evaluate_constant(planning_node<DateSub>(start, days)).IsNull(), "all typed NULL combinations");
    }
    auto invalid = planning_node<DateAdd>(date("2016-02-28"), lit(d::Value::BIGINT(1)));
    check(!invalid->resolved(), "BIGINT is not silently truncated to source integer day count");
    rejects([&] { compiler.compile(invalid); });
    rejects([&] { compiler.compile(planning_node<DateSub>(date("2016-02-28"), lit(d::Value("1")))); });
    auto bad = compiler.bind_cast(planning_node<Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto fallible = planning_node<DateAdd>(date("2016-02-28"), bad);
    check(fallible->throwable(), "native child error is retained");
    rejects([&] { compiler.evaluate_constant(fallible); });
    auto overflow = planning_node<DateAdd>(date("2016-02-28"), number(INT32_MAX));
    rejects([&] { compiler.evaluate_constant(overflow); });
}
void new_instance_rows() {
    E description;
    {
        d::DuckDB old_database(nullptr);
        d::Connection old_connection(old_database);
        description = value(planning_node<ResolveBinaryArithmetic>()->apply(project(planning_node<Add>(date("2016-02-28"), number(1)))));
        lemo::CatalystExpressionCompiler(old_connection, AttributeSeq({})).compile(description);
    }
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    check(same(lemo::CatalystExpressionCompiler(connection, AttributeSeq({})).evaluate_constant(description), oracle(connection, "SELECT DATE '2016-02-29'")), "permanent date description binds in a new native instance");
    auto a = planning_node<AttributeReference>("d", d::LogicalType::DATE);
    auto b = planning_node<AttributeReference>("n", d::LogicalType::INTEGER);
    auto result = value(planning_node<ResolveBinaryArithmetic>()->apply(project(planning_node<Add>(a, b))));
    auto native = lemo::CatalystExpressionCompiler(connection, AttributeSeq({a, b})).compile(result);
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::DATE, d::LogicalType::INTEGER});
    input.SetChildCardinality(4);
    auto day = oracle(connection, "SELECT DATE '2016-02-28'");
    for (size_t i = 0; i < 4; ++i) {
        input.data[0].SetValue(i, i == 1 ? d::Value(d::LogicalType::DATE) : day);
        input.data[1].SetValue(i, i == 2 ? d::Value(d::LogicalType::INTEGER) : d::Value::INTEGER(1));
    }
    d::Vector output(d::LogicalType::DATE);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native);
        executor.ExecuteExpression(input, output);
    });
    auto leap = oracle(connection, "SELECT DATE '2016-02-29'");
    check(same(output.GetValue(0), leap) && output.GetValue(1).IsNull() && output.GetValue(2).IsNull() && same(output.GetValue(3), leap), "native column batch preserves NULLs and duplicates");
}
}

TEST(CatalystDateDays, DescriptionsAndResolution) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        descriptions_and_resolution();
    });
    host.close();
}

TEST(CatalystDateDays, NativeValues) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        native_values();
    });
    host.close();
}

TEST(CatalystDateDays, NewInstanceRows) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        new_instance_rows();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
