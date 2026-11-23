#include "cspark/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "cspark/catalyst/analysis/binary_arithmetic_with_datetime_resolver.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/common/types/date.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected explicit rejection");
}
E lit(d::Value value) { return std::make_shared<Literal>(std::move(value)); }
E number(int32_t value) { return lit(d::Value::INTEGER(value)); }
E date(const char *value) { return lit(d::Value::DATE(d::Date::FromString(value))); }
P project(E expression) {
    return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(expression, "value")}, std::make_shared<OneRowRelation>());
}
E value(const P &plan) {
    return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(plan)->project_list()[0])->child();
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
    ResolveBinaryArithmetic rule;
    const auto start = date("2016-02-28");
    for (auto mode : {EvalMode::Ansi, EvalMode::Legacy, EvalMode::Try}) {
        auto original = project(std::make_shared<Add>(start, number(1), mode));
        const auto original_alias = std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(original)->project_list()[0]);
        const TreeNodeTag<int> tag{"date_resolution"};
        original->set_tag_value(tag, 42);
        auto result = rule.apply(original);
        auto add = std::dynamic_pointer_cast<const DateAdd>(value(result));
        check(add && add->resolved() && add->start_date() == start && add->null_intolerant() && add->throwable(), "DateAdd permanent source contract");
        auto result_alias = std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(result)->project_list()[0]);
        check(result_alias->expr_id() == original_alias->expr_id() && result->get_tag_value(tag) == 42, "output identity and plan tags preserved");
        check(dynamic_cast<const Add *>(value(original).get()) && rule.apply(result)->fast_equals(*result), "original plan unchanged and rule idempotent");
    }
    auto reverse = value(rule.apply(project(std::make_shared<Add>(number(1), start))));
    check(std::dynamic_pointer_cast<const DateAdd>(reverse)->start_date() == start, "source DateAdd reversed addition branch");
    auto sub = value(rule.apply(project(std::make_shared<Subtract>(start, number(1)))));
    check(std::dynamic_pointer_cast<const DateSub>(sub)->days()->fast_equals(*number(1)), "source DateSub fallback");
    auto nested = value(rule.apply(project(std::make_shared<Add>(std::make_shared<Add>(start, number(1)), number(2)))));
    check(dynamic_cast<const DateAdd *>(nested.get()) && dynamic_cast<const DateAdd *>(nested->children()[0].get()), "bottom-up resolution makes outer date branch ready");
    auto numeric = std::make_shared<Add>(number(1), number(2));
    check(BinaryArithmeticWithDatetimeResolver::resolve(numeric) == numeric, "ordinary arithmetic is left for source coercion/binding");
    auto string = std::make_shared<Add>(start, lit(d::Value("1")));
    check(BinaryArithmeticWithDatetimeResolver::resolve(string) == string, "source string exclusion retained");
    auto pending = project(std::make_shared<Add>(start, std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"days"})));
    check(rule.apply(pending)->fast_equals(*pending), "unresolved children wait");
    auto analyzed = project(std::make_shared<Add>(start, number(1)));
    analyzed->set_analyzed();
    check(rule.apply(analyzed) == analyzed, "analyzed subtree is skipped");
    auto invalid = BinaryArithmeticWithDatetimeResolver::resolve(std::make_shared<Add>(start, start));
    check(dynamic_cast<const DateAdd *>(invalid.get()) && !invalid->resolved(), "Date plus Date reaches source input check");
    auto interval = lit(d::Value(d::LogicalType::INTERVAL));
    rejects([&] { rule.apply(project(std::make_shared<Add>(start, interval))); });
    rejects([&] { rule.apply(project(std::make_shared<Multiply>(interval, number(2)))); });
    rejects([&] { rule.apply(project(std::make_shared<Subtract>(start, start))); });
    rejects([&] { rule.apply(project(std::make_shared<Subtract>(lit(d::Value(d::LogicalType::TIMESTAMP)), number(1)))); });
    rejects([&] { BinaryArithmeticWithDatetimeResolver::resolve(start); });
    rejects([&] { rule.apply(nullptr); });
}
void native_values() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    for (const auto &days : {d::Value::TINYINT(1), d::Value::SMALLINT(1), d::Value::INTEGER(1),
         d::Value::INTEGER(-365), d::Value::INTEGER(32768), d::Value::INTEGER(-32769)}) {
        const auto text = days.ToString();
        auto add = std::make_shared<DateAdd>(date("2016-02-28"), lit(days));
        auto sub = std::make_shared<DateSub>(date("2016-02-28"), lit(days));
        check(same(compiler.evaluate_constant(add), oracle(connection, "SELECT DATE '2016-02-28' + (" + text + ")::INTEGER")), "native DateAdd against SQL");
        check(same(compiler.evaluate_constant(sub), oracle(connection, "SELECT DATE '2016-02-28' - (" + text + ")::INTEGER")), "native DateSub against SQL");
        check(add->clone()->fast_equals(*add) && add->pretty_name() == "date_add" && sub->pretty_name() == "date_sub", "copy and source names");
    }
    for (int mask = 1; mask < 4; ++mask) {
        auto start = mask & 1 ? lit(d::Value(d::LogicalType::DATE)) : date("2016-02-28");
        auto days = mask & 2 ? lit(d::Value(d::LogicalType::INTEGER)) : number(1);
        check(compiler.evaluate_constant(std::make_shared<DateAdd>(start, days)).IsNull() &&
              compiler.evaluate_constant(std::make_shared<DateSub>(start, days)).IsNull(), "all typed NULL combinations");
    }
    auto invalid = std::make_shared<DateAdd>(date("2016-02-28"), lit(d::Value::BIGINT(1)));
    check(!invalid->resolved(), "BIGINT is not silently truncated to source integer day count");
    rejects([&] { compiler.compile(invalid); });
    rejects([&] { compiler.compile(std::make_shared<DateSub>(date("2016-02-28"), lit(d::Value("1")))); });
    auto bad = compiler.bind_cast(std::make_shared<Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER));
    auto fallible = std::make_shared<DateAdd>(date("2016-02-28"), bad);
    check(fallible->throwable(), "native child error is retained");
    rejects([&] { compiler.evaluate_constant(fallible); });
    auto overflow = std::make_shared<DateAdd>(date("2016-02-28"), number(INT32_MAX));
    rejects([&] { compiler.evaluate_constant(overflow); });
}
void new_instance_rows() {
    E description;
    {
        d::DuckDB old_database(nullptr);
        d::Connection old_connection(old_database);
        description = value(ResolveBinaryArithmetic().apply(project(std::make_shared<Add>(date("2016-02-28"), number(1)))));
        cspark::CatalystExpressionCompiler(old_connection, AttributeSeq({})).compile(description);
    }
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    check(same(cspark::CatalystExpressionCompiler(connection, AttributeSeq({})).evaluate_constant(description), oracle(connection, "SELECT DATE '2016-02-29'")), "permanent date description binds in a new native instance");
    auto a = std::make_shared<AttributeReference>("d", d::LogicalType::DATE);
    auto b = std::make_shared<AttributeReference>("n", d::LogicalType::INTEGER);
    auto result = value(ResolveBinaryArithmetic().apply(project(std::make_shared<Add>(a, b))));
    auto native = cspark::CatalystExpressionCompiler(connection, AttributeSeq({a, b})).compile(result);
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
int main() {
    try {
        descriptions_and_resolution(); native_values(); new_instance_rows();
        std::cout << "date day resolution and native execution contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
