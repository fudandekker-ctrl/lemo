#include "cspark/catalyst/analysis/string_literal_type_coercion.hpp"
#include "cspark/catalyst/analysis/datetime_operations.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error("expected rejection: " + text);
}
E literal(d::Value value) { return std::make_shared<Literal>(std::move(value)); }
E text(const char *value) { return literal(d::Value(value)); }
P project(E value) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(value, "answer")}, std::make_shared<OneRowRelation>()); }
E value(P plan) { return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(plan)->project_list()[0])->child(); }
d::Value sql(d::Connection &connection, const std::string &query) {
    auto result = connection.Query(query); result->Complete(); if (result->HasError()) result->ThrowError();
    auto chunk = result->Fetch(); check(chunk && chunk->size() == 1, "independent SQL oracle cardinality"); return chunk->GetValue(0, 0);
}
class Batch final : public RuleExecutor<LogicalPlan> {
public:
    explicit Batch(std::shared_ptr<const TypeCoercionRule> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "StringLiteralCoercionBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {
        return {{"Resolution", fixed_point(3, true, "stringLiteralTestIterations"), {rule_}}};
    }
private:
    std::shared_ptr<const TypeCoercionRule> rule_;
};
void mechanisms() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_string_literal_type_coercion_bindings(connection);
    std::vector<std::string> events;
    auto traced = bindings;
    traced.cast = [&](E child, d::LogicalType type) { events.push_back("cast"); return bindings.cast(child, type); };
    traced.evaluate = [&](E child, const std::string &function) { events.push_back(function); return bindings.evaluate(child, function); };
    auto helper = std::make_shared<StringLiteralTypeCoercion>(traced);
    auto rule = std::make_shared<StringLiteralCoercion>(helper);
    auto combined = std::make_shared<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});
    Batch batch(combined);
    auto start = literal(sql(connection, "SELECT DATE '2024-02-28'"));
    for (bool subtract : {false, true}) {
        for (const char *days : {"2", "-1", "0"}) {
            E raw = subtract ? E(std::make_shared<DateSub>(start, text(days))) : E(std::make_shared<DateAdd>(start, text(days)));
            raw->set_tag_value(TreeNodeTag<std::string>{"string-day"}, std::string("kept"));
            auto original = project(raw); const auto id = std::dynamic_pointer_cast<const Project>(original)->project_list()[0]->expr_id(); events.clear();
            auto result = batch.execute(original); auto coerced = value(result);
            check(events == std::vector<std::string>{"cast", subtract ? "date_sub" : "date_add"}, "foldable day evaluated exactly once during analysis");
            const auto *day = dynamic_cast<const Literal *>(coerced->children()[1].get());
            check(day && day->data_type() == d::LogicalType::INTEGER && coerced->children()[0] == start, "source replacement has INTEGER literal and original date child");
            check(coerced->get_tag_value(TreeNodeTag<std::string>{"string-day"}) == std::optional<std::string>("kept") && result->output()[0]->expr_id() == id && value(original) == raw, "tags and alias identity preserved without mutating original");
            check(compiler.evaluate_constant(coerced) == sql(connection, std::string("SELECT DATE '2024-02-28'") + (subtract ? "-" : "+") + "CAST('" + days + "' AS INTEGER)"), "native date result matches independent SQL");
            check(helper->apply(coerced) == coerced, "typed day no-op after eager replacement");
        }
    }
    auto folded = compiler.bind_cast(std::make_shared<Cast>(literal(d::Value::INTEGER(3)), d::LogicalType::VARCHAR));
    auto folded_out = helper->apply(std::make_shared<DateAdd>(start, folded));
    check(dynamic_cast<const Literal *>(folded_out->children()[1].get()), "all foldable strings qualify, not only Literal nodes");
    auto column = std::make_shared<AttributeReference>("days", d::LogicalType::VARCHAR);
    E nonfoldable = std::make_shared<DateAdd>(start, column); events.clear();
    check(helper->apply(nonfoldable) == nonfoldable && events.empty(), "nonfoldable string does not bind or evaluate");
    E numeric = std::make_shared<DateAdd>(start, literal(d::Value::BIGINT(2)));
    check(helper->apply(numeric) == numeric, "numeric unsupported days not silently narrowed");
    auto unresolved = project(std::make_shared<DateAdd>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"date"}), text("2")));
    check(combined->apply(unresolved) == unresolved, "wrapper waits for all children");
    auto analyzed = project(std::make_shared<DateAdd>(start, text("2"))); analyzed->set_analyzed();
    check(combined->apply(analyzed) == analyzed, "analyzed subtree skipped");
    rejects([&] { rule->apply(unresolved); }, "RuleId not registered");
    StringLiteralTypeCoercion missing;
    check(missing.apply(nonfoldable) == nonfoldable, "missing services unused for no match");
    rejects([&] { missing.apply(std::make_shared<DateAdd>(start, text("2"))); }, "eager evaluator unavailable");
    auto bad = bindings; bad.evaluate = [](E, const std::string &) { return d::Value::BIGINT(2); };
    rejects([&] { StringLiteralTypeCoercion(bad).apply(std::make_shared<DateAdd>(start, text("2"))); }, "non-INTEGER");
    bad = bindings; bad.cast = [](E child, d::LogicalType type) { return std::make_shared<Cast>(child, type); };
    rejects([&] { StringLiteralTypeCoercion(bad).apply(std::make_shared<DateAdd>(start, text("2"))); }, "incompatible descriptor");
    bad = bindings; bad.evaluate = [](E, const std::string &) -> d::Value { throw std::logic_error("provider failure"); };
    rejects([&] { StringLiteralTypeCoercion(bad).apply(std::make_shared<DateAdd>(start, text("2"))); }, "provider failure");
    rejects([&] { helper->apply(std::make_shared<DateAdd>(start, literal(d::Value(d::LogicalType::VARCHAR)))); }, "NULL unboxing");
}
void native_errors_and_composition() {
    d::DuckDB db(nullptr); d::Connection connection(db);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto bindings = cspark::native_string_literal_type_coercion_bindings(connection);
    auto helper = std::make_shared<StringLiteralTypeCoercion>(bindings);
    for (bool subtract : {false, true}) {
        E raw = subtract ? E(std::make_shared<DateSub>(text("bad date"), text("bad days"))) : E(std::make_shared<DateAdd>(text("bad date"), text("bad days")));
        try { helper->apply(raw); throw std::logic_error("expected analysis conversion error"); }
        catch (const AnalysisException &error) {
            check(error.condition == "SECOND_FUNCTION_ARGUMENT_NOT_INTEGER" && error.sql_state == "22023" && error.parameters.at("functionName") == (subtract ? "date_sub" : "date_add") && error.cause, "source structured diagnostic and native cause");
        }
    }
    rejects([&] { helper->apply(std::make_shared<DateAdd>(text("2024-01-01"), text("2147483648"))); }, "needs to be an integer");
    auto native_fraction = helper->apply(std::make_shared<DateAdd>(text("2024-01-01"), text("1.2")));
    check(std::dynamic_pointer_cast<const Literal>(native_fraction->children()[1])->value() == sql(connection, "SELECT CAST('1.2' AS INTEGER)"), "conversion policy comes from DuckDB, not Spark string parser");
    auto source = project(std::make_shared<DateAdd>(text("2024-02-28"), text("2")));
    auto combined = std::make_shared<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{std::make_shared<DateTimeOperations>(bindings.cast), std::make_shared<StringLiteralCoercion>(helper)});
    auto result = Batch(combined).execute(source);
    check(value(result)->resolved() && dynamic_cast<const Literal *>(value(result)->children()[1].get()), "real date-start and eager-day rules compose in source order");
    check(compiler.evaluate_constant(value(result)) == sql(connection, "SELECT DATE '2024-02-28'+2::INTEGER"), "composition uses actual native complete expression");
    auto invalid_start = helper->apply(std::make_shared<DateAdd>(text("bad date"), text("2")));
    check(invalid_start->children()[0]->fast_equals(*text("bad date")), "eager day coercion never evaluates date child");
    E retained;
    { d::DuckDB producer_db(nullptr); d::Connection producer(producer_db);
      StringLiteralTypeCoercion local(cspark::native_string_literal_type_coercion_bindings(producer));
      auto start = literal(sql(producer, "SELECT DATE '2024-02-28'"));
      retained = local.apply(std::make_shared<DateAdd>(start, text("2"))); }
    check(compiler.evaluate_constant(retained) == sql(connection, "SELECT DATE '2024-03-01'"), "eager Literal plan retains no producer service or connection");
}
} // namespace
int main() { try { mechanisms(); native_errors_and_composition(); std::cout << "StringLiteralCoercion source/native contracts passed\n"; } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
