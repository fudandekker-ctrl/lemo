#include "cspark/catalyst/analysis/datetime_operations.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using E = Expression::Ptr;
using P = LogicalPlan::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected explicit rejection");
}
E literal(d::Value v) { return std::make_shared<Literal>(std::move(v)); }
E days() { return literal(d::Value::INTEGER(3)); }
P project(E e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e), "v")}, std::make_shared<OneRowRelation>()); }
E value(const P &p) { return std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(p)->project_list()[0])->child(); }
d::Value query_value(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    check(!result->HasError(), "independent native SQL failed");
    auto chunk = result->Fetch();
    check(chunk && chunk->size() == 1, "oracle row count");
    return chunk->GetValue(0, 0);
}
bool same(const d::Value &a, const d::Value &b) {
    return a.type() == b.type() && a.IsNull() == b.IsNull() && (a.IsNull() || a == b);
}
CastSupport::CastFactory native_factory(cspark::CatalystExpressionCompiler &compiler) {
    return [&compiler](E e, d::LogicalType type) { return compiler.bind_cast(std::make_shared<Cast>(std::move(e), std::move(type))); };
}
class SourceCoercionBatch final : public RuleExecutor<LogicalPlan> {
public:
    explicit SourceCoercionBatch(std::shared_ptr<const TypeCoercionRule> rule) : rule_(std::move(rule)) {}
protected:
    std::string name() const override { return "SourceDatetimeCoercionBatch"; }
    std::vector<Batch> batches() const override { return {{"Resolution", fixed_point(3), {rule_}}}; }
private:
    std::shared_ptr<const TypeCoercionRule> rule_;
};
void native_types_and_source_rules() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    const auto factory = native_factory(compiler);
    for (bool ansi : {false, true}) {
        std::shared_ptr<const TypeCoercionRule> rule;
        if (ansi) rule = std::make_shared<AnsiDateTimeOperations>(factory, true);
        else rule = std::make_shared<DateTimeOperations>(factory, true);
        SourceCoercionBatch batch(rule);
        for (const auto &sql_type : {"TIMESTAMP", "TIMESTAMPTZ", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}) {
            auto start = literal(query_value(connection, std::string("SELECT '2021-01-01 16:37:22'::") + sql_type));
            for (bool subtract : {false, true}) {
                E node = subtract ? E(std::make_shared<DateSub>(start, days())) : E(std::make_shared<DateAdd>(start, days()));
                auto original = project(node);
                auto alias = std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(original)->project_list()[0]);
                const TreeNodeTag<int> tag{"datetime_cast"}; original->set_tag_value(tag, 7);
                auto result = batch.execute(original);
                auto cast = std::dynamic_pointer_cast<const Cast>(value(result)->children()[0]);
                check(cast && cast->child() == start && cast->resolved() && cast->data_type() == d::LogicalType::DATE && cast->mode() == CastMode::Native,
                      "source timestamp start cast with real native binding");
                check(value(result)->resolved() && value(result)->children()[1] == node->children()[1], "only startDate changes");
                check(result->output()[0]->expr_id() == alias->expr_id() && result->get_tag_value(tag) == 7 && value(original) == node,
                      "output identity, tags and original tree retained");
                auto sql = std::string("SELECT CAST('2021-01-01 16:37:22'::") + sql_type + " AS DATE) " + (subtract ? "-" : "+") + " 3";
                check(same(compiler.evaluate_constant(value(result)), query_value(connection, sql)), "native result matches independent SQL");
                check(batch.execute(result)->fast_equals(*result), "source fixed-point is idempotent");
            }
        }
        auto pending = project(std::make_shared<DateAdd>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"start"}), days()));
        check(rule->apply(pending)->fast_equals(*pending), "child readiness guard before helper type read");
        auto analyzed = project(std::make_shared<DateAdd>(literal(d::Value("2021-01-01")), days())); analyzed->set_analyzed();
        check(rule->apply(analyzed) == analyzed, "analyzed subtrees stay skipped");
    }
    auto start = literal(d::Value("2021-01-01"));
    for (bool subtract : {false, true}) {
        E node = subtract ? E(std::make_shared<DateSub>(start, days())) : E(std::make_shared<DateAdd>(start, days()));
        auto ordinary = DateTimeOperations(factory, true).apply(project(node));
        check(value(ordinary)->resolved() && dynamic_cast<const Cast *>(value(ordinary)->children()[0].get()), "ordinary source string start branch");
        auto ansi = AnsiDateTimeOperations(factory, true).apply(project(node));
        check(value(ansi) == node && !value(ansi)->resolved(), "ANSI helper has no direct String-start branch");
    }
    auto null_start = literal(d::Value(d::LogicalType::VARCHAR));
    auto null_result = DateTimeOperations(factory, true).apply(project(std::make_shared<DateAdd>(null_start, days())));
    check(compiler.evaluate_constant(value(null_result)).IsNull(), "typed native string NULL cast propagation");
    auto bad = DateTimeOperations(factory, true).apply(project(std::make_shared<DateAdd>(literal(d::Value("bad")), days())));
    check(value(bad)->resolved() && value(bad)->throwable(), "type-only binding does not evaluate invalid date text");
    rejects([&] { compiler.evaluate_constant(value(bad)); }, "bad");
    auto wrong_days = DateTimeOperations(factory, true).apply(project(std::make_shared<DateAdd>(start, literal(d::Value::BIGINT(3)))));
    check(!value(wrong_days)->resolved(), "start-date coercion does not widen unsupported day count");
}
void provider_contract_and_composition() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({}));
    auto factory = native_factory(compiler);
    auto node = std::make_shared<DateAdd>(literal(d::Value("2021-01-01")), days());
    rejects([&] { DateTimeOperations({}, true).apply(project(node)); }, "not configured");
    auto untouched = literal(d::Value::INTEGER(1));
    auto untouched_plan = project(untouched);
    check(DateTimeOperations({}, true).apply(untouched_plan) == untouched_plan, "provider unnecessary outside matching source domain");
    rejects([&] { DateTimeOperations([](E e, d::LogicalType t) { return std::make_shared<Cast>(std::move(e), std::move(t)); }, true).apply(project(node)); }, "incompatible");
    rejects([&] { DateTimeOperations([&](E e, d::LogicalType t) { return compiler.bind_cast(std::make_shared<Cast>(std::move(e), std::move(t), CastMode::Try)); }, true).apply(project(node)); }, "incompatible");
    rejects([&] { DateTimeOperations([](E, d::LogicalType) -> std::shared_ptr<const Cast> { throw std::runtime_error("provider failure"); }, true).apply(project(node)); }, "provider failure");
    rejects([&] { (void)RuleIdCollection().get_rule_id(DateTimeOperations().rule_name()); }, "not registered");
    rejects([&] { (void)RuleIdCollection().get_rule_id(AnsiDateTimeOperations().rule_name()); }, "not registered");
    auto transform = DateTimeOperations(factory).transform();
    check((*transform(node))->resolved(), "captured helper survives temporary Rule owner");
    size_t casts = 0;
    auto counted = [&](E e, d::LogicalType t) { ++casts; return factory(std::move(e), std::move(t)); };
    auto combined = std::make_shared<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{
        std::make_shared<DateTimeOperations>(counted), std::make_shared<AnsiDateTimeOperations>(counted)});
    auto result = SourceCoercionBatch(combined).execute(project(node));
    check(value(result)->resolved() && casts == 1, "real combined transforms consume previous result in one traversal");
    check(RuleIdCollection(true).get_rule_id(DateTimeOperations().rule_name()).value() !=
          RuleIdCollection(true).get_rule_id(AnsiDateTimeOperations().rule_name()).value(), "source distinct rule identities");
}
void column_rows_and_new_binding() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto start = std::make_shared<AttributeReference>("start", d::LogicalType::VARCHAR);
    auto count = std::make_shared<AttributeReference>("days", d::LogicalType::INTEGER);
    cspark::CatalystExpressionCompiler compiler(connection, AttributeSeq({start, count}));
    auto result = DateTimeOperations(native_factory(compiler), true).apply(project(std::make_shared<DateSub>(start, count)));
    auto native = compiler.compile(value(result));
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR, d::LogicalType::INTEGER}); input.SetChildCardinality(4);
    for (size_t i = 0; i < 4; ++i) {
        input.data[0].SetValue(i, i == 1 ? d::Value(d::LogicalType::VARCHAR) : d::Value("2021-01-01"));
        input.data[1].SetValue(i, i == 2 ? d::Value(d::LogicalType::INTEGER) : d::Value::INTEGER(3));
    }
    d::Vector output(d::LogicalType::DATE);
    connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output); });
    auto expected = query_value(connection, "SELECT DATE '2020-12-29'");
    check(same(output.GetValue(0), expected) && output.GetValue(1).IsNull() && output.GetValue(2).IsNull() && same(output.GetValue(3), expected), "real string column cast, date subtraction, NULL and duplicate rows");
    // A descriptor, not the query-owned Rule/factory, crosses the engine lifetime.
    E description;
    {
        d::DuckDB producer(nullptr); d::Connection producer_connection(producer);
        cspark::CatalystExpressionCompiler producer_compiler(producer_connection, AttributeSeq({}));
        description = value(DateTimeOperations(native_factory(producer_compiler), true).apply(project(std::make_shared<DateAdd>(literal(d::Value("2021-01-01")), days()))));
    }
    check(same(compiler.evaluate_constant(description), query_value(connection, "SELECT DATE '2021-01-04'")), "native cast/date descriptor restores after producer destruction");
}
}
int main() {
    try { native_types_and_source_rules(); provider_contract_and_composition(); column_rows_and_new_binding(); std::cout << "datetime coercion source contracts passed\n"; return 0; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
