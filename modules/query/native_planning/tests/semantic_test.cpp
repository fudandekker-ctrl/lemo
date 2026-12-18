#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <functional>
#include <atomic>
#include <future>
#include <thread>
#include <iostream>
#include <stdexcept>

namespace {
namespace d = duckdb;
using namespace lemo;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("missing expected rejection: " + message);
}
d::unique_ptr<d::Expression> constant(d::Value value) {
    return d::make_uniq<d::BoundConstantExpression>(std::move(value));
}
NativeExpressionSnapshot make_projection() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::INTEGER, 0));
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BIGINT, 1));
    auto expression = bind_native_scalar(connection, "main", "+", std::move(arguments), true);
    check(expression->GetReturnType() == d::LogicalType::BIGINT, "native overload promotion changed");
    check(!expression->IsFoldable(), "input-dependent expression became a constant");
    return snapshot_native_expression(connection, *expression);
}
NativeExpressionSnapshot make_aggregate_state() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DECIMAL(12, 2), 0));
    auto aggregate = bind_native_aggregate(connection, "main", "sum", std::move(arguments));
    check(aggregate->GetReturnType() == d::LogicalType::DECIMAL(38, 2), "native decimal SUM type changed");
    auto state = export_native_aggregate_state(connection, std::move(aggregate));
    check(state->GetReturnType().IsAggregateState(), "native aggregate state lost its identity");
    return snapshot_native_expression(connection, *state);
}
NativeExpressionSnapshot make_regex() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR, 0));
    arguments.push_back(constant(d::Value("[a-z]+")));
    auto expression = bind_native_scalar(connection, "main", "regexp_matches", std::move(arguments));
    return snapshot_native_expression(connection, *expression);
}
// Fixed DuckDB 2.0.0 MAP is an ordered list of key/value structs. Spark's
// InsertMapSort rules normalize a different (order-insensitive) MAP equality
// contract; type support alone is not authorization to import that semantics.
void map_key_semantics() {
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto values = connection.Query("SELECT map([1,2],[10,20]), map([2,1],[20,10])");
    if (values->HasError()) throw std::runtime_error(values->GetError());
    auto value_chunk = values->Fetch();
    check(value_chunk && value_chunk->size() == 1,"native MAP query produced one row");
    const auto first = value_chunk->GetValue(0,0), reordered = value_chunk->GetValue(1,0);
    check(first.type().id() == d::LogicalTypeId::MAP && native_grouping_type_supported(connection,first.type()),
        "native MAP comparison/hash type is supported");
    auto equality = bind_native_comparison(connection,constant(first),constant(reordered),d::ExpressionType::COMPARE_EQUAL);
    auto same = bind_native_comparison(connection,constant(first),constant(first),d::ExpressionType::COMPARE_EQUAL);
    check(!evaluate_native_constant(connection,*equality).GetValue<bool>() && evaluate_native_constant(connection,*same).GetValue<bool>(),
        "native bridge preserves ordered MAP equality instead of silently sorting keys");
    auto sql = connection.Query("SELECT map([1,2],[10,20]) = map([2,1],[20,10]), "
        "map([1,2],[NULL::INTEGER,20]) = map([1,2],[NULL::INTEGER,20])");
    if (sql->HasError()) throw std::runtime_error(sql->GetError());
    auto sql_chunk = sql->Fetch();
    check(sql_chunk && sql_chunk->size() == 1,"native comparison query produced one row");
    check(!sql_chunk->GetValue(0,0).GetValue<bool>() && sql_chunk->GetValue(1,0).GetValue<bool>(),
        "native SQL agrees with bridge MAP equality and nested NULL comparison");
    auto groups = connection.Query("SELECT count(*),sum(n) FROM (SELECT m,count(*) n FROM "
        "(VALUES (map([1,2],[10,20])),(map([2,1],[20,10])),(map([1,2],[10,20]))) v(m) GROUP BY m) g");
    if (groups->HasError()) throw std::runtime_error(groups->GetError());
    auto group_chunk = groups->Fetch();
    check(group_chunk && group_chunk->size() == 1,"native grouped MAP query produced one row");
    check(group_chunk->GetValue(0,0).GetValue<int64_t>() == 2 && group_chunk->GetValue(1,0).GetValue<int64_t>() == 3,
        "native MAP grouping retains two ordered equality classes and duplicate multiplicity");
    auto prepared = prepare_native_grouping_key(connection,constant(first));
    check(!prepared.requires_representative && evaluate_native_constant(connection,*prepared.key) == first,
        "native group preparation does not reorder an ordinary MAP key");
}
void binding_environment() {
    d::DuckDB database(nullptr);
    d::Connection producer(database), consumer(database), sibling(database);
    const auto query = [](d::Connection &connection, const std::string &sql) {
        auto result = connection.Query(sql);
        check(result && !result->HasError(), "environment fixture SET failed");
    };
    const auto baseline = capture_native_binding_environment(sibling);
    query(producer, "SET SESSION dialect_compatibility_mode='SPARK'");
    query(producer, "SET SESSION default_collation='nocase'");
    query(producer, "SET SESSION integer_division=true");
    const auto environment = capture_native_binding_environment(producer);
    check(environment != baseline, "distinct semantic sessions lost their identities");
    auto expression = bind_native_scalar(producer, "main", "+", [&] {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(constant(d::Value::INTEGER(1)));
        arguments.push_back(constant(d::Value::INTEGER(2)));
        return arguments;
    }());
    const auto snapshot = snapshot_native_expression(producer, *expression);
    rejects([&] { (void)restore_native_expression(consumer, snapshot); }, "dialect mismatch");
    adopt_native_binding_environment(consumer, environment);
    const auto restored = restore_native_expression(consumer, snapshot);
    check(evaluate_native_constant(consumer, *restored).GetValue<int32_t>() == 3,
        "environment-preserving expression restore changed values");
    check(capture_native_binding_environment(sibling) == baseline &&
        capture_native_binding_environment(producer) == environment,
        "execution adoption changed sibling or producer settings");
    // Same environment is replayable; a second task/environment is not allowed
    // to overwrite an execution connection already carrying native bind data.
    adopt_native_binding_environment(consumer, environment);
    rejects([&] { adopt_native_binding_environment(consumer, baseline); }, "mixed execution environments");
    d::Connection pinned_default(database);
    adopt_native_binding_environment(pinned_default,baseline);
    query(sibling,"SET GLOBAL integer_division=true");
    check(capture_native_binding_environment(pinned_default)==baseline &&
        capture_native_binding_environment(consumer)==environment,
        "global defaults changed an already pinned execution environment");
    query(sibling,"SET GLOBAL integer_division=false");
    std::atomic<unsigned> ready{0};
    const auto concurrent=[&](const std::string &fixed,int64_t expected) {
        return std::async(std::launch::async,[&,fixed,expected] {
            d::Connection connection(database);
            ++ready;
            while(ready.load()!=2)std::this_thread::yield();
            adopt_native_binding_environment(connection,fixed);
            for(unsigned i=0;i<32;++i) {
                auto result=connection.Query("SELECT list_transform([10],lambda x,i:x+i)[1]");
                check(result && !result->HasError(),"concurrent environment query failed");
                auto chunk=result->Fetch();
                check(chunk && chunk->GetValue(0,0).GetValue<int64_t>()==expected,
                    "concurrent sessions changed lambda index semantics");
            }
        });
    };
    auto spark=concurrent(environment,10), ordinary=concurrent(baseline,11);
    spark.get();ordinary.get();
    query(producer, "SET SESSION default_collation=''");
    rejects([&] { (void)restore_native_expression(producer, snapshot); }, "connection settings mismatch");
    query(consumer, "SET SESSION integer_division=false");
    rejects([&] { adopt_native_binding_environment(consumer, environment); }, "frozen connection changed");
    rejects([&] { (void)restore_native_expression(consumer, snapshot); }, "frozen connection changed");
    auto connection = std::make_unique<d::Connection>(database);
    auto *alias = connection.get();
    const auto lease = NativePlanningConnection::create(std::move(connection));
    query(*alias, "SET SESSION integer_division=true");
    rejects([&] { (void)lease.get(); }, "frozen connection changed");
    d::Connection invalid(database);
    auto wrong = environment;
    const auto collation = wrong.find("\"nocase\"");
    check(collation != std::string::npos, "fixture collation absent");
    wrong.replace(collation, 8, "\"lemo_missing_collation\"");
    try { adopt_native_binding_environment(invalid, wrong); }
    catch (const std::exception &) {
        rejects([&] { check_native_binding_environment(invalid); }, "frozen connection changed or installation failed");
        rejects([&] { validate_native_binding_environment(invalid, wrong); }, "frozen connection changed or installation failed");
        rejects([&] { (void)capture_native_binding_environment(invalid); }, "frozen connection changed or installation failed");
        rejects([&] { adopt_native_binding_environment(invalid, baseline); }, "mixed execution environments");
        return;
    }
    throw std::runtime_error("invalid collation installation succeeded");
}
void planning_connection_cancellation() {
    d::DuckDB database(nullptr);
    CancellationSource stop;
    NativePlanningConnection escaped;
    std::weak_ptr<d::Connection> owner;
    std::shared_ptr<d::Connection> raw;
    {
        NativePlanningCancellationScope scope(CancellationContext{}.with(stop.token()));
        escaped=scope.create_connection(std::make_unique<d::Connection>(database));
        raw=escaped.get();owner=raw;
        check(!raw->context->IsInterrupted(),"normal planning connection was interrupted");
        auto projection=bind_native_cast(*escaped.get(),constant(d::Value(int64_t(42))),d::LogicalType::BIGINT);
        check(evaluate_native_constant(*escaped.get(),*projection).GetValue<int64_t>()==42,
            "normal scoped native binding changed");
        auto sibling=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        // Exercise the engine's checkpoint on an already obtained connection,
        // not just the attachment's outer cancellation check.
        std::promise<void> entered;auto ready=entered.get_future();
        auto running=std::async(std::launch::async,[raw,&entered] {
            bool interrupted=false;
            raw->context->RunFunctionInTransaction([&] {
                entered.set_value();
                const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
                while(std::chrono::steady_clock::now()<until) {
                    try {raw->context->InterruptCheck();}
                    catch(const std::exception &) {interrupted=raw->context->IsInterrupted();break;}
                    std::this_thread::yield();
                }
            });
            return interrupted;
        });
        check(ready.wait_for(std::chrono::seconds(3))==std::future_status::ready,"native checkpoint did not start");
        stop.cancel();
        check(running.get(),"planning cancellation did not reach the in-flight native checkpoint");
        rejects([&]{(void)escaped.get();},"query cancelled");
        // DuckDB query/transaction entry can clear its interrupt state. The
        // original query token must still reject a subsequent binding entry.
        raw->context->ClearInterrupt();
        rejects([&]{(void)escaped.get();},"query cancelled");
        auto valid=bind_native_cast(*sibling.get(),constant(d::Value(int64_t(7))),d::LogicalType::BIGINT);
        check(!sibling.get()->context->IsInterrupted() &&
            evaluate_native_constant(*sibling.get(),*valid).GetValue<int64_t>()==7,
            "cancelled planning connection contaminated an independent binding");
    }
    check(escaped.get()==raw,"expired compilation check poisoned an escaped attachment");
    escaped={};raw.reset();check(owner.expired(),"cancel subscription retained an exited connection");
    CancellationSource late;
    NativePlanningConnection retained;
    auto request_owner=std::make_shared<int>(1);std::weak_ptr<int> request_lifetime=request_owner;
    {
        NativePlanningCancellationScope scope(CancellationContext([request_owner]{}).with(late.token()));
        request_owner.reset();
        retained=scope.create_connection(std::make_unique<d::Connection>(database));
    }
    check(request_lifetime.expired(),"escaped attachment retained the compilation request");
    late.cancel();
    check(!retained.get()->context->IsInterrupted(),"late cancellation reached an exited compilation");
    CancellationSource early;early.cancel();
    rejects([&]{NativePlanningCancellationScope scope(CancellationContext{}.with(early.token()));},"query cancelled");
    bool cancelled=false;
    NativePlanningCancellationScope checked(CancellationContext([&]{if(cancelled)throw Cancelled();}));
    auto check_only=checked.create_connection(std::make_unique<d::Connection>(database));cancelled=true;
    rejects([&]{(void)check_only.get();},"query cancelled");
}
void run() {
    planning_connection_cancellation();
    binding_environment();
    map_key_semantics();
    // The producer database, connection, expression and bind data are destroyed
    // before the consumer is constructed. No SQL parser or global Planner is used.
    const auto snapshot = make_projection();
    const auto state_snapshot = make_aggregate_state();
    const auto regex_snapshot = make_regex();
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto expression = restore_native_expression(connection, snapshot);
    auto aggregate_state = restore_native_expression(connection, state_snapshot);
    check(aggregate_state->GetReturnType().IsAggregateState(), "restored state became a scalar result");
    auto regex = restore_native_expression(connection, regex_snapshot);
    d::DataChunk strings;
    strings.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR});
    strings.SetChildCardinality(3);
    strings.data[0].SetValue(0, d::Value("abc"));
    strings.data[0].SetValue(1, d::Value("123"));
    strings.data[0].SetValue(2, d::Value(d::LogicalType::VARCHAR));
    d::Vector matches(d::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *regex);
        executor.ExecuteExpression(strings, matches);
    });
    check(matches.GetValue(0).GetValue<bool>() && !matches.GetValue(1).GetValue<bool>() &&
        matches.GetValue(2).IsNull(), "restored regular-expression bind data changed results");
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::BIGINT});
    input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(5));
    input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER));
    input.data[0].SetValue(2, d::Value::INTEGER(-8));
    for (d::idx_t row = 0; row < 3; ++row) input.data[1].SetValue(row, d::Value::BIGINT(7));
    d::Vector output(d::LogicalType::BIGINT);
    connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *expression);
        executor.ExecuteExpression(input, output);
    });
    check(output.GetValue(0).GetValue<int64_t>() == 12 && output.GetValue(1).IsNull() &&
        output.GetValue(2).GetValue<int64_t>() == -1, "restored vector execution changed values or NULL");
    rejects([&] { (void)evaluate_native_constant(connection, *expression); }, "deterministic constant");
    auto wrong = snapshot;
    wrong.build += "-other";
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "build mismatch");
    wrong = snapshot; wrong.version = 1;
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "version mismatch");
    wrong = snapshot; wrong.version = 2;
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "version mismatch");
    wrong = snapshot; wrong.properties.type = d::LogicalType::INTEGER;
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "properties mismatch");
    wrong = snapshot; wrong.properties.can_throw = !wrong.properties.can_throw;
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "properties mismatch");
    wrong = snapshot; wrong.payload.push_back('x');
    rejects([&] { (void)restore_native_expression(connection, wrong); }, "trailing");

    auto cast = bind_native_cast(connection, constant(d::Value("12.34")), d::LogicalType::DECIMAL(9, 2));
    const auto cast_snapshot = snapshot_native_expression(connection, *cast);
    auto restored_cast = restore_native_expression(connection, cast_snapshot);
    check(evaluate_native_constant(connection, *restored_cast).ToString() == "12.34", "DECIMAL cast changed scale");
    auto failed_cast = bind_native_cast(connection, constant(d::Value("bad")), d::LogicalType::INTEGER);
    rejects([&] { (void)evaluate_native_constant(connection, *failed_cast); }, "Could not convert");
    auto try_cast = bind_native_cast(connection, constant(d::Value("bad")), d::LogicalType::INTEGER, true);
    check(evaluate_native_constant(connection, *try_cast).IsNull(), "TRY_CAST lost NULL behavior");
    auto random = bind_native_scalar(connection, "main", "random", {});
    check(native_expression_properties(*random).volatile_expression, "volatile function lost native metadata");
    rejects([&] { (void)evaluate_native_constant(connection, *random); }, "deterministic constant");
    rejects([&] { (void)bind_native_scalar(connection, "main", "__missing_semantic_function", {}); }, "does not exist");
}
} // namespace
int main() {
    try { run(); std::cout << "native semantic binding passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
