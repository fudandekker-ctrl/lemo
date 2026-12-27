#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "state_codec_contracts.hpp"
#include "fragment_port_contracts.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/rank.hpp"
#include <duckdb.hpp>
#include <cstdlib>
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/multi_file/multi_file_states.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <duckdb/main/appender.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/window_range_info.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_explain.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <filesystem>
#include <optional>
#include <unistd.h>
#include <algorithm>
#include <functional>
#include <set>
#include <cmath>
#include <limits>
#include <iostream>
#include <stdexcept>

namespace {
namespace d = duckdb;
using lemo::NativeFragment;
using lemo::NativeFragmentInput;
using lemo::NativeFragmentSource;
using Rows = std::vector<std::vector<std::string>>;
// Use bound scan identities, not EXPLAIN text or assumed physical operator names.
using JoinPair = std::pair<d::idx_t, d::idx_t>;
std::vector<JoinPair> leaf_join_pairs(d::LogicalOperator &root) {
    std::vector<JoinPair> pairs;
    const auto visit = [&](const auto &self, d::LogicalOperator &op) -> std::optional<d::idx_t> {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET)
            return op.Cast<d::LogicalGet>().table_index.index;
        if (op.children.size() == 1) return self(self, *op.children[0]);
        if (op.type == d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
            const auto left = self(self, *op.children[0]);
            const auto right = self(self, *op.children[1]);
            if (left && right) pairs.emplace_back(*left, *right);
        }
        return {};
    };
    visit(visit, root);
    return pairs;
}
struct ScanFilterObservation : d::ClientContextState {
    bool dynamic_scan = false;
    bool pruned_scan = false;
    std::vector<JoinPair> pairs;
};
void observe_scan_filters(d::OptimizerExtensionInput &input, d::unique_ptr<d::LogicalOperator> &root) {
    auto state = input.context.registered_state->GetOrCreate<ScanFilterObservation>("lemo_filter_test");
    state->pairs = leaf_join_pairs(*root);
    const auto visit = [&](const auto &self, d::LogicalOperator &op) -> void {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
            auto &get = op.Cast<d::LogicalGet>();
            if (get.dynamic_filters) {
                state->dynamic_scan = true;
                state->pruned_scan |= get.GetColumnIds().size() < get.returned_types.size();
            }
        }
        for (auto &child : op.children) self(self, *child);
    };
    visit(visit, *root);
}
void register_filter_observer(d::Connection &connection) {
    d::OptimizerExtension observer;
    observer.optimize_function = observe_scan_filters;
    d::ExtensionCallbackManager::Get(*connection.context).Register(std::move(observer));
}
std::string sql_string(const std::string &value) { return d::Value(value).ToSQLString(); }
void require(bool ok, const std::string &message) { if (!ok) throw std::runtime_error(message); }
void execute(d::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    require(!result->HasError(), result->HasError() ? result->GetError() : "query failed");
}
d::unique_ptr<d::SQLStatement> parse(d::Connection &connection, const std::string &sql) {
    d::Parser parser(*connection.context); parser.ParseQuery(sql);
    require(parser.statements.size() == 1, "fixture requires one statement");
    return std::move(parser.statements[0]);
}
d::unique_ptr<d::QueryNode> query(d::Connection &connection, const std::string &sql) {
    auto statement = parse(connection, sql);
    return std::move(statement->Cast<d::SelectStatement>().node);
}
Rows collect(d::QueryResult &result) {
    require(!result.HasError(), result.HasError() ? result.GetError() : "query failed");
    Rows rows;
    while (auto chunk = result.Fetch()) {
        if (!chunk->size()) break;
        for (d::idx_t row = 0; row < chunk->size(); ++row) {
            std::vector<std::string> values;
            for (d::idx_t column = 0; column < chunk->ColumnCount(); ++column) {
                auto value = chunk->GetValue(column, row);
                values.push_back(value.IsNull() ? "<NULL>" : value.ToString());
            }
            rows.push_back(std::move(values));
        }
    }
    require(!result.HasError(), result.HasError() ? result.GetError() : "fetch failed");
    return rows;
}
void fails(const std::function<void()> &action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        require(std::string(error.what()).find(message) != std::string::npos,
            "unexpected error (wanted " + message + "): " + error.what());
        return;
    }
    throw std::runtime_error("expected failure: " + message);
}
NativeFragmentSource source_a() {
    return {1, "orders@snapshot-11", {"k", "v", "unused"},
        {d::LogicalType::BIGINT, d::LogicalType::BIGINT, d::LogicalType::VARCHAR}};
}
NativeFragmentSource source_b() {
    return {2, "dimension@snapshot-7", {"k", "label"}, {d::LogicalType::BIGINT, d::LogicalType::VARCHAR}};
}
struct BindingCounter : d::LogicalOperatorVisitor {
    size_t columns = 0, positions = 0, scanned_columns = 0;
    void VisitOperator(d::LogicalOperator &op) override {
        if (op.type == d::LogicalOperatorType::LOGICAL_GET)
            scanned_columns += op.Cast<d::LogicalGet>().GetColumnIds().size();
        d::LogicalOperatorVisitor::VisitOperator(op);
    }
    d::unique_ptr<d::Expression> VisitReplace(d::BoundColumnRefExpression &,
        d::unique_ptr<d::Expression> *) override { ++columns; return nullptr; }
    d::unique_ptr<d::Expression> VisitReplace(d::BoundReferenceExpression &,
        d::unique_ptr<d::Expression> *) override { ++positions; return nullptr; }
};
struct TestIdentity {
    template <class INPUT, class RESULT>
    static RESULT Operation(INPUT value) { return value; }
};
void register_test_function(d::Connection &connection) {
    connection.context->RunFunctionInTransaction([&] {
        d::ScalarFunction function(d::Identifier("lemo_missing_on_receiver"), {d::LogicalType::BIGINT},
            d::LogicalType::BIGINT, d::ScalarFunction::UnaryFunction<int64_t, int64_t, TestIdentity>);
        d::CreateScalarFunctionInfo info(std::move(function));
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context, info);
    });
}
NativeFragment compile(const std::string &sql, bool optimize = true, bool custom_function = false,
    const NativeFragmentSource &source = source_a()) {
    // Every return destroys the planner, its connection and its entire database.
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::register_native_fragment_source(connection, source);
    lemo::register_native_fragment_source(connection, source_b());
    if (!optimize) execute(connection, "PRAGMA disable_optimizer");
    if (custom_function) register_test_function(connection);
    auto plan = lemo::test::bind_fragment(connection, parse(connection, sql));
    BindingCounter counter; counter.VisitOperator(*plan.root);
    require(counter.positions == 0, "planner returned position-bound expressions");
    if (sql.find("WHERE false") == std::string::npos) require(counter.columns > 0, "missing native column bindings");
    if (optimize && sql.find("upper(y.label)") != std::string::npos)
        require(counter.scanned_columns < 5, "native optimizer did not prune source columns");
    return lemo::serialize_native_fragment(connection, plan);
}
void setup(d::Connection &connection) {
    execute(connection, "CREATE TABLE a(k BIGINT, v BIGINT, unused VARCHAR)");
    execute(connection, "INSERT INTO a VALUES (1,10,'x'),(1,10,'x'),(2,NULL,'y'),(NULL,30,'z'),(3,40,'q')");
    execute(connection, "CREATE TABLE b(k BIGINT,label VARCHAR)");
    execute(connection, "INSERT INTO b VALUES (1,'one'),(1,'uno'),(2,'two'),(NULL,'nil'),(4,'four')");
}
std::vector<NativeFragmentInput> bind_inputs(d::Connection &connection, bool with_b = false,
    const std::string &a_query = "SELECT k,v,unused FROM a") {
    std::vector<NativeFragmentInput> inputs;
    inputs.push_back({source_a(), query(connection, a_query)});
    if (with_b) inputs.push_back({source_b(), query(connection, "SELECT k,label FROM b")});
    return inputs;
}
Rows run(d::Connection &connection, const NativeFragment &fragment,
    const std::vector<NativeFragmentInput> &inputs) {
    auto root = lemo::restore_native_fragment(connection, fragment, inputs);
    BindingCounter counter; counter.VisitOperator(*root);
    require(counter.positions == 0, "receiver bound positions before local execution");
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    return collect(*result);
}
void values_runtime_contracts() {
    d::DuckDB database(nullptr),other_database(nullptr);
    d::Connection owner(database),receiver(other_database);
    bool feature=false;
    for(const auto &sql:std::vector<std::string>{
        "SELECT * FROM (VALUES (1::BIGINT,1.500::DECIMAL(12,3)),(NULL,0.125),(1,1.500)) v(k,n)",
        "SELECT * FROM (VALUES (1::BIGINT),(NULL)) v(k) WHERE false",
        "WITH v AS (SELECT * FROM (VALUES (1::BIGINT),(2),(NULL)) q(k)) SELECT k FROM (SELECT k FROM v) nested"}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        const auto fragment=lemo::serialize_native_fragment(owner,plan);
        require(lemo::native_fragment_sources(*plan.root).empty(),"VALUES became a fixed source proxy");
        require(run(receiver,fragment,{})==collect(*owner.Query(sql)),"VALUES cross-instance bag or NULL/decimal mismatch");
        if(fragment.values) {
            feature=true;
            auto schema=lemo::native_intermediate_schema(plan.types);
            for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names.at(i);
            const auto task=lemo::native_task_fragment(fragment,{},schema);
            require(task.format_version==14 && lemo::native_task_validation_class(task)==21,"actual VALUES graph lost Task");
            const auto checked=lemo::finalize_native_task_fragment(fragment,{},schema);
            require(lemo::same_native_task_fragment(task,checked->fragment()) &&
                checked->encoded_fragment()==lemo::encode_native_task_fragment(task) &&
                checked->validation_class()==21,"leaf finalization changed VALUES plan or protocol");
            auto bad_engine=fragment;bad_engine.engine_version="unsupported";
            fails([&]{(void)lemo::finalize_native_task_fragment(bad_engine,{},schema);},"unsupported native fragment");
            auto bad_schema=schema;bad_schema.front().name="forged";
            fails([&]{(void)lemo::finalize_native_task_fragment(fragment,{},bad_schema);},"output schema differs");
            auto empty_route=fragment;empty_route.values=false;
            empty_route.range=lemo::NativeRangeContract{};empty_route.range->role=lemo::NativeRangeRole::Route;
            empty_route.types.resize(1);empty_route.names.resize(1);
            fails([&]{(void)lemo::native_task_fragment(empty_route,{},{});},"invalid schema width");
            fails([&]{(void)lemo::finalize_native_task_fragment(empty_route,{},{});},"invalid schema width");
            auto wire=checked->encoded_fragment();const auto version=wire.find("v2.0.0");
            require(version!=std::string::npos,"finalized leaf lost engine identity");
            wire.replace(version,6,"v0.0.0");
            fails([&]{(void)lemo::decode_native_task_fragment(wire);},"unsupported native fragment");

            const auto decoded=lemo::decode_native_task_fragment(lemo::encode_native_task_fragment(task));
            require(decoded.values && decoded.sources.empty(),"VALUES Task codec lost zero-source capability");
            auto old=fragment;old.values=false;
            fails([&]{(void)lemo::restore_native_fragment(receiver,old,{});},"VALUES graph capability mismatch");
        }
    }
    for(const auto &predicate:{"IN","NOT IN"}) {
        const std::string sql="SELECT k,k "+std::string(predicate)+" (1,3,7,11,17,23,29,31,37,41,43,47,NULL,7) FROM (VALUES (1),(2),(7),(NULL)) v(k) ORDER BY k NULLS LAST";
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        const auto fragment=lemo::serialize_native_fragment(owner,plan);
        require(fragment.values,"optimized constant IN collection lost VALUES capability");
        require(run(receiver,fragment,{})==collect(*owner.Query(sql)),"optimized constant IN collection lost NULL/duplicate semantics across instances");
    }
    require(feature,"VALUES capability fixture was optimized away");
}
void partitioned_subquery_stability_contracts() {
    // Context-stable functions are constant only within one DuckDB connection,
    // not necessarily across this query's independent Worker task contexts.
    for(const auto stability:{d::FunctionStability::CONSISTENT,d::FunctionStability::VOLATILE,d::FunctionStability::CONSISTENT_WITHIN_QUERY}) {
        d::DuckDB database(nullptr);d::Connection connection(database);
        lemo::register_native_fragment_source(connection,source_a());
        lemo::register_native_fragment_source(connection,source_b());
        execute(connection,"PRAGMA disable_optimizer");
        connection.context->RunFunctionInTransaction([&] {
            d::ScalarFunction function(d::Identifier("closed_region_identity"),{d::LogicalType::BIGINT},d::LogicalType::BIGINT,
                d::ScalarFunction::UnaryFunction<int64_t,int64_t,TestIdentity>);
            function.SetStability(stability);d::CreateScalarFunctionInfo info(std::move(function));
            d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
        });
        auto plan=lemo::test::bind_fragment(connection,parse(connection,
            "SELECT closed_region_identity(x.k),y.label FROM lemo_fragment_input_1() x CROSS JOIN lemo_fragment_input_2() y"));
        require(bool(lemo::native_subquery_probe_path(*connection.context, *plan.root))==(stability==d::FunctionStability::CONSISTENT),
            "closed region confused per-context stability with cross-task repeatability");
    }
}
void partial_first_classification() {
    d::DuckDB database(nullptr);
    d::Connection sender(database);
    lemo::register_native_fragment_source(sender, source_a());
    auto plan = lemo::test::bind_fragment(sender, parse(sender,
        "SELECT k, first(v IS NULL) EXPORT_STATE FROM lemo_fragment_input_1() GROUP BY k"));
    const auto partial = lemo::serialize_native_fragment(sender, plan);
    require(partial.state_codec && !partial.subqueries,
        "Partial FIRST must keep its aggregate state without acquiring scalar subquery capability");
}
void partitioned_scalar_guard_roundtrip() {
    const auto fragment = [] {
        d::DuckDB database(nullptr);
        d::Connection sender(database);
        lemo::register_native_fragment_source(sender, source_a());
        lemo::register_native_fragment_source(sender, source_b());
        execute(sender, "PRAGMA disable_optimizer");
        auto plan = lemo::test::bind_fragment(sender, parse(sender,
            "SELECT x.k, (SELECT y.k FROM lemo_fragment_input_2() y WHERE y.k=2) "
            "FROM lemo_fragment_input_1() x"));
        return lemo::serialize_native_partitioned_subquery_fragment(sender, plan, 1, {2});
    }();
    require(fragment.subqueries, "scalar cardinality guard must retain subquery capability");

    d::DuckDB database(nullptr);
    d::Connection receiver(database);
    setup(receiver);
    lemo::register_native_fragment_source(receiver, source_a());
    lemo::register_native_fragment_source(receiver, source_b());
    auto inputs = bind_inputs(receiver, true, "SELECT k,v,unused FROM a WHERE k=3");
    require(run(receiver, fragment, inputs) == Rows({{"3", "2"}}), "scalar guard roundtrip changed result");
    inputs[1].query = query(receiver, "SELECT 2::BIGINT AS k,label FROM b");
    fails([&] { (void)run(receiver, fragment, inputs); }, "More than one row returned by a subquery");
}
void roundtrip_contracts() {
    const std::string sql = "SELECT x.k AS renamed, x.v+1 AS adjusted, upper(y.label) AS tag "
        "FROM lemo_fragment_input_1() x JOIN lemo_fragment_input_2() y ON x.k=y.k "
        "WHERE x.v>5 ORDER BY renamed,tag";
    for (bool optimize : {true, false}) {
        auto fragment = compile(sql, optimize);
        require(fragment.names == std::vector<std::string>({"renamed", "adjusted", "tag"}), "result aliases lost");
        d::DuckDB database(nullptr); d::Connection receiver(database);
        setup(receiver);
        lemo::register_native_fragment_source(receiver, source_a());
        lemo::register_native_fragment_source(receiver, source_b());
        const Rows expected{{"1", "11", "ONE"}, {"1", "11", "ONE"}, {"1", "11", "UNO"}, {"1", "11", "UNO"}};
        require(run(receiver, fragment, bind_inputs(receiver, true)) == expected, "native join/alias/bag roundtrip mismatch");
        require(run(receiver, fragment, bind_inputs(receiver, true)) == expected, "fresh rebuild was not repeatable");
        require(run(receiver, fragment, bind_inputs(receiver, true, "SELECT k,v,unused FROM a WHERE false")).empty(),
            "empty replacement input produced rows");
    }
    auto nulls = compile("SELECT upper(unused) AS value FROM lemo_fragment_input_1() WHERE k IS NULL OR v IS NULL ORDER BY value");
    auto repeated = compile("SELECT x.v FROM lemo_fragment_input_1() x JOIN lemo_fragment_input_1() y ON x.k=y.k WHERE x.k=1");
    auto upstream = compile("SELECT v FROM lemo_fragment_input_1() WHERE v>5 ORDER BY v");
    d::DuckDB database(nullptr); d::Connection receiver(database); setup(receiver);
    lemo::register_native_fragment_source(receiver, source_a());
    fails([&] { execute(receiver, "SELECT * FROM lemo_fragment_input_1()"); }, "must be replaced before execution");
    require(run(receiver, nulls, bind_inputs(receiver)) == Rows({{"Y"}, {"Z"}}), "NULL filter/function mismatch");
    require(run(receiver, repeated, bind_inputs(receiver)) == Rows({{"10"}, {"10"}, {"10"}, {"10"}}), "self join lost multiplicity");
    require(run(receiver, upstream, bind_inputs(receiver, false, "SELECT k,v,unused FROM a WHERE k=1")) ==
        Rows({{"10"}, {"10"}}), "upstream input query was not honored");
}
void intermediate_batches_contract() {
    auto producer = compile("SELECT k,v+1 AS v,unused FROM lemo_fragment_input_1() WHERE k%2=0");
    auto intermediate = source_a(); intermediate.identity = "upstream-fragment@revision-1";
    auto consumer = compile("SELECT k AS renamed,v,upper(unused) FROM lemo_fragment_input_1() WHERE v IS NOT NULL ORDER BY renamed",
        true, false, intermediate);
    d::DuckDB receiving_database(nullptr); d::Connection receiver(receiving_database);
    execute(receiver, "CREATE TABLE intermediate(k BIGINT,v BIGINT,unused VARCHAR)");
    lemo::register_native_fragment_source(receiver, intermediate);
    size_t batches = 0, rows = 0;
    {
        d::DuckDB producing_database(nullptr); d::Connection producing(producing_database);
        execute(producing, "CREATE TABLE a AS SELECT i::BIGINT k,CASE WHEN i%11=0 THEN NULL ELSE i*3 END::BIGINT v,"
            "'row-'||i::VARCHAR AS unused FROM range(12000) t(i)");
        lemo::register_native_fragment_source(producing, source_a());
        auto root = lemo::restore_native_fragment(producing, producer, bind_inputs(producing));
        auto result = producing.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        require(!result->HasError(), result->HasError() ? result->GetError() : "producer failed");
        d::Appender append(receiver, d::Identifier("intermediate"));
        while (auto chunk = result->Fetch()) {
            if (!chunk->size()) break;
            ++batches; rows += chunk->size();
            for (d::idx_t row = 0; row < chunk->size(); ++row)
                append.AppendRow(chunk->GetValue(0,row), chunk->GetValue(1,row), chunk->GetValue(2,row));
        }
        require(!result->HasError(), "producer fetch failed");
        append.Close();
    } // All producing instances, result chunks and variable-length values are now gone.
    require(rows == 6000 && batches > 1, "producer did not exercise multiple chunks");
    std::vector<NativeFragmentInput> inputs;
    inputs.push_back({intermediate, query(receiver, "SELECT k,v,unused FROM intermediate")});
    auto actual = run(receiver, consumer, inputs);
    Rows expected;
    for (size_t i = 0; i < 12000; i += 2) if (i%11)
        expected.push_back({std::to_string(i), std::to_string(i*3+1), "ROW-"+std::to_string(i)});
    require(actual == expected, "intermediate batches lost NULLs, values or variable-length ownership");
}
void aggregate_state_contracts() { lemo::test::state_codec_contracts::aggregate_state_contracts(); }
void rejection_contracts() {
    auto fragment = compile("SELECT v+1 AS value FROM lemo_fragment_input_1() WHERE k=1");
    d::DuckDB database(nullptr); d::Connection receiver(database); setup(receiver);
    lemo::register_native_fragment_source(receiver, source_a());
    fails([&] { lemo::restore_native_fragment(receiver, fragment, {}); }, "missing native fragment input");
    auto duplicate = bind_inputs(receiver); duplicate.push_back({source_a(), query(receiver, "SELECT * FROM a")});
    fails([&] { lemo::restore_native_fragment(receiver, fragment, duplicate); }, "duplicate native fragment input");
    auto stale = bind_inputs(receiver); stale[0].source.identity = "orders@snapshot-12";
    fails([&] { lemo::restore_native_fragment(receiver, fragment, stale); }, "source identity mismatch");
    fails([&] { run(receiver, fragment, bind_inputs(receiver, false, "SELECT k,v::VARCHAR AS v,unused FROM a")); },
        "input type mismatch");
    fails([&] { run(receiver, fragment, bind_inputs(receiver, false, "SELECT v,k,unused FROM a")); },
        "input field mapping mismatch");
    auto bad = fragment; bad.engine_version = "v0.0.0";
    fails([&] { run(receiver, bad, bind_inputs(receiver)); }, "version mismatch");
    bad = fragment; bad.format_version = 2;
    fails([&] { run(receiver, bad, bind_inputs(receiver)); }, "version mismatch");
    bad = fragment; bad.payload += "trailing";
    fails([&] { run(receiver, bad, bind_inputs(receiver)); }, "trailing native fragment payload");
    bad = fragment; bad.payload.resize(bad.payload.size()/2);
    fails([&] { run(receiver, bad, bind_inputs(receiver)); }, "");
    bad = fragment; bad.types[0] = d::LogicalType::VARCHAR;
    fails([&] { run(receiver, bad, bind_inputs(receiver)); }, "result type mismatch");
    for (bool schema : {false, true}) {
        d::DuckDB wrong_database(nullptr); d::Connection wrong(wrong_database);
        auto expected = source_a();
        if (schema) expected.types[1] = d::LogicalType::VARCHAR;
        else expected.identity = "orders@snapshot-12";
        lemo::register_native_fragment_source(wrong, expected);
        fails([&] { lemo::restore_native_fragment(wrong, fragment, {}); },
            schema ? "source schema mismatch" : "source identity mismatch");
    }
    d::DuckDB missing_database(nullptr); d::Connection missing(missing_database);
    fails([&] { lemo::restore_native_fragment(missing, fragment, {}); }, "lemo_fragment_input_1");
    auto function = compile("SELECT lemo_missing_on_receiver(v) FROM lemo_fragment_input_1()", true, true);
    fails([&] { run(receiver, function, bind_inputs(receiver)); }, "lemo_missing_on_receiver");
    auto failing = compile("SELECT CAST(unused AS BIGINT) FROM lemo_fragment_input_1()");
    fails([&] { run(receiver, failing, bind_inputs(receiver)); }, "Conversion Error");
    require(run(receiver, fragment, bind_inputs(receiver)) == Rows({{"11"}, {"11"}}), "failure poisoned receiver state");
    auto aggregate=compile("SELECT count(*) FROM lemo_fragment_input_1()");
    require(aggregate.partitioning && aggregate.partitioning->scope==lemo::NativePartitionScope::Single,"aggregate scope not Single");
    aggregate.partitioning->scope=lemo::NativePartitionScope::RowLocal;
    fails([&]{run(receiver,aggregate,bind_inputs(receiver));},"partition contract mismatch");
    execute(receiver, "SELECT 1");
    fails([&] { lemo::test::bind_fragment(receiver, parse(receiver, "CREATE TABLE forbidden(i INT)")); }, "SELECT only");
    fails([&] { lemo::test::bind_fragment(receiver, parse(receiver, "SELECT $1")); }, "unresolved parameters");
}

void distribution_contracts() {
    using K = lemo::NativeDistributionKind;
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::register_native_fragment_source(connection, source_a());
    lemo::register_native_fragment_source(connection, source_b());
    execute(connection, "PRAGMA disable_optimizer");
    const std::string from = " FROM lemo_fragment_input_1() x ";
    const std::string right = " lemo_fragment_input_2() y ON ";
    for (const auto &join : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"}) {
        for (const auto &condition : {"x.k=y.k", "x.k IS NOT DISTINCT FROM y.k", "x.k=y.k AND x.v>y.k"}) {
            auto plan = lemo::test::bind_fragment(connection, parse(connection, "SELECT x.v" + from + join + right + condition));
            auto before = lemo::serialize_native_fragment(connection, plan).payload;
            auto requirements = lemo::native_distribution_requirements(*plan.root, 7);
            size_t joins = 0;
            for (const auto &entry : requirements) {
                auto *op = plan.root.get();
                for (auto index : entry.path) op = op->children[index].get();
                if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) continue;
                ++joins;
                require(entry.children.size() == 2, "missing two-sided requirements");
                for (size_t side = 0; side < 2; ++side) {
                    const auto &distribution = entry.children[side];
                    require(distribution.kind == K::Hash && distribution.buckets == 7 && distribution.key_field,
                        "missing compatible Hash requirement");
                    auto &comparison = op->Cast<d::LogicalComparisonJoin>();
                    const auto &expression = side ? comparison.conditions[0].GetRHS() : comparison.conditions[0].GetLHS();
                    const auto &binding = expression.Cast<d::BoundColumnRefExpression>().Binding();
                    require(op->children[side]->GetColumnBindings()[*distribution.key_field] == binding,
                        "Hash key does not refer to child output binding");
                }
            }
            require(joins == 1, "fixture did not test a native Join");
            require(before == lemo::serialize_native_fragment(connection, plan).payload, "analysis modified native graph");
        }
    }
    for (const auto &condition : {"x.k<y.k", "x.k+1=y.k", "x.unused=y.label", "x.k IS DISTINCT FROM y.k"}) {
        auto plan = lemo::test::bind_fragment(connection, parse(connection, "SELECT x.v" + from + "JOIN" + right + condition));
        for (const auto &entry : lemo::native_distribution_requirements(*plan.root, 3)) {
            auto *op = plan.root.get();
            for (auto index : entry.path) op = op->children[index].get();
            if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) continue;
            for (const auto &child : entry.children)
                require(child.kind == K::Single && !child.key_field, "unsafe partitioned Join requirement");
        }
    }
    auto reordered = lemo::test::bind_fragment(connection, parse(connection,
        "SELECT x.v FROM (SELECT v,k FROM lemo_fragment_input_1()) x JOIN "
        "lemo_fragment_input_2() y ON x.k=y.k"));
    bool remapped = false;
    for (const auto &entry : lemo::native_distribution_requirements(*reordered.root, 3)) {
        if (entry.children.size() != 2 || entry.children[0].kind != K::Hash) continue;
        require(entry.children[0].key_field == 1 && entry.children[1].key_field == 0,
            "projection output position confused with original source position");
        remapped = true;
    }
    require(remapped, "reordered child Join not analyzed");
    auto mark = lemo::test::bind_fragment(connection, parse(connection,
        "SELECT x.k IN (SELECT k FROM lemo_fragment_input_2())" + from));
    bool marked = false;
    for (const auto &entry : lemo::native_distribution_requirements(*mark.root, 3)) {
        auto *op = mark.root.get();
        for (auto index : entry.path) op = op->children[index].get();
        if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
            op->Cast<d::LogicalComparisonJoin>().join_type != d::JoinType::MARK) continue;
        marked = true;
        require(entry.children[0].kind == K::Single && entry.children[1].kind == K::Single,
            "MARK Join loses cross-partition NULL semantics");
    }
    require(marked, "MARK fixture did not retain native MARK Join");
    for(const auto &sql:{
        "SELECT count(*) OVER (PARTITION BY wide) FROM (SELECT CAST(k AS HUGEINT) wide FROM lemo_fragment_input_1()) x",
        "SELECT DISTINCT CAST(k AS HUGEINT) FROM lemo_fragment_input_1()",
        "SELECT CAST(k AS HUGEINT) FROM lemo_fragment_input_1() EXCEPT ALL SELECT CAST(k AS HUGEINT) FROM lemo_fragment_input_2()"}) {
        auto declined=lemo::test::bind_fragment(connection,parse(connection,sql));
        for(const auto &entry:lemo::native_distribution_requirements(*declined.root,3))
            for(const auto &child:entry.children)
                require(child.kind!=K::Hash,"unsupported-only group keys acquired Hash routing");
    }
    execute(connection, "PRAGMA enable_optimizer");
    auto plan = lemo::test::bind_fragment(connection, parse(connection,
        "SELECT x.v" + from + "JOIN" + right + "x.k=y.k ORDER BY x.v LIMIT 5"));
    size_t hash = 0, single = 0;
    for (const auto &entry : lemo::native_distribution_requirements(*plan.root, 5))
        for (const auto &child : entry.children) {
            if (child.kind == K::Hash) ++hash;
            if (child.kind == K::Single) ++single;
        }
    require(hash == 2 && single > 0, "optimized Join/global limit requirements missing");
    fails([&] { lemo::native_distribution_requirements(*plan.root, 0); }, "bucket count");
    fails([&] { lemo::native_distribution_requirements(*plan.root, 4097); }, "bucket count");
}

void ordered_join_contracts() {
    using namespace lemo;
    // Spark 4.0.1 InnerJoinSuite: duplicates, NULL keys, full residual ON.
    for(unsigned kind:{0u,1u,2u,3u,4u,5u,6u}) for(bool composite:{false,true}) {
        const bool left_outer=kind==1;const uint32_t existence=kind==2?1:kind==3?2:kind==6?3:0;
        const uint32_t outer=kind==4?1:kind==5?2:0;
        d::DuckDB database(nullptr);d::Connection owner(database);
        execute(owner,"PRAGMA disable_optimizer");
        NativeTaskSource left{1,"ordered-left",{{1,"k",{StorageTypeId::BigInt},true},{2,"v",{StorageTypeId::BigInt},true}}};
        auto right=left;right.port=2;right.identity="ordered-right";
        for(const auto &source:{left,right})register_native_fragment_source(owner,native_source_definition(source));
        const std::string keys=composite?"k ASC NULLS FIRST,v ASC NULLS FIRST":"k ASC NULLS FIRST";
        const std::string output_alias=outer==1?"b.":"a.";
        const std::string output_keys=composite?output_alias+"k ASC NULLS FIRST,"+output_alias+"v ASC NULLS FIRST":output_alias+"k ASC NULLS FIRST";
        const std::string lhs="(SELECT * FROM lemo_fragment_input_1() ORDER BY "+keys+")";
        const std::string rhs="(SELECT * FROM lemo_fragment_input_2() ORDER BY "+keys+")";
        const std::string predicate="a.k=b.k"+std::string(composite?" AND a.v=b.v":"")+" AND a.v<=b.v";
        const std::string select=outer==2?"SELECT a.k,a.v,b.k AS rk,b.v AS rv":outer==1?"SELECT b.k,b.v,a.v AS lv":
            existence?"SELECT a.k,a.v":"SELECT a.k,a.v,b.v AS rv";
        const std::string join=outer==2?"FULL JOIN ":outer==1?"RIGHT JOIN ":(existence==1 || existence==3)?"SEMI JOIN ":existence==2?"ANTI JOIN ":left_outer?"LEFT JOIN ":"JOIN ";
        const auto output_sort=outer==2?std::string():" ORDER BY "+output_keys;
        const auto sql=select+" FROM "+lhs+" a "+join+rhs+" b ON "+predicate+output_sort;
        auto graph=lemo::test::bind_fragment(owner,parse(owner,sql));
        if (existence == 3) {
            // Build the same direct MARK and immediate projection used by the physical compiler.
            auto *projection = graph.root.get();
            while (projection->children[0]->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
                projection = projection->children[0].get();
            require(projection->type == d::LogicalOperatorType::LOGICAL_PROJECTION, "MARK fixture projection");
            auto &mark = projection->children[0]->Cast<d::LogicalComparisonJoin>();
            mark.join_type = d::JoinType::MARK;
            mark.mark_index = d::TableIndex(1000);
            mark.convert_mark_to_semi = false;
            auto exists = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::BOOLEAN);
            exists->GetChildrenMutable().push_back(d::make_uniq<d::BoundColumnRefExpression>(
                d::LogicalType::BOOLEAN, mark.GetColumnBindings().back()));
            exists->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
            projection->expressions.push_back(std::move(exists));
            graph.root->ResolveOperatorTypes();
            graph.types.push_back(d::LogicalType::BOOLEAN);
            graph.names.push_back("exists");
        }
        const auto ordinary=serialize_native_fragment(owner,graph);
        require(ordinary.partitioning->scope==NativePartitionScope::Single,"ordinary codec silently admitted ordered Join");
        const auto fragment=serialize_native_ordered_join_fragment(owner,graph,left_outer,existence,outer);
        auto schema=native_intermediate_schema(graph.types);
        for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{left,right},schema);
        require(task.format_version==(outer?91u+outer:existence==3?ordered_mark_join_format:existence?75u+existence:left_outer?72u:65u) && native_task_validation_class(task)==(outer?104u:existence==3?ordered_mark_join_validation_class:existence?90u:left_outer?88u:86u) && task.partitioning.keys.size()==(composite?4:2),
            "ordered Join lost its explicit format/complete keys");
        require(!existence || task.output_schema.size()==left.schema.size()+(existence==3),"ordered existence leaked right output");
        const auto decoded=decode_native_task_fragment(encode_native_task_fragment(task));
        (void)restore_native_task_plan(owner,decoded);
        if (!existence) {
            auto wide = lemo::test::bind_fragment(owner, parse(owner,
                "SELECT a.k AS lk,b.k AS rk,a.v,CAST(b.v AS HUGEINT) AS rv FROM " + lhs + " a " + join + rhs +
                " b ON " + predicate + output_sort));
            auto storage_types = wide.types;
            for (auto &type : storage_types) type = native_boundary_vector_type(type);
            auto wide_schema = native_intermediate_schema(storage_types);
            for (size_t i = 0; i < wide_schema.size(); ++i) wide_schema[i].name = wide.names[i].GetIdentifierName();
            for (bool retain_lineage : {false, true}) {
                if (retain_lineage && outer == 2) continue;
                const auto wide_fragment = serialize_native_ordered_join_fragment(owner, wide, left_outer, 0, outer, retain_lineage);
                auto wide_task = decode_native_task_fragment(encode_native_task_fragment(
                    native_task_fragment(wide_fragment, {left, right}, wide_schema)));
                const auto expected_format = retain_lineage ?
                    (left_outer ? ordered_left_join_lineage_format :
                        outer ? ordered_right_join_lineage_format : ordered_inner_join_lineage_format) : task.format_version;
                const auto expected_protocol = left_outer ?
                    (retain_lineage ? ordered_outer_join_lineage_validation_class : 88u) : ordered_join_wide_payload_validation_class;
                require(wide_task.state_codec && wide_task.partitioning == task.partitioning &&
                    wide_task.format_version == expected_format && native_task_validation_class(wide_task) == expected_protocol,
                    "ordered Join lost the payload capability or changed its key proof");
                (void)restore_native_task_plan(owner, wide_task);
                wide_task.state_codec = false;
                fails([&] { (void)restore_native_task_plan(owner, wide_task); }, "native aggregate state format mismatch");
            }
        }
        if (kind == 0 && !composite) {
            auto list = lemo::test::bind_fragment(owner, parse(owner,
                "SELECT a.k, list_value(b.v) AS rv FROM " + lhs + " a " + join + rhs +
                " b ON " + predicate + output_sort));
            fails([&] { (void)serialize_native_ordered_join_fragment(owner, list, false, 0, 0); },
                "ordered Join requires ordinary graph with qualified payload");
            auto forged = serialize_native_fragment(owner, list);
            forged.ordered_join = true;
            forged.join_keys = true;
            forged.partitioning = fragment.partitioning;
            auto storage_types = list.types;
            for (auto &type : storage_types) type = native_boundary_vector_type(type);
            auto list_schema = native_intermediate_schema(storage_types);
            for (size_t i = 0; i < list_schema.size(); ++i) list_schema[i].name = list.names[i].GetIdentifierName();
            auto wire = native_task_fragment(forged, {left, right}, list_schema);
            fails([&] { (void)restore_native_task_plan(owner, wire); },
                "ordered Join requires qualified HUGEINT payload");
        }
        if (existence == 3) {
            auto altered = restore_native_task_plan(owner, decoded);
            auto *projection = altered.root.get();
            while (projection->children[0]->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN)
                projection = projection->children[0].get();
            auto &args = projection->expressions.back()->Cast<d::BoundOperatorExpression>().GetChildrenMutable();
            args[1] = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true));
            fails([&] { serialize_native_ordered_join_fragment(owner, altered, false, 3); }, "unmatched Boolean into false");
        }
        if (kind == 0) {
            const auto retained = serialize_native_ordered_join_fragment(owner,graph,false,0,0,true);
            const auto wire = native_task_fragment(retained,{left,right},schema);
            require(wire.format_version==ordered_inner_join_lineage_format &&
                native_task_validation_class(wire)==ordered_inner_join_lineage_validation_class,
                "ordered Inner Join lineage must require its new capability");
            const auto restored = decode_native_task_fragment(encode_native_task_fragment(wire));
            require(restored.output_lineage==wire.output_lineage &&
                restored.output_lineage.size()==(composite?3u:1u) &&
                restored.output_lineage.front().source==wire.partitioning.keys.front(),
                "ordered Inner Join lost its visible Hash key origins");
            (void)restore_native_task_plan(owner,restored);
            auto forged = restored;
            forged.output_lineage.front().source = wire.partitioning.keys[wire.partitioning.keys.size()/2];
            fails([&]{(void)restore_native_task_plan(owner,forged);},"ordered Join output lineage");
            forged = restored;
            forged.format_version = 65;
            fails([&]{validate_native_task_fragment(forged);},"ordered Join mixed capabilities");
        }
        if (left_outer || outer == 1) {
            const auto fragment = serialize_native_ordered_join_fragment(owner, graph, left_outer, 0, outer, true);
            const auto wire = native_task_fragment(fragment, {left, right}, schema);
            require(wire.format_version == (left_outer ? ordered_left_join_lineage_format : ordered_right_join_lineage_format) &&
                native_task_validation_class(wire) == ordered_outer_join_lineage_validation_class,
                "ordered outer Join lineage must require its dedicated capability");
            const auto restored = decode_native_task_fragment(encode_native_task_fragment(wire));
            require(!restored.output_lineage.empty() && restored.output_lineage == wire.output_lineage,
                "ordered outer Join lost preserved-side lineage");
            (void)restore_native_task_plan(owner, restored);
            auto forged = restored;
            const auto &keys = wire.partitioning.keys;
            forged.output_lineage.front().source = keys[left_outer ? keys.size() / 2 : 0];
            fails([&]{validate_native_task_fragment(forged);}, "preserved side");
            forged = restored;
            require(forged.output_lineage.size() < forged.output_schema.size(), "fixture needs a non-route output");
            forged.output_lineage.front().output = forged.output_schema.back().id;
            validate_native_task_fragment(forged);
            fails([&]{(void)restore_native_task_plan(owner,forged);}, "ordered Join output lineage");
        }
        auto changed=task;changed.partitioning.keys.front().field=2;
        fails([&]{restore_native_task_plan(owner,changed);},"partition contract mismatch");
        const auto rejected_restore=[&](const NativeTaskFragment &value) {
            bool rejected=false;try {restore_native_task_plan(owner,value);}catch(const std::exception &){rejected=true;}
            require(rejected,"ordered Join accepted tampered source/tuple metadata");
        };
        changed=task;changed.format_version=outer==1?93:outer==2?92:existence==1?77:existence==2?76:left_outer?65:72;rejected_restore(changed);
        changed=task;changed.partitioning.keys.front().port=2;rejected_restore(changed);
        changed=task;changed.sources.front().schema.front().type={StorageTypeId::Integer};rejected_restore(changed);
        if(composite) {changed=task;std::swap(changed.partitioning.keys[0],changed.partitioning.keys[1]);rejected_restore(changed);}
        for(size_t selected_order=0;selected_order<(outer==2?2u:3u);++selected_order) {
            auto altered=restore_native_task_plan(owner,decoded);size_t index=0;bool changed_order=false;
            const auto alter=[&](const auto &self,d::LogicalOperator &node)->void {
                if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY && index++==selected_order) {
                    node.Cast<d::LogicalOrder>().orders.front().type=d::OrderType::DESCENDING;changed_order=true;
                }
                for(auto &child:node.children)self(self,*child);
            };
            alter(alter,*altered.root);require(changed_order,"ordered Join fixture lost its actual Sort");
            fails([&]{serialize_native_ordered_join_fragment(owner,altered,left_outer,existence,outer);},"ascending NULLS FIRST");
        }
        const std::string l="SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,10),(2,NULL),(NULL,30),(3,40)) t(k,v)";
        const std::string r="SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,20),(2,NULL),(NULL,30),(3,40),(4,40)) t(k,v)";
        const auto sources=native_fragment_sources(*graph.root);
        std::vector<NativeFragmentInput> inputs;
        for(const auto &source:sources)inputs.push_back({source,query(owner,source.port==1?l:r)});
        auto restored=restore_native_fragment(owner,fragment,inputs);
        auto actual=collect(*owner.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored))));
        const auto reference = existence == 3
            ? "SELECT a.k,a.v,EXISTS(SELECT 1 FROM ("+r+") b WHERE "+predicate+") FROM ("+l+") a"+output_sort
            : select+" FROM ("+l+") a "+join+"("+r+") b ON "+predicate+output_sort;
        auto expected=collect(*owner.Query(reference));
        using Key=std::pair<bool,long long>; // NULL sorts first, matching Spark ASC.
        const auto key=[](const std::string &value)->Key {return value=="<NULL>"?Key{false,0}:Key{true,std::stoll(value)};};
        std::vector<std::pair<Key,Key>> actual_keys;
        for(const auto &row:actual)actual_keys.push_back({key(row[0]),composite?key(row[1]):Key{false,0}});
        require(outer==2 || std::is_sorted(actual_keys.begin(),actual_keys.end()),"ordered Join native output violated its declared key order");
        std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
        require(actual==expected,"ordered Join changed duplicate/NULL/residual bag");
        const auto directory=std::filesystem::temp_directory_path()/
            ("lemo-ordered-mapped-"+std::to_string(getpid()));
        std::filesystem::create_directories(directory);
        std::vector<NativeFileInput> mapped_inputs;
        for (const auto &source : {left,right}) {
            const auto path=(directory/(std::to_string(source.port)+".parquet")).string();
            execute(owner,"COPY (SELECT v AS physical_value,k AS physical_key FROM ("+
                (source.port==1?l:r)+")) TO "+sql_string(path)+
                " (FORMAT PARQUET,FIELD_IDS {physical_value:2,physical_key:1})");
            NativeFileInput input;input.port=source.port;input.locations={path};
            input.parquet_read_schema=source.schema;mapped_inputs.push_back(std::move(input));
        }
        auto mapped = restore_native_task(owner, task, mapped_inputs);
        size_t sorts = 0;
        const auto count_orders = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_ORDER_BY) ++sorts;
            for (auto &child : op.children) self(self, *child);
        };
        count_orders(count_orders, *mapped);
        require(sorts == (outer == 2 ? 0u : 1u), "Task retained Join input sorts or lost its output order");
        auto mapped_result=owner.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(mapped)));
        auto mapped_rows=collect(*mapped_result);
        std::vector<std::pair<Key,Key>> mapped_keys;
        for (const auto &row : mapped_rows)
            mapped_keys.push_back({key(row[0]),composite?key(row[1]):Key{false,0}});
        require(outer==2 || std::is_sorted(mapped_keys.begin(),mapped_keys.end()),
            "mapped ordered Join violated its declared key order");
        std::sort(mapped_rows.begin(),mapped_rows.end());
        require(mapped_rows==expected,"mapped ordered Join changed renamed/reordered field-ID inputs");
        std::filesystem::remove_all(directory);
        if (kind == 0) {
            const auto retained = serialize_native_ordered_join_fragment(owner,graph,false,0,0,true);
            std::vector<NativeFragmentInput> retained_inputs;
            for (const auto &source : sources)
                retained_inputs.push_back({source,query(owner,source.port==1?l:r)});
            auto proven = restore_native_fragment(owner,retained,retained_inputs);
            auto rows = collect(*owner.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(proven))));
            std::sort(rows.begin(),rows.end());
            require(!expected.empty() && rows==expected,"ordered lineage changed a nonempty Join result");
        }
        if(outer) {
            auto wrong_output=lemo::test::bind_fragment(owner,parse(owner,select+" FROM "+lhs+" a "+join+rhs+
                " b ON "+predicate+" ORDER BY a.k ASC NULLS FIRST"));
            bool rejected=false;
            try {serialize_native_ordered_join_fragment(owner,wrong_output,false,0,outer);}catch(const std::exception &){rejected=true;}
            require(rejected,"RIGHT/FULL SMJ accepted an invalid output ordering proof");
        }
        for(const auto &invalid:std::vector<std::string>{
            "SELECT a.k FROM lemo_fragment_input_1() a JOIN lemo_fragment_input_2() b ON a.k=b.k",
            "SELECT a.k FROM "+lhs+" a "+(left_outer?"RIGHT JOIN ":"LEFT JOIN ")+rhs+" b ON a.k=b.k ORDER BY a.k ASC NULLS FIRST",
            sql+" LIMIT 1"}) {
            auto bad=lemo::test::bind_fragment(owner,parse(owner,invalid));
            bool rejected=false;try {serialize_native_ordered_join_fragment(owner,bad,left_outer,existence,outer);}catch(const std::exception &){rejected=true;}
            require(rejected,"ordered Join accepted missing Sort/outer/Limit");
        }
    }
}
void composite_join_contracts() {
    using namespace lemo;
    for(unsigned kind:{0u,1u,2u,3u}) for(bool null_safe:{false,true}) for(bool repeated:{false,true}) {
        d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
        execute(owner,"PRAGMA disable_optimizer");
        NativeTaskSource left{1,"tuple-left",{{1,"k",{StorageTypeId::BigInt},true},
            {2,"v",{StorageTypeId::Varchar},true},{3,"p",{StorageTypeId::BigInt},true}}};
        auto right=left;right.port=2;right.identity="tuple-right";
        for(const auto &source:{left,right})register_native_fragment_source(owner,native_source_definition(source));
        const std::string equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
        const std::string join=kind==1?" LEFT JOIN ":kind==2?" RIGHT JOIN ":kind==3?" FULL JOIN ":" JOIN ";
        const auto condition="a.k=b.k AND a.v"+equality+"b.v AND a.p<=b.p"+(repeated?" AND a.k=b.p":"");
        auto graph=lemo::test::bind_fragment(owner,parse(owner,"SELECT a.k,a.v,a.p AS lp,b.p AS rp FROM lemo_fragment_input_1() a"+
            join+"lemo_fragment_input_2() b ON "+condition));
        const auto fragment=serialize_native_composite_join_fragment(owner,graph);
        require(fragment.composite_join_keys && fragment.partitioning->keys.size()==(repeated?6u:4u),
            "composite Join lost ordered key tuples");
        const auto legacy=serialize_native_fragment(owner,graph);
        require(legacy.partitioning->keys.size()==2,"legacy Join format silently changed key interpretation");
        const auto sources=native_fragment_sources(*graph.root);
        for(const auto &source:sources)register_native_fragment_source(receiver,source);
        const std::string l="SELECT * FROM (VALUES (1::BIGINT,'x',2::BIGINT),(1,'y',3),(1,NULL,4),(1,'x',2),(NULL,'x',5)) t(k,v,p)";
        const std::string r="SELECT * FROM (VALUES (1::BIGINT,'x',2::BIGINT),(1,'x',7),(1,'y',1),(1,NULL,9),(NULL,'x',10)) t(k,v,p)";
        const auto inputs=[&]{std::vector<NativeFragmentInput> values;for(const auto &source:sources)
            values.push_back({source,query(receiver,source.port==1?l:r)});return values;};
        const auto run=[&](const NativeFragment &value){auto root=restore_native_fragment(receiver,value,inputs());
            auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            auto values=collect(*result);std::sort(values.begin(),values.end());return values;};
        auto expected=collect(*receiver.Query("SELECT a.k,a.v,a.p,b.p FROM ("+l+") a"+join+"("+r+") b ON "+condition));
        std::sort(expected.begin(),expected.end());
        require(run(fragment)==expected,"composite Join changed NULL/residual/duplicate bag");
        if(kind!=3) {
            const auto roles=kind==2?NativeBroadcastJoin{1,2}:NativeBroadcastJoin{2,1};
            const auto broadcast=serialize_native_composite_join_fragment(owner,graph,roles);
            require(run(broadcast)==expected,"composite Broadcast Join changed bag");
            const auto with_lineage=serialize_native_composite_join_fragment(owner,graph,roles,true);
            require(run(with_lineage)==expected,"composite Broadcast lineage changed the Join bag");
            auto schema=native_intermediate_schema(graph.types);
            for(size_t i=0;i<schema.size();++i)schema[i].name=with_lineage.names[i];
            auto wire=decode_native_task_fragment(encode_native_task_fragment(
                native_task_fragment(with_lineage,{left,right},schema)));
            require(wire.format_version==60 && native_task_validation_class(wire)==composite_broadcast_lineage_validation_class &&
                !wire.output_lineage.empty(),"composite Broadcast stream proof lost its version");
            (void)restore_native_task_plan(receiver,wire);
            fails([&]{(void)make_native_range_sample(wire,{},true);},"composite Broadcast lineage capability");
            fails([&]{(void)make_native_range_map(wire,{},true);},"composite Broadcast lineage capability");
            auto forged=wire;
            forged.output_lineage.front().source.port=roles.build_port;
            fails([&]{validate_native_task_fragment(forged);},"broadcast lineage must retain the probe side");
            forged=wire;
            auto &source=forged.output_lineage.front().source;
            source.field=source.field==1?3:1;
            fails([&]{(void)restore_native_task_plan(receiver,forged);},"native output lineage differs");
        }
        const auto inherited=serialize_native_composite_join_fragment(owner,graph,{},true);
        require(run(inherited)==expected,"inherited composite Join changed bag");
        auto inherited_schema=native_intermediate_schema(graph.types);
        for(size_t i=0;i<inherited_schema.size();++i)inherited_schema[i].name=inherited.names[i];
        const auto inherited_wire=native_task_fragment(inherited,{left,right},inherited_schema);
        require(inherited_wire.format_version==60 && native_task_validation_class(inherited_wire)==71 &&
            (kind==3?inherited_wire.output_lineage.empty():!inherited_wire.output_lineage.empty()),
            "composite inherited domain lost preserved-side proof/capability");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(inherited_wire)));
        if(!inherited_wire.output_lineage.empty()) {
            auto forged=inherited_wire;forged.output_lineage.front().source.field=999;
            fails([&]{(void)restore_native_task_plan(receiver,forged);},"lineage");
            forged=inherited_wire;forged.format_version=51;
            fails([&]{validate_native_task_fragment(forged);},"composite Join");
        }
        auto wrong=fragment;wrong.composite_join_keys=false;
        fails([&]{(void)run(wrong);},"Join capability mismatch");
        const auto width=fragment.partitioning->keys.size()/2;
        wrong=fragment;std::swap(wrong.partitioning->keys[width],wrong.partitioning->keys[width+1]);
        fails([&]{(void)run(wrong);},"partition contract mismatch");
        wrong=fragment;wrong.partitioning->keys.pop_back();
        fails([&]{(void)run(wrong);},"partition contract mismatch");
        auto output_schema=native_intermediate_schema(graph.types);
        for(size_t i=0;i<output_schema.size();++i)output_schema[i].name=fragment.names[i];
        auto wire=native_task_fragment(fragment,{left,right},std::move(output_schema));
        require(wire.format_version==51 && native_task_validation_class(wire)==62,"composite tuple lost Task gate");
        const auto encoded=encode_native_task_fragment(wire);
        require(encode_native_task_fragment(decode_native_task_fragment(encoded))==encoded,"composite tuple wire roundtrip");
        auto forged=wire;std::swap(forged.partitioning.keys[width],forged.partitioning.keys[width+1]);
        fails([&]{validate_native_task_fragment(forged);},"tuple position/type mismatch");
        forged=wire;forged.format_version=17;
        fails([&]{validate_native_task_fragment(forged);},"key count");
        forged=wire;forged.partitioning.keys[width].port=1;
        fails([&]{validate_native_task_fragment(forged);},"tuple sides overlap");
    }
}

void preserved_join_lineage_contracts() {
    using namespace lemo;
    struct Scenario { const char *sql; bool right,semi,full; };
    for (bool null_safe : {false,true}) for (const auto scenario : {
            Scenario{"JOIN",false,false,false}, Scenario{"LEFT JOIN",false,false,false},
            Scenario{"RIGHT JOIN",true,false,false}, Scenario{"SEMI JOIN",false,true,false},
            Scenario{"ANTI JOIN",false,true,false}, Scenario{"RIGHT SEMI JOIN",true,true,false},
            Scenario{"RIGHT ANTI JOIN",true,true,false}, Scenario{"FULL JOIN",false,false,true}}) {
        d::DuckDB database(nullptr),remote(nullptr); d::Connection owner(database),receiver(remote);
        execute(owner,"PRAGMA disable_optimizer");
        NativeTaskSource left{1,"preserved-left",{{1,"k",{StorageTypeId::BigInt},true}}};
        NativeTaskSource right{2,"preserved-right",left.schema};
        for (const auto &source : {left,right}) register_native_fragment_source(owner,native_source_definition(source));
        const std::string select=scenario.semi?(scenario.right?"b.k":"a.k"):"a.k,b.k";
        const std::string equality=null_safe?" IS NOT DISTINCT FROM ":" = ";
        const bool right_existence=scenario.right && scenario.semi;
        const std::string body=std::string(right_existence?"JOIN":scenario.sql)+" lemo_fragment_input_2() b ON a.k"+equality+"b.k";
        auto graph=lemo::test::bind_fragment(owner,parse(owner,"SELECT "+select+" FROM lemo_fragment_input_1() a "+body));
        // RIGHT_SEMI/ANTI are optimizer-produced forms, not parser syntax.
        if(right_existence) {
            auto *join=graph.root.get();
            while(join->children.size()==1) join=join->children.front().get();
            require(join->type==d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN,"right existence fixture lost Join");
            join->Cast<d::LogicalComparisonJoin>().join_type=std::string(scenario.sql)=="RIGHT SEMI JOIN"?
                d::JoinType::RIGHT_SEMI:d::JoinType::RIGHT_ANTI;
            graph.root->ResolveOperatorTypes();graph.types=graph.root->types;
        }
        if (scenario.full) {
            fails([&]{(void)serialize_native_hash_lineage_fragment(owner,graph);},"no direct retained output");
            continue;
        }
        const auto fragment=serialize_native_hash_lineage_fragment(owner,graph);
        const bool inner=std::string(scenario.sql)=="JOIN";
        require(fragment.preserved_join_lineage==!inner,"preserved Join capability not selected precisely");
        require(fragment.output_lineage.size()==(inner?2u:1u),"Join advertised NULL-extended or missing lineage");
        if (!inner) require(fragment.output_lineage.front().source.port==(scenario.right?2u:1u),
            "Join lineage came from unpreserved side");
        const auto sources=native_fragment_sources(*graph.root);
        for(const auto &source:sources) register_native_fragment_source(receiver,source);
        const std::string l="SELECT * FROM (VALUES (1::BIGINT),(2),(2),(NULL)) x(k)";
        const std::string r="SELECT * FROM (VALUES (2::BIGINT),(3),(NULL)) x(k)";
        const auto inputs=[&]{std::vector<NativeFragmentInput> values;
            for(const auto &source:sources) values.push_back({source,query(receiver,source.port==1?l:r)});
            return values;};
        const auto run=[&](const NativeFragment &value){auto root=restore_native_fragment(receiver,value,inputs());
            auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
            auto values=collect(*result);std::sort(values.begin(),values.end());return values;};
        const auto oracle=right_existence?"SELECT b.k FROM ("+r+") b "+
            (std::string(scenario.sql)=="RIGHT SEMI JOIN"?"SEMI JOIN":"ANTI JOIN")+" ("+l+") a ON a.k"+equality+"b.k":
            "SELECT "+select+" FROM ("+l+") a "+scenario.sql+" ("+r+") b ON a.k"+equality+"b.k";
        auto expected=collect(*receiver.Query(oracle));std::sort(expected.begin(),expected.end());
        require(run(fragment)==expected,"preserved Join proof changed unmatched/NULL/duplicate bag");
        if(!inner) {
            auto old=fragment;old.preserved_join_lineage=false;
            fails([&]{(void)run(old);},"lineage differs");
            auto forged=fragment;forged.output_lineage.front().source.port=scenario.right?1:2;
            fails([&]{(void)run(forged);},"lineage differs");
        }
        if (!scenario.right || !scenario.semi) {
            const uint32_t probe=scenario.right?2:1,build=scenario.right?1:2;
            const auto broadcast=serialize_native_broadcast_fragment(owner,graph,{build,probe},true);
            require(run(broadcast)==expected,"preserved broadcast proof changed result bag");
        }
    }
}

void join_key_capability_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource left{1,"broad-left",{{1,"k",{StorageTypeId::Double},true}}},right{2,"broad-right",left.schema};
    register_native_fragment_source(owner,native_source_definition(left));register_native_fragment_source(owner,native_source_definition(right));
    const auto sql="SELECT a.k AS ak,b.k AS bk FROM lemo_fragment_input_1() a JOIN lemo_fragment_input_2() b ON a.k IS NOT DISTINCT FROM b.k";
    auto graph=lemo::test::bind_fragment(owner,parse(owner,sql));const auto fragment=serialize_native_fragment(owner,graph);
    require(fragment.join_keys && fragment.partitioning->scope==NativePartitionScope::HashJoin,"same-type DOUBLE Join lost format17 eligibility");
    const auto sources=native_fragment_sources(*graph.root);
    // Raw fragment restore requires caller registration before deserialization;
    // production restore_native_task performs this registration itself.
    for(const auto &source:sources)register_native_fragment_source(receiver,source);
    const auto broadcast=serialize_native_broadcast_fragment(owner,graph,{fragment.partitioning->keys[1].port,fragment.partitioning->keys[0].port});
    require(broadcast.join_keys && broadcast.partitioning->scope==NativePartitionScope::BroadcastJoin,"native Broadcast proof missing");
    const std::string rows="SELECT k FROM (VALUES (0.0::DOUBLE),('-0.0'::DOUBLE),('NaN'::DOUBLE),(NULL::DOUBLE),(1.25::DOUBLE),(1.25::DOUBLE)) v(k)";
    const auto inputs=[&]{std::vector<NativeFragmentInput> result;for(const auto &source:sources)result.push_back({source,query(receiver,rows)});return result;};
    const auto execute_fragment=[&](const NativeFragment &value){try{auto root=restore_native_fragment(receiver,value,inputs());auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));auto actual=collect(*result);std::sort(actual.begin(),actual.end());return actual;}catch(const std::exception &error){throw std::runtime_error("Join key fixture scope="+std::to_string(unsigned(value.partitioning->scope))+" join_keys="+std::to_string(value.join_keys)+": "+error.what());}};
    const auto expected_sql="SELECT a.k,b.k FROM ("+rows+") a JOIN ("+rows+") b ON a.k IS NOT DISTINCT FROM b.k";auto expected=collect(*receiver.Query(expected_sql));std::sort(expected.begin(),expected.end());
    require(execute_fragment(fragment)==expected && execute_fragment(broadcast)==expected,"broad/Broadcast kernel equality changed NULL/NaN/signed-zero/duplicate bag");
    auto missing=fragment;missing.join_keys=false;fails([&]{(void)execute_fragment(missing);},"partition contract mismatch");
    const auto left_broadcast=serialize_native_broadcast_fragment(owner,graph,{fragment.partitioning->keys[0].port,fragment.partitioning->keys[1].port});
    require(execute_fragment(left_broadcast)==expected,"left broadcast changed the result bag");
    const auto complete_build = serialize_native_partitioned_nested_loop_fragment(owner, graph,
        *broadcast.partitioning->broadcast);
    require(complete_build.extended_nested_loop && !complete_build.join_keys &&
        complete_build.partitioning->scope == NativePartitionScope::PartitionedNestedLoopJoin &&
        execute_fragment(complete_build) == expected,
        "selected complete build must preserve direct equality without a Hash partition promise");
    auto mixed_partition_proof = complete_build;
    mixed_partition_proof.join_keys = true;
    fails([&] { (void)execute_fragment(mixed_partition_proof); }, "non-equi Join mixed capabilities or missing roles");
    for(const auto roles:{*broadcast.partitioning->broadcast,*left_broadcast.partitioning->broadcast}) {
        const auto retained=serialize_native_broadcast_fragment(owner,graph,roles,true);
        require(!retained.output_lineage.empty() && execute_fragment(retained)==expected,
            "broadcast probe lineage changed execution");
        for(const auto &lineage:retained.output_lineage)
            require(lineage.source.port==roles.probe_port,"broadcast advertised build-side lineage");
        auto forged=retained;forged.output_lineage[0].source.port=roles.build_port;
        fails([&]{(void)execute_fragment(forged);},"output lineage differs");
    }
    auto wrong=broadcast;wrong.partitioning->broadcast->build_port=wrong.partitioning->broadcast->probe_port;fails([&]{(void)execute_fragment(wrong);},"build/probe source mismatch");
    auto old_complete=fragment;old_complete.join_keys=false;old_complete.partitioning=NativePartitionContract{};require(execute_fragment(old_complete)==expected,"old complete-domain DOUBLE Join meaning changed");
    // The existing extended format must preserve residuals, including a
    // rejecting predicate. A legacy envelope cannot acquire that capability.
    auto computed = lemo::test::bind_fragment(owner, parse(owner,
        "SELECT a.k AS ak,b.k AS bk FROM lemo_fragment_input_1() a "
        "JOIN lemo_fragment_input_2() b ON a.k = b.k + 0.0::DOUBLE"));
    auto *root = computed.root.get();
    while (root->type == d::LogicalOperatorType::LOGICAL_PROJECTION)
        root = root->children.at(0).get();
    auto &join = root->Cast<d::LogicalComparisonJoin>();
    const auto roles = *broadcast.partitioning->broadcast;
    join.conditions.emplace_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
    auto mixed = serialize_native_partitioned_nested_loop_fragment(owner, computed, roles);
    require(mixed.extended_nested_loop && execute_fragment(mixed).empty(),
        "extended Inner Join lost its rejecting residual");
    mixed.extended_nested_loop = false;
    fails([&] { (void)execute_fragment(mixed); }, "non-equi Join has equality or arbitrary condition");
    join.conditions.erase(join.conditions.begin());
    fails([&] { (void)serialize_native_partitioned_nested_loop_fragment(owner, computed, roles); },
        "nested-loop Join residual requires an Inner or Anti equality key");
}
void codec_topn_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"codec-topn",{{7,"k",{StorageTypeId::BigInt},true},{9,"v",{StorageTypeId::BigInt},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    d::Parser parser(*owner.context);
    parser.ParseQuery("SELECT k,v AS v FROM (SELECT k,CAST(v AS HUGEINT) AS v FROM "+
        native_source_function(1)+"() ORDER BY k DESC LIMIT 3) q");
    auto plan=lemo::test::bind_fragment(owner,std::move(parser.statements.front()));
    const auto fragment=serialize_native_topn_fragment(owner,plan,NativeTopNRole::Local);
    auto storage_types=plan.types;
    for (auto &type:storage_types) type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(storage_types);schema[0].name="k";schema[1].name="v";
    auto task=native_task_fragment(fragment,{source},schema);
    require(task.format_version==32 && task.state_codec && task.topn->role==NativeTopNRole::Local,
        "local typed TopN lost its capability");
    (void)restore_native_task_plan(receiver,task);
    auto wrong=task;--wrong.topn->limit;
    fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native Top-N graph contract mismatch");
    wrong=task;wrong.format_version=5;
    fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native Top-N graph shape");
    NativeLogicalPlan reordered;
    owner.context->RunFunctionInTransaction([&] {
        reordered.root=plan.root->Copy(*owner.context);
        require(reordered.root->type==d::LogicalOperatorType::LOGICAL_PROJECTION,"codec TopN fixture lost its output projection");
        std::swap(reordered.root->expressions[0],reordered.root->expressions[1]);
        reordered.root->ResolveOperatorTypes();reordered.types=reordered.root->types;reordered.names=plan.names;
    });
    fails([&]{(void)serialize_native_topn_fragment(owner,reordered,NativeTopNRole::Local);},"codec TopN changed payload identity");
}
void seeded_generator_contracts() {
    using namespace lemo;
    for (const bool codec : {false,true}) {
        d::DuckDB database(nullptr),remote(nullptr); d::Connection owner(database),receiver(remote);
        execute(owner,"PRAGMA disable_optimizer");
        NativeTaskSource source{1,"generator-seeds",{{1,"k",{StorageTypeId::BigInt},true}}};
        register_native_fragment_source(owner,native_source_definition(source));
        auto seed=lemo::test::bind_fragment(owner,parse(owner,"SELECT 1::BIGINT AS s,3::BIGINT AS e,1::BIGINT AS step,"+
            std::string(codec?"k::HUGEINT":"k")+" AS payload FROM "+native_source_function(1)+"()"));
        NativeLogicalPlan plan;
        owner.context->RunFunctionInTransaction([&] {
            auto binder=d::Binder::CreateBinder(*owner.context);
            d::LogicalPlanStatement statement(std::move(seed.root));
            auto bound=binder->Bind(static_cast<d::SQLStatement &>(statement));
            auto &entry=d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*owner.context,"system","main","generate_series");
            auto function=entry.functions.GetFunctionByArguments(*owner.context,d::vector<d::LogicalType>(3,d::LogicalType::BIGINT));
            auto get=d::make_uniq<d::LogicalGet>(binder->GenerateTableIndex(),d::BoundTableFunction(function),nullptr,
                d::vector<d::LogicalType>(2,d::LogicalType::BIGINT),d::vector<d::Identifier>{"value","ordinality"});
            get->AddColumnId(0); get->AddColumnId(1); get->ordinality_idx=1;
            get->input_table_types=d::vector<d::LogicalType>(3,d::LogicalType::BIGINT); get->projected_input={3};
            get->children.push_back(std::move(bound.plan));get->ResolveOperatorTypes();
            const auto bindings=get->GetColumnBindings(); d::vector<d::unique_ptr<d::Expression>> fields;
            for (size_t i=0;i<bindings.size();++i) {
                d::unique_ptr<d::Expression> value=d::make_uniq<d::BoundColumnRefExpression>(get->types[i],bindings[i]);
                fields.push_back(std::move(value));plan.names.emplace_back("field"+std::to_string(i));
            }
            auto output=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
            output->children.push_back(std::move(get));output->ResolveOperatorTypes();
            plan.types=output->types;plan.root=std::move(output);
        });
        const auto fragment=serialize_native_seeded_generator_fragment(owner,plan);
        auto storage_types=plan.types;
    for (auto &type:storage_types) type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(storage_types);
        for (size_t i=0;i<schema.size();++i) schema[i].name=plan.names[i].GetIdentifierName();
        auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==(codec?42u:41u) && task.state_codec==codec,"Generator codec/domain capability lost");
        (void)restore_native_task_plan(receiver,task);
        auto old=task;old.format_version=16;
        fails([&]{(void)restore_native_task_plan(receiver,old);},"generators require complete Single domain");
        owner.context->RunFunctionInTransaction([&] {
            auto body=std::move(plan.root->children.front());auto &get=body->Cast<d::LogicalGet>();
            get.projected_input.clear();get.children.front()->expressions.resize(3);body->ResolveOperatorTypes();
            plan.root=std::move(body);plan.types=plan.root->types;plan.names={"value","ordinality"};
        });
        fails([&]{(void)serialize_native_seeded_generator_fragment(owner,plan);},"cannot reset global ordinality");
    }
}
void global_ntile_phase_contracts() {
    using namespace lemo;
    const auto directory=std::filesystem::temp_directory_path()/("lemo-ntile-phase-"+std::to_string(getpid()));
    require(std::filesystem::create_directory(directory),"GlobalRank fixture directory already exists");
    const auto integers=[](uint32_t port,const std::vector<std::string> &names) {
        NativeTaskSource source{port,"rank-"+std::to_string(port),{}};
        for (size_t i=0;i<names.size();++i)
            source.schema.push_back({uint32_t(i+1),names[i],{StorageTypeId::BigInt},false});
        return source;
    };
    const auto values=[](const Rows &rows,size_t width) {
        if (rows.empty()) {
            std::string sql="SELECT ";
            for (size_t i=0;i<width;++i) sql+=(i?",":"")+std::string("0::BIGINT");
            return sql+" WHERE false";
        }
        std::string sql="VALUES ";
        for (size_t r=0;r<rows.size();++r) {
            sql+=r?",(":"(";
            require(rows[r].size()==width,"GlobalRank fixture row width");
            for (size_t i=0;i<width;++i) {
                if (i) sql+=',';
                sql+=(rows[r][i]=="<NULL>"?"NULL":rows[r][i])+std::string("::BIGINT");
            }
            sql+=')';
        }
        return sql;
    };
    auto data=integers(1,{"k","v"});
    data.schema.front().nullable=true;
    auto local=integers(1,{"k","v","local_row","local_rank","local_dense","peer_end"});
    local.schema.front().nullable=true;
    const auto counts=integers(1,{"pid","rows","groups"});
    const auto prefix=integers(2,{"pid","before_rows","before_groups","total"});
    const std::vector<Rows> mixed={{{"<NULL>","9"},{"1","8"},{"1","7"}},{},{{"1","6"},{"2","5"}}};
    const std::vector<Rows> empty(3);
    const std::vector<std::pair<unsigned,const std::vector<Rows> *>> cases={{2,&mixed},{8,&mixed},{2,&empty}};
    for (const auto &[tiles,bucket_rows] : cases) {
        const auto &buckets=*bucket_rows;
        const auto phase=[&](NativeRankRole role,uint32_t partition,const std::vector<NativeTaskSource> &sources,
                const std::vector<Rows> &rows) {
            d::DuckDB database(nullptr),remote(nullptr);
            d::Connection owner(database),receiver(remote);
            NativeRankContract contract;
            contract.role=role;
            contract.data_columns=2;
            contract.data_port=1;
            contract.functions={{NativeRankKind::Ntile,uint64_t(tiles)}};
            if (role!=NativeRankRole::Prefix) {
                contract.keys={{0,false,true},{1,true,false}};
                contract.key_types={"duckdb-v2.0.0:BIGINT","duckdb-v2.0.0:BIGINT"};
            }
            if (role==NativeRankRole::Apply) contract.metadata_port=2;
            std::vector<NativeFragmentSource> definitions;
            std::vector<NativeFileInput> inputs;
            for (size_t i=0;i<sources.size();++i) {
                definitions.push_back(native_source_definition(sources[i]));
                register_native_fragment_source(owner,definitions.back());
                std::string sql="SELECT * FROM ("+values(rows.at(i),sources[i].schema.size())+") AS input_rows(";
                for (size_t field=0;field<sources[i].schema.size();++field) {
                    if (field) sql+=',';
                    sql+=sources[i].schema[field].name;
                }
                NativeFileInput input;
                input.port=sources[i].port;
                input.empty=rows[i].empty();
                if (!input.empty) {
                    const auto path=(directory/(std::to_string(i)+".parquet")).string();
                    execute(receiver,"COPY ("+sql+")) TO "+sql_string(path)+" (FORMAT PARQUET)");
                    input.locations.push_back(path);
                }
                inputs.push_back(std::move(input));
            }
            auto plan=native_rank_plan(owner,contract,definitions);
            const auto fragment=serialize_native_rank_fragment(owner,plan,contract);
            auto schema=native_intermediate_schema(plan.types);
            for (size_t i=0;i<schema.size();++i) {
                schema[i].name=plan.names[i].GetIdentifierName();
                schema[i].nullable=i==0 && (role==NativeRankRole::Local || role==NativeRankRole::Apply);
            }
            auto task=native_task_fragment(fragment,sources,schema);
            const auto wire=decode_native_task_fragment(encode_native_task_fragment(task));
            require(wire.rank && *wire.rank==contract &&
                (native_task_validation_class(wire)==58 || native_task_validation_class(wire)==59),
                "GlobalRank phase lost its bound keys or worker capability");
            auto restored=restore_native_task(receiver,wire,inputs);
            bind_native_task_partition(*restored,partition);
            return collect(*receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored))));
        };
        std::vector<Rows> evaluated;
        Rows summaries,input,actual;
        for (size_t i=0;i<buckets.size();++i) {
            input.insert(input.end(),buckets[i].begin(),buckets[i].end());
            evaluated.push_back(phase(NativeRankRole::Local,i,{data},{buckets[i]}));
            const auto summary=phase(NativeRankRole::Count,i,{local},{evaluated.back()});
            require(summary.size()==1 && summary.front()[0]==std::to_string(i) &&
                summary.front()[1]==std::to_string(buckets[i].size()),"GlobalRank Count lost an empty or nonempty bucket");
            summaries.push_back(summary.front());
        }
        auto offsets=phase(NativeRankRole::Prefix,0,{counts},{summaries});
        std::sort(offsets.begin(),offsets.end());
        require(offsets.size()==buckets.size(),"GlobalRank Prefix lost a Range bucket");
        size_t preceding=0;
        for (size_t i=0;i<buckets.size();++i) {
            require(offsets[i][0]==std::to_string(i) && offsets[i][1]==std::to_string(preceding) &&
                offsets[i][3]==std::to_string(input.size()),"GlobalRank Prefix has inconsistent row counts");
            preceding+=buckets[i].size();
        }
        for (size_t i=0;i<evaluated.size();++i) {
            const auto rows=phase(NativeRankRole::Apply,i,{local,prefix},{evaluated[i],offsets});
            actual.insert(actual.end(),rows.begin(),rows.end());
        }
        d::DuckDB oracle;
        d::Connection connection(oracle);
        auto expected=collect(*connection.Query("SELECT k,v,ntile("+std::to_string(tiles)+
            ") OVER (ORDER BY k NULLS FIRST,v DESC NULLS LAST) FROM ("+values(input,2)+") t(k,v)"));
        std::sort(actual.begin(),actual.end());
        std::sort(expected.begin(),expected.end());
        require(actual==expected,"GlobalRank NTILE differs from native full-window numbering");
    }
    std::filesystem::remove_all(directory);
}

void offset_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr); d::Connection owner(database),receiver(remote);
    NativeTaskSource data{1,"offset-data",{{1,"k",{StorageTypeId::BigInt},false},{2,"v",{StorageTypeId::BigInt},false}}};
    NativeTaskSource metadata{2,"offset-prefix",{{1,"pid",{StorageTypeId::BigInt},false},{2,"skip",{StorageTypeId::BigInt},false}}};
    register_native_fragment_source(owner,native_source_definition(data));
    register_native_fragment_source(owner,native_source_definition(metadata));
    for(const auto role:{NativeOffsetRole::Count,NativeOffsetRole::Prefix,NativeOffsetRole::Apply}) {
        NativeOffsetContract contract;contract.role=role;contract.offset=4;contract.data_port=1;
        std::vector<NativeTaskSource> sources{data};
        if(role==NativeOffsetRole::Apply) {contract.metadata_port=2;contract.keys={{0,false,false}};
            contract.key_types={"duckdb-v2.0.0:BIGINT"};sources.push_back(metadata);}
        std::vector<NativeFragmentSource> definitions;for(const auto &source:sources)definitions.push_back(native_source_definition(source));
        auto plan=native_offset_plan(owner,contract,definitions);
        NativeFragment fragment;
        try {fragment=serialize_native_offset_fragment(owner,plan,contract);}
        catch(const std::exception &error) {throw std::runtime_error("Offset role "+std::to_string(unsigned(role))+": "+error.what());}
        auto storage_types=plan.types;
    for (auto &type:storage_types) type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(storage_types);for(size_t i=0;i<schema.size();++i){schema[i].nullable=false;schema[i].name=fragment.names[i];}
        auto task=native_task_fragment(fragment,sources,schema);
        require(task.offset && *task.offset==contract && native_task_validation_class(task)==53,"Offset phase envelope lost proof");
        auto decoded=decode_native_task_fragment(encode_native_task_fragment(task));
        require(same_native_task_fragment(decoded,task),"Offset text roundtrip changed contract");
        (void)restore_native_task_plan(receiver,task);

        std::vector<NativeFragmentInput> inputs;
        inputs.push_back({definitions[0],query(receiver,role==NativeOffsetRole::Prefix?
            "SELECT * FROM (VALUES (2::BIGINT,3::BIGINT),(7::BIGINT,2::BIGINT),(9::BIGINT,8::BIGINT)) t(k,v)":
            "SELECT * FROM (VALUES (5::BIGINT,50::BIGINT),(1::BIGINT,10::BIGINT),(3::BIGINT,30::BIGINT)) t(k,v)")});
        if(role==NativeOffsetRole::Apply)inputs.push_back({definitions[1],query(receiver,"SELECT * FROM (VALUES (2::BIGINT,4::BIGINT),(7::BIGINT,1::BIGINT),(9::BIGINT,0::BIGINT)) t(pid,skip)")});
        auto restored=restore_native_fragment(receiver,fragment,inputs);
        bind_native_task_partition(*restored,7);
        struct PartitionMarkers : d::LogicalOperatorVisitor {
            size_t count=0;
            d::unique_ptr<d::Expression> VisitReplace(d::BoundFunctionExpression &call,d::unique_ptr<d::Expression> *) override {
                count+=native_task_partition_identity(call);return nullptr;
            }
        } markers;
        markers.VisitOperator(*restored);require(markers.count==0,"Task partition callback survived binding");
        auto actual=collect(*receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored))));
        if(role==NativeOffsetRole::Count) {
            require(actual==Rows{{"7","3"}},"Offset COUNT task identity/cardinality mismatch");
            d::Connection missing(remote);register_native_fragment_source(missing,definitions[0]);
            std::vector<NativeFragmentInput> no_context;no_context.push_back({definitions[0],query(missing,"SELECT 1::BIGINT AS k,2::BIGINT AS v")});
            fails([&]{(void)run(missing,fragment,no_context);},"context missing");
        }
        if(role==NativeOffsetRole::Prefix) {std::sort(actual.begin(),actual.end());require(actual==Rows{{"2","4"},{"7","1"},{"9","0"}},"Offset prefix formula mismatch");}
        if(role==NativeOffsetRole::Apply)require(actual==Rows{{"3","30"},{"5","50"}},"Offset local ordered truncation mismatch");
        auto wrong=fragment;
        if(role==NativeOffsetRole::Prefix) {
            std::vector<NativeFragmentInput> many;many.push_back({definitions[0],query(receiver,"SELECT * FROM (VALUES (2::BIGINT,9223372036854775807::BIGINT),(7::BIGINT,9223372036854775807::BIGINT),(9::BIGINT,0::BIGINT)) t(k,v)")});
            auto huge=run(receiver,fragment,many);
            std::sort(huge.begin(),huge.end());require(huge==Rows{{"2","4"},{"7","0"},{"9","0"}},"Offset prefix overflowed signed 64-bit totals");
            ++wrong.offset->offset;fails([&]{(void)restore_native_fragment(receiver,wrong,inputs);},"fixed formula");}
        if(role==NativeOffsetRole::Apply) {wrong.offset->keys[0].descending=true;fails([&]{(void)restore_native_fragment(receiver,wrong,inputs);},"sort differs");}
        auto old=task;old.format_version=2;old.offset.reset();old.window=false;old.window_frames=false;
        bool rejected=false;try{(void)restore_native_task_plan(receiver,old);}catch(const std::exception &){rejected=true;}
        require(rejected,"Offset body was admitted under an old capability");
    }
}
void local_pipeline_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr); d::Connection owner(database),receiver(remote);
    execute(owner,"PRAGMA disable_optimizer");
    NativeTaskSource source{1,"local-slice",{{7,"k",{StorageTypeId::BigInt},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    const auto scan=native_source_function(1)+"()";
    for (const auto &sql : {"SELECT k FROM "+scan+" LIMIT 5", "SELECT k+1 AS k FROM "+scan+" ORDER BY k DESC",
        "SELECT k FROM "+scan+" ORDER BY k LIMIT 5",
        "SELECT CAST(k AS HUGEINT) AS k FROM "+scan+" LIMIT 5"}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        auto fragment=serialize_native_local_pipeline_fragment(owner,plan);
        auto storage_types=plan.types;
    for (auto &type:storage_types) type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(storage_types); schema.front().name="k";
        auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==(fragment.state_codec?40u:39u) && task.state_codec==fragment.state_codec && task.partitioning.scope==NativePartitionScope::RowLocal,"local pipeline lost proof");
        (void)restore_native_task_plan(receiver,task);
        auto wrong=task; wrong.format_version=fragment.state_codec?3:2; wrong.state_codec=false;
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native fragment partition contract mismatch");
    }
    for (const auto &sql : {"SELECT k FROM "+scan+" LIMIT 5 OFFSET 1", "SELECT k FROM "+scan+" OFFSET 1",
        "SELECT COUNT(*) FROM "+scan, "SELECT k FROM "+scan}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql)); bool rejected=false;
        try {(void)serialize_native_local_pipeline_fragment(owner,plan);} catch(const std::invalid_argument &) {rejected=true;}
        require(rejected,"local pipeline admitted unproved global body or nonzero offset");
    }
}
void full_outer_stage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"full-bnlj-row-instances",{{1,"k",{StorageTypeId::BigInt},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    execute(owner,"PRAGMA disable_optimizer");
    const auto scan=native_source_function(1)+"()";
    auto number_plan=[&] {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT k FROM "+scan));
        // Source SELECT already owns table indexes; choose a disjoint fixture index.
        auto window=d::make_uniq<d::LogicalWindow>(d::TableIndex(100000));
        window->expressions.push_back(native_full_join_row_number(owner));
        window->children.push_back(std::move(plan.root));window->ResolveOperatorTypes();
        plan.root=std::move(window);plan.types=plan.root->types;plan.names={"k","row_id"};return plan;
    };
    auto plan=number_plan();
    const auto numbered=serialize_native_full_outer_stage_fragment(owner,plan,1);
    auto schema=native_intermediate_schema(plan.types);schema[0].name="k";schema[1].name="row_id";schema[1].nullable=false;
    const auto task=native_task_fragment(numbered,{source},schema);
    require(task.format_version==95 && native_task_validation_class(task)==106,"Full numbering lost exact qualification");
    (void)restore_native_task_plan(receiver,task);
    // Each restore must bind its canonical builtin before acquiring the restore transaction.
    // Repeat on the same connection as well as an independent receiver; no nested context lock.
    for(unsigned replay=0;replay<2;++replay) {
        d::Connection fresh(remote);
        for(auto *target:{&receiver,&fresh}) {
            auto restored=restore_native_task_plan(*target,task);
            require(restored.root && restored.root->types==plan.root->types,
                "Full numbering replay changed its complete typed output");
        }
    }
    for(const auto &input:{std::string("SELECT * FROM (VALUES (7::BIGINT),(7),(NULL)) t(k)"),std::string("SELECT NULL::BIGINT AS k WHERE false")}) {
        std::vector<NativeFragmentInput> inputs;
        inputs.push_back({native_source_definition(source),query(receiver,input)});
        auto rows=run(receiver,numbered,inputs);
        require(rows.size()==(input.find("false")==std::string::npos?3u:0u),"numbering lost empty/duplicate row instances");
        std::set<std::string> ids;for(const auto &row:rows)require(row.size()==2 && row[1]!="NULL" && ids.insert(row[1]).second,
            "numbering reused an identity for distinct build occurrences");
    }
    auto ordered=number_plan();
    auto &function=ordered.root->expressions[0]->Cast<d::BoundWindowExpression>();
    function.WindowEndMutable()=d::WindowBoundary::UNBOUNDED_FOLLOWING;
    fails([&]{serialize_native_full_outer_stage_fragment(owner,ordered,1);},"Full BNLJ numbering changed");
    auto matched=lemo::test::bind_fragment(owner,parse(owner,"SELECT k FROM "+scan+" WHERE k IS NOT NULL GROUP BY k"));
    const auto matchset=serialize_native_full_outer_stage_fragment(owner,matched,2);
    auto match_schema=native_intermediate_schema(matched.types);match_schema[0].name="k";match_schema[0].nullable=false;
    const auto match_task=native_task_fragment(matchset,{source},match_schema);
    require(match_task.format_version==96 && native_task_validation_class(match_task)==106,"Full match set lost exact qualification");
    (void)restore_native_task_plan(receiver,match_task);
    std::vector<NativeFragmentInput> match_inputs;
    match_inputs.push_back({native_source_definition(source),query(receiver,"SELECT * FROM (VALUES (9::BIGINT),(9),(NULL),(2)) t(k)")});
    auto rows=run(receiver,matchset,match_inputs);
    std::sort(rows.begin(),rows.end());require(rows==Rows{{"2"},{"9"}},"match set lost global DISTINCT or NULL-marker removal");
    std::vector<NativeFragmentInput> empty_inputs;
    empty_inputs.push_back({native_source_definition(source),query(receiver,"SELECT NULL::BIGINT AS k WHERE false")});
    require(run(receiver,matchset,empty_inputs).empty(),
        "empty stream created a spurious matched build identity");
    auto missing_filter=lemo::test::bind_fragment(owner,parse(owner,"SELECT k FROM "+scan+" GROUP BY k"));
    fails([&]{serialize_native_full_outer_stage_fragment(owner,missing_filter,2);},"Full BNLJ match set requires NULL-marker removal");
    auto cross=numbered;cross.full_outer_stage=2;
    std::vector<NativeFragmentInput> cross_inputs;
    cross_inputs.push_back({native_source_definition(source),query(receiver,"SELECT 1::BIGINT AS k")});
    fails([&]{restore_native_fragment(receiver,cross,cross_inputs);},"Full BNLJ phase mixed capabilities");
}

void partial_group_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"local-groups",{{7,"k",{StorageTypeId::BigInt},true},{9,"v",{StorageTypeId::BigInt},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    auto grouped=[&](const std::string &sql) {
        d::Parser parser(*owner.context);parser.ParseQuery(sql);
        return lemo::test::bind_fragment(owner,std::move(parser.statements.front()));
    };
    auto plan=grouped("SELECT k,v FROM "+native_source_function(1)+"() GROUP BY k,v");
    auto fragment=serialize_native_partial_groups_fragment(owner,plan);
    auto storage_types=plan.types;
    for (auto &type:storage_types) type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(storage_types);schema[0].name="k";schema[1].name="v";
    auto task=native_task_fragment(fragment,{source},schema);
    require(task.format_version==46 && task.partitioning.scope==NativePartitionScope::PartialGroups,"local group proof missing");
    (void)restore_native_task_plan(receiver,task);
    auto complete=task;complete.partitioning.scope=NativePartitionScope::Single;complete.format_version=2;
    (void)restore_native_task_plan(receiver,complete);
    auto count=grouped("SELECT k,count(*) AS n FROM "+native_source_function(1)+"() GROUP BY k");
    fails([&]{(void)serialize_native_partial_groups_fragment(owner,count);},"invalid local grouping graph");
    auto projected=grouped("SELECT k+1 AS k,v FROM "+native_source_function(1)+"() GROUP BY k,v");
    fails([&]{(void)serialize_native_partial_groups_fragment(owner,projected);},"invalid local grouping graph");
    const auto counted=serialize_native_fragment(owner,count);
    auto forged=task;forged.payload=counted.payload;
    fails([&]{(void)restore_native_task_plan(receiver,forged);},"invalid local grouping graph");
}
void set_partition_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr), remote(nullptr);d::Connection owner(database),receiver(remote);
    const StorageSchema fields{{7,"k",{StorageTypeId::BigInt},true},{9,"v",{StorageTypeId::BigInt},true}};
    NativeTaskSource left{1,"set-left",fields},right{2,"set-right",fields};
    register_native_fragment_source(owner,native_source_definition(left));
    register_native_fragment_source(owner,native_source_definition(right));
    for(const auto &operation:{"EXCEPT","EXCEPT ALL","INTERSECT","INTERSECT ALL"}) for(unsigned layout:{0u,1u,2u}) {
        d::Parser parser(*owner.context);
        const std::string projection=layout==2?"CAST(k AS HUGEINT) AS k,v":layout==1?"k,CAST(v AS HUGEINT) AS v":"k,v";
        parser.ParseQuery("SELECT "+projection+" FROM "+native_source_function(1)+"() "+operation+" SELECT "+projection+" FROM "+native_source_function(2)+"()");
        auto plan=lemo::test::bind_fragment(owner,std::move(parser.statements[0]));
        // Binding DISTINCT set operations introduces an outer deduplication.
        // This fixture isolates the Set node just as the PP region boundary does.
        while(plan.root->type!=d::LogicalOperatorType::LOGICAL_EXCEPT && plan.root->type!=d::LogicalOperatorType::LOGICAL_INTERSECT) {
            require(plan.root->children.size()==1,"Set fixture has no unary path to its operation");
            auto child=std::move(plan.root->children.front());plan.root=std::move(child);
        }
        plan.types=plan.root->types;
        const auto fragment=serialize_native_fragment(owner,plan);
        auto wire_types=plan.types;
        for(auto &type:wire_types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(wire_types);schema[0].name="k";schema[1].name="v";
        auto task=native_task_fragment(fragment,{left,right},schema);
        require(task.format_version==30 && task.partitioning.scope==NativePartitionScope::HashSet,
            "Set operation lost its two-sided distribution proof");
        (void)restore_native_task_plan(receiver,task);
        for(const auto &key:task.partitioning.keys)
            require(key.field==(layout==2?9u:7u),"Set did not select the first legal tuple field");
        auto wrong=task;for(auto &key:wrong.partitioning.keys)key.field=layout==2?7:9;
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
        auto old=task;old.format_version=11;
        fails([&]{validate_native_task_fragment(old);},"HashSet requires format30");
    }
    d::Parser parser(*owner.context);
    parser.ParseQuery("SELECT DISTINCT k,CAST(v AS HUGEINT) AS v FROM "+native_source_function(1)+"()");
    auto distinct=lemo::test::bind_fragment(owner,std::move(parser.statements[0]));
    const auto fragment=serialize_native_fragment(owner,distinct);
    auto wire_types=distinct.types;
    for(auto &type:wire_types)type=native_boundary_vector_type(type);
    auto schema=native_intermediate_schema(wire_types);schema[0].name="k";schema[1].name="v";
    const auto task=native_task_fragment(fragment,{left},schema);
    require(task.format_version==30 && task.state_codec && task.partitioning.scope==NativePartitionScope::HashDistinct,
        "codec Distinct lost its complete tuple proof");
    (void)restore_native_task_plan(receiver,task);
    auto missing=task;missing.state_codec=false;
    fails([&]{validate_native_task_fragment(missing);},"format30 requires");
    for(bool ordered:{false,true}) {
        const auto sql=std::string("SELECT DISTINCT ")+(ordered?"ON (k,v) ":"")+
            "k,v FROM (SELECT CAST(k AS HUGEINT) AS k,v FROM "+native_source_function(1)+"()) x";
        auto later=lemo::test::bind_fragment(owner,parse(owner,sql));
        const auto encoded=ordered?serialize_native_ordered_distinct_fragment(owner,later):serialize_native_fragment(owner,later);
        require(encoded.partitioning && encoded.partitioning->scope==NativePartitionScope::HashDistinct &&
            encoded.partitioning->keys.size()==1 && encoded.partitioning->keys[0].field==1,
            "Distinct did not select its later legal target");
        auto later_types=later.types;
        for(auto &type:later_types)type=native_boundary_vector_type(type);
        auto later_schema=native_intermediate_schema(later_types);
        for(size_t i=0;i<later_schema.size();++i)later_schema[i].name=encoded.names.at(i);
        const auto later_task=native_task_fragment(encoded,{left},later_schema);
        require(later_task.format_version==(ordered?36u:30u),"codec Distinct changed ordered selection capability");
        (void)restore_native_task_plan(receiver,later_task);
        auto forged=later_task;forged.partitioning.keys.front().field=7;
        fails([&]{(void)restore_native_task_plan(receiver,forged);},"partition contract mismatch");
    }

}
void composite_set_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    configure_native_planning_kernel(d::DBConfig::GetConfig(*owner.context));
    NativeTaskSource left{1,"tuple-set-left",{{7,"k",{},true},{9,"v",{StorageTypeId::Varchar},true}}};
    auto right=left;right.port=2;right.identity="tuple-set-right";
    register_native_fragment_source(owner,native_source_definition(left));register_native_fragment_source(owner,native_source_definition(right));
    for(bool except:{false,true})for(bool all:{false,true}) {
        const auto sql="SELECT k,v FROM "+native_source_function(1)+"() "+(except?"EXCEPT":"INTERSECT")+(all?" ALL ":" ")+"SELECT k,v FROM "+native_source_function(2)+"()";
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        // Match the PP region cut: DISTINCT-set binding retains a separate
        // outer deduplication, whose whole-query behavior is tested end to end.
        while(plan.root->type!=d::LogicalOperatorType::LOGICAL_EXCEPT && plan.root->type!=d::LogicalOperatorType::LOGICAL_INTERSECT) {
            require(plan.root->children.size()==1,"Set tuple fixture has no unary path to its operation");
            auto child=std::move(plan.root->children.front());plan.root=std::move(child);
        }
        plan.types=plan.root->types;
        const auto fragment=serialize_native_composite_set_fragment(owner,plan);
        auto schema=native_intermediate_schema(plan.types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{left,right},schema);
        require(task.format_version==59 && native_task_validation_class(task)==70 && task.partitioning.keys.size()==4,"Set tuple lost capability");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto bad=task;std::swap(bad.partitioning.keys[0],bad.partitioning.keys[1]);
        fails([&]{validate_native_task_fragment(bad);},"composite Set tuple position/type mismatch");
        std::swap(bad.partitioning.keys[2],bad.partitioning.keys[3]);
        fails([&]{(void)restore_native_task_plan(receiver,bad);},"partition contract mismatch");
        bad=task;bad.partitioning.keys.pop_back();fails([&]{validate_native_task_fragment(bad);},"composite Set");
        bad=task;bad.format_version=30;fails([&]{validate_native_task_fragment(bad);},"native partition key count");
    }
    auto fallback=lemo::test::bind_fragment(owner,parse(owner,"SELECT CAST(k AS HUGEINT) wide,v FROM "+native_source_function(1)+"() EXCEPT ALL SELECT CAST(k AS HUGEINT),v FROM "+native_source_function(2)+"()"));
    bool found=false;
    for(const auto &entry:native_distribution_requirements(*fallback.root,3,false,false,false,false,true)) {
        auto *node=fallback.root.get();for(auto side:entry.path)node=node->children[side].get();
        if(node->type!=d::LogicalOperatorType::LOGICAL_EXCEPT)continue;found=true;
        for(const auto &demand:entry.children)require(demand.kind==NativeDistributionKind::Hash && demand.key_fields.empty() && demand.key_field==1,
            "unsupported Set tuple lost matching single-key fallback");
    }
    require(found,"Set fallback fixture lost operator");
}

void composite_distinct_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    configure_native_planning_kernel(d::DBConfig::GetConfig(*owner.context));
    NativeTaskSource source{1,"tuple-distinct",{{7,"k",{},true},{9,"v",{StorageTypeId::Varchar},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for(bool ordered:{false,true})for(bool reverse:{false,true}) {
        const auto keys=std::string(reverse?"v,k":"k,v");
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT DISTINCT "+(ordered?"ON ("+keys+") ":"")+keys+
            (ordered?",CAST(k AS HUGEINT) wide":"")+" FROM "+native_source_function(1)+"()"));
        const auto fragment=ordered?serialize_native_ordered_distinct_fragment(owner,plan,true):serialize_native_composite_distinct_fragment(owner,plan);
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==(ordered?58u:57u) && native_task_validation_class(task)==(ordered?69u:68u) && task.partitioning.keys.size()==2,"Distinct tuple lost capability");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto bad=task;std::swap(bad.partitioning.keys[0],bad.partitioning.keys[1]);
        fails([&]{(void)restore_native_task_plan(receiver,bad);},"partition contract mismatch");
        bad=task;bad.partitioning.keys.resize(1);fails([&]{validate_native_task_fragment(bad);},"composite Distinct");
        bad=task;bad.format_version=ordered?36:7;fails([&]{validate_native_task_fragment(bad);},ordered?"partitioned DISTINCT ON":"native partition key count");
    }
    auto fallback=lemo::test::bind_fragment(owner,parse(owner,"SELECT DISTINCT CAST(k AS HUGEINT) wide,v FROM "+native_source_function(1)+"()"));
    bool found=false;
    for(const auto &entry:native_distribution_requirements(*fallback.root,3,false,false,false,true)) {
        auto *node=fallback.root.get();for(auto side:entry.path)node=node->children[side].get();
        if(node->type!=d::LogicalOperatorType::LOGICAL_DISTINCT)continue;
        const auto &demand=entry.children[0];found=true;
        require(demand.kind==NativeDistributionKind::Hash && demand.key_fields.empty() && demand.key_field==1,
            "unsupported Distinct tuple lost legal single-key fallback");
    }
    require(found,"Distinct fallback fixture lost operator");
}

void dedup_lineage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource left{1,"dedup-left",{{7,"k",{},true},{9,"v",{},true}}};auto right=left;right.port=2;right.identity="dedup-right";
    for(const auto &source:{left,right})register_native_fragment_source(owner,native_source_definition(source));
    for(unsigned mode=0;mode<5;++mode) {
        const std::string operation=mode==1?" INTERSECT ALL ":mode==2?" EXCEPT ALL ":mode==3?" INTERSECT ":" EXCEPT ";
        auto plan=lemo::test::bind_fragment(owner,parse(owner,mode==0?"SELECT DISTINCT v,k FROM "+native_source_function(1)+"()":
            "SELECT v,k FROM "+native_source_function(1)+"()"+operation+"SELECT v,k FROM "+native_source_function(2)+"()"));
        if(mode) {
            while(plan.root->type!=d::LogicalOperatorType::LOGICAL_EXCEPT && plan.root->type!=d::LogicalOperatorType::LOGICAL_INTERSECT) {
                require(plan.root->children.size()==1,"Set lineage fixture lost operation");auto child=std::move(plan.root->children.front());plan.root=std::move(child);
            }
            plan.types=plan.root->types;
        }
        auto fragment=mode?serialize_native_composite_set_fragment(owner,plan):serialize_native_composite_distinct_fragment(owner,plan);
        attach_native_dedup_lineage(fragment,plan);
        auto schema=native_intermediate_schema(plan.types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto sources=mode?std::vector<NativeTaskSource>{left,right}:std::vector<NativeTaskSource>{left};
        const auto task=native_task_fragment(fragment,sources,schema);
        require(task.format_version==63 && native_task_validation_class(task)==74 && task.output_lineage.size()==2 &&
            task.output_lineage.front().source==NativeHashKey{1,9},"dedup output lost original left-column identity");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto wrong=task;wrong.output_lineage.front().source.field=7;
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"lineage");
        wrong=task;wrong.output_lineage.clear();fails([&]{validate_native_task_fragment(wrong);},"dedup lineage");
        wrong=task;wrong.format_version=mode?59:57;fails([&]{validate_native_task_fragment(wrong);},"composite");
        if(mode) {
            wrong=task;wrong.output_lineage.front().source.port=2;
            fails([&]{validate_native_task_fragment(wrong);},"dedup lineage");
        }
    }
    {
        d::DuckDB wide_db(nullptr),wide_remote(nullptr);d::Connection wide(wide_db),wide_receiver(wide_remote);
        NativeFragmentSource a{1,"dedup-wide-left",{"k","v"},{d::LogicalType::HUGEINT,d::LogicalType::BIGINT}};
        auto b=a;b.port=2;b.identity="dedup-wide-right";
        for(const auto &source:{a,b})register_native_fragment_source(wide,source);
        NativeTaskSource wa{1,a.identity,{{7,"k",{StorageTypeId::Uuid},true},{9,"v",{},true}}};auto wb=wa;wb.port=2;wb.identity=b.identity;
        for(bool set:{false,true}) {
            auto graph=lemo::test::bind_fragment(wide,parse(wide,set?"SELECT k,v FROM "+native_source_function(1)+"() EXCEPT ALL SELECT k,v FROM "+native_source_function(2)+"()":
                "SELECT DISTINCT k,v FROM "+native_source_function(1)+"()"));
            if(set)while(graph.root->type!=d::LogicalOperatorType::LOGICAL_EXCEPT) {
                require(graph.root->children.size()==1,"wide Set fixture lost operation");auto child=std::move(graph.root->children.front());graph.root=std::move(child);
            }
            graph.types=graph.root->types;auto encoded=serialize_native_fragment(wide,graph);attach_native_dedup_lineage(encoded,graph);
            auto storage=graph.types;for(auto &type:storage)type=native_boundary_vector_type(type);
            auto schema=native_intermediate_schema(storage);for(size_t i=0;i<schema.size();++i)schema[i].name=encoded.names[i];
            const auto task=native_task_fragment(encoded,set?std::vector<NativeTaskSource>{wa,wb}:std::vector<NativeTaskSource>{wa},schema);
            require(task.state_codec && task.partitioning.keys.size()==(set?2u:1u) && task.output_lineage.size()==2,
                "wide payload lost legal scalar-route output proof");
            (void)restore_native_task_plan(wide_receiver,task);
        }
    }
    auto ordered=lemo::test::bind_fragment(owner,parse(owner,"SELECT DISTINCT ON(k,v) k,v FROM "+native_source_function(1)+"()"));
    auto encoded=serialize_native_ordered_distinct_fragment(owner,ordered,true);
    fails([&]{attach_native_dedup_lineage(encoded,ordered);},"ordinary DISTINCT or Set");
}

void window_lineage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"window-lineage",{{7,"k",{},true},{9,"v",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for(bool tuple:{false,true})for(bool wide:{false,true}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT v AS renamed,k,"+std::string(wide?"sum(v)":"count(*)")+
            " OVER (PARTITION BY k"+(tuple?",v":"")+" ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) n FROM "+native_source_function(1)+"()"));
        auto fragment=tuple?serialize_native_composite_window_fragment(owner,plan):serialize_native_fragment(owner,plan);
        attach_native_window_lineage(fragment,plan);
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==61 && native_task_validation_class(task)==72 && task.output_lineage.size()==2 &&
            task.partitioning.keys.size()==(tuple?2u:1u),"Window lost original-column proof/capability");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto wrong=task;wrong.output_lineage.front().source.field=7;
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"lineage");
        wrong=task;wrong.output_lineage.clear();fails([&]{validate_native_task_fragment(wrong);},"Window lineage");
        wrong=task;wrong.format_version=tuple?55:29;fails([&]{validate_native_task_fragment(wrong);},tuple?"composite Window":"format29");
        if(!wide) {
            wrong=task;wrong.output_lineage.push_back({schema.back().id,{1,7}});
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"lineage");
        }
    }
    auto only_window=lemo::test::bind_fragment(owner,parse(owner,"SELECT count(*) OVER (PARTITION BY k) n FROM "+native_source_function(1)+"()"));
    auto fragment=serialize_native_fragment(owner,only_window);
    fails([&]{attach_native_window_lineage(fragment,only_window);},"Window lineage");
}

// The typed Window body owns both its actual input Sort and its complete
// output-order restoration. No generic Order-to-row-local inference is needed.
d::LogicalOperator &ordered_window_body(d::LogicalOperator &root) {
    auto *node=&root;size_t orders=0;
    while(node->type==d::LogicalOperatorType::LOGICAL_PROJECTION ||
            node->type==d::LogicalOperatorType::LOGICAL_FILTER || node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
        require(node->children.size()==1,"ordered Window wrapper lost unary arity");
        if(node->type==d::LogicalOperatorType::LOGICAL_ORDER_BY) {
            ++orders;
            require(node->GetColumnBindings()==node->children[0]->GetColumnBindings() &&
                node->types==node->children[0]->types,"Window Order changed its full input layout");
        }
        node=node->children[0].get();
    }
    require(orders>0 && node->type==d::LogicalOperatorType::LOGICAL_WINDOW && node->children.size()==1,
        "codec fixture lost real Order/P/F above Window");
    return *node;
}
void add_codec_order(d::unique_ptr<d::LogicalOperator> &child) {
    const auto bindings=child->GetColumnBindings();d::vector<d::BoundOrderByNode> keys;
    require(!bindings.empty() && bindings.size()==child->types.size(),"codec Order fixture requires complete actual bindings");
    for(size_t i=0;i<bindings.size();++i)
        keys.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_FIRST,
            d::make_uniq<d::BoundColumnRefExpression>(child->types[i],bindings[i]));
    auto ordered=d::make_uniq<d::LogicalOrder>(std::move(keys));ordered->children.push_back(std::move(child));
    ordered->ResolveOperatorTypes();child=std::move(ordered);
}
void ordered_hash_window_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    configure_native_planning_kernel(d::DBConfig::GetConfig(*owner.context));
    NativeTaskSource source{1,"ordered-hash-window",{{7,"k",{},true},{9,"v",{},true},{11,"payload",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    const auto make=[&](const std::string &partitions,const std::string &function) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT k,v,payload,n FROM (SELECT k,v,payload,"+function+
            "() OVER (PARTITION BY "+partitions+" ORDER BY v DESC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) n FROM "+
            native_source_function(1)+"()) w WHERE n>1 ORDER BY k ASC NULLS FIRST,v DESC NULLS FIRST,payload ASC NULLS LAST"));
        auto &window=ordered_window_body(*plan.root);
        // Use the exact immediate-child bindings, as the real Window body
        // compiler does. Keep required partition/order keys first and append
        // every payload occurrence as a stronger tail.
        const auto &function_expression=window.expressions.front()->Cast<d::BoundWindowExpression>();
        d::vector<d::BoundOrderByNode> keys;
        for(const auto &partition:function_expression.Partitions())
            keys.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_FIRST,partition->Copy());
        for(const auto &order:function_expression.OrderBy())keys.push_back(order.Copy());
        const auto bindings=window.children[0]->GetColumnBindings();
        for(size_t i=0;i<bindings.size();++i)
            keys.emplace_back(d::OrderType::ASCENDING,d::OrderByNullType::NULLS_LAST,
                d::make_uniq<d::BoundColumnRefExpression>(window.children[0]->types[i],bindings[i]));
        auto sorted=d::make_uniq<d::LogicalOrder>(std::move(keys));sorted->children.push_back(std::move(window.children[0]));
        sorted->ResolveOperatorTypes();window.children[0]=std::move(sorted);plan.root->ResolveOperatorTypes();
        return plan;
    };
    const auto schema=[](const NativeLogicalPlan &plan,const NativeFragment &fragment) {
        auto output=native_intermediate_schema(plan.types);
        for(size_t i=0;i<output.size();++i)output[i].name=fragment.names[i];
        return output;
    };
    for(const auto &function:std::vector<std::string>{"row_number","rank","dense_rank"})
        for(const auto &tuple:std::vector<std::pair<std::string,std::vector<uint32_t>>>{{"k",{0}},{"v,k",{1,0}},{"k,k,v",{0,0,1}}}) {
            auto plan=make(tuple.first,function);const bool composite=tuple.second.size()>1;
            const auto fragment=composite?serialize_native_composite_window_fragment(owner,plan):serialize_native_fragment(owner,plan);
            require(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashWindow &&
                fragment.partitioning->keys.size()==tuple.second.size(),"ordered Window lost its actual complete routing tuple");
            for(size_t i=0;i<tuple.second.size();++i)
                require(fragment.partitioning->keys[i]==NativeHashKey{1,tuple.second[i]},
                    "ordered Window inferred a key from outer Sort/output rather than its actual Window input");
            const auto task=native_task_fragment(fragment,{source},schema(plan,fragment));
            require(task.format_version==(composite?55u:8u) && native_task_validation_class(task)==(composite?66u:14u) &&
                task.window && !task.window_frames && !task.composition && !task.state_codec && task.output_lineage.empty(),
                "ordered ranking Window changed original codec flags or acquired another family/lineage protocol");
            for(size_t i=0;i<tuple.second.size();++i)
                require(task.partitioning.keys[i]==NativeHashKey{1,source.schema[tuple.second[i]].id},
                    "ordered Window confused source ordinals with Task field identities");
            const auto wire=encode_native_task_fragment(task);
            require(encode_native_task_fragment(decode_native_task_fragment(wire))==wire,"ordered Window wire roundtrip changed");
            auto restored=restore_native_task_plan(receiver,decode_native_task_fragment(wire));
            auto &actual=ordered_window_body(*restored.root);
            require(actual.children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY &&
                actual.children[0]->GetColumnBindings()==actual.children[0]->children[0]->GetColumnBindings() &&
                actual.children[0]->types==actual.children[0]->children[0]->types && restored.types==plan.types,
                "cross-DB restore lost actual inner Sort/full layout or output-order restoration");
            const auto requirements=native_distribution_requirements(*restored.root,3,false,false,composite);
            bool hash=false,conservative_order=false;
            for(const auto &entry:requirements) {
                auto *op=restored.root.get();for(auto side:entry.path)op=op->children[side].get();
                if(op->type==d::LogicalOperatorType::LOGICAL_WINDOW)
                    hash=entry.children[0].kind==NativeDistributionKind::Hash &&
                        (!composite || entry.children[0].key_fields.size()==tuple.second.size());
                if(op->type==d::LogicalOperatorType::LOGICAL_ORDER_BY)
                    conservative_order=conservative_order || entry.children[0].kind==NativeDistributionKind::Single;
            }
            require(hash && conservative_order,"Window codec weakened generic Order demands instead of qualifying the actual Window");
            auto wrong=task;wrong.partitioning.keys.front().field=11;
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
            wrong=task;wrong.partitioning.keys.front().port=99;
            fails([&]{validate_native_task_fragment(wrong);},"native partition source");
            wrong=task;wrong.output_schema.back().type={StorageTypeId::Varchar};
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native I/O output schema mismatch");
            wrong=task;wrong.sources[0].schema[0].type={StorageTypeId::Varchar};
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native I/O source schema mismatch");
            if(composite) {
                wrong=task;std::swap(wrong.partitioning.keys.front(),wrong.partitioning.keys.back());
                fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
                wrong=task;wrong.partitioning.keys.resize(1);
                fails([&]{validate_native_task_fragment(wrong);},"composite Window requires");
            } else {
                wrong=task;wrong.partitioning={NativePartitionScope::RowLocal,{}};
                fails([&]{validate_native_task_fragment(wrong);},"window graph requires complete Single or HashWindow domain");
                // Single is an intentionally legal conservative domain.
                wrong=task;wrong.partitioning={NativePartitionScope::Single,{}};
                (void)restore_native_task_plan(receiver,wrong);
            }
        }
    auto retained=make("k","rank");
    auto retained_fragment=serialize_native_fragment(owner,retained);
    attach_native_window_lineage(retained_fragment,retained);
    const auto retained_task=native_task_fragment(retained_fragment,{source},schema(retained,retained_fragment));
    const std::vector<NativeOutputLineage> expected_lineage{
        {retained_task.output_schema[0].id,{1,7}},
        {retained_task.output_schema[1].id,{1,9}},
        {retained_task.output_schema[2].id,{1,11}}};
    require(retained_task.output_lineage==expected_lineage,
        "ordered Window lost unchanged input columns or attributed the computed rank to an input");
    (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(retained_task)));

    for(int invalid_wrapper=0;invalid_wrapper<3;++invalid_wrapper) {
        auto plan=make("k","rank");
        if(invalid_wrapper==1) {
            auto &window=ordered_window_body(*plan.root);
            window.children[0]->Cast<d::LogicalOrder>().orders.front().expression=
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
        } else if(invalid_wrapper==2) {
            add_codec_order(plan.root);
            plan.root->Cast<d::LogicalOrder>().orders.front().expression=
                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
        } else {
            auto limited=d::make_uniq<d::LogicalLimit>(d::BoundLimitNode::ConstantValue(5),d::BoundLimitNode::ConstantValue(0));
            limited->children.push_back(std::move(plan.root));limited->ResolveOperatorTypes();plan.root=std::move(limited);
            add_codec_order(plan.root); // Order -> Limit -> ... -> Window is outside the exact wrappers.
        }
        plan.root->ResolveOperatorTypes();const auto fragment=serialize_native_fragment(owner,plan);
        require(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::Single,
            "unsupported Window wrapper manufactured a Hash domain");
        auto task=native_task_fragment(fragment,{source},schema(plan,fragment));
        (void)restore_native_task_plan(receiver,task);
        task.partitioning={NativePartitionScope::HashWindow,{{1,7}}};
        fails([&]{(void)restore_native_task_plan(receiver,task);},"partition contract mismatch");
    }
    auto global=lemo::test::bind_fragment(owner,parse(owner,"SELECT row_number() OVER (ORDER BY v) n FROM "+native_source_function(1)+"() ORDER BY n"));
    const auto complete=serialize_native_fragment(owner,global);
    require(complete.window && complete.partitioning && complete.partitioning->scope==NativePartitionScope::Single &&
        complete.partitioning->keys.empty(),"global ordered Window lost its original complete Single domain");
    (void)restore_native_task_plan(receiver,native_task_fragment(complete,{source},schema(global,complete)));
    auto plain_order=lemo::test::bind_fragment(owner,parse(owner,"SELECT k,v,payload FROM "+native_source_function(1)+"() ORDER BY k"));
    const auto conservative=serialize_native_fragment(owner,plain_order);
    require(!conservative.window && conservative.partitioning && conservative.partitioning->scope==NativePartitionScope::Single,
        "Window qualification generalized an unrelated Order to row-local");
}

void unused_aggregate_index_copy_contract() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    auto plan=lemo::test::bind_fragment(connection,parse(connection,
        "SELECT k FROM (VALUES (1),(2),(2)) t(k) GROUP BY k"));
    bool exercised=false;
    const auto visit=[&](const auto &self,d::LogicalOperator &op)->void {
        if(op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
            auto &aggregate=op.Cast<d::LogicalAggregate>();
            require(aggregate.expressions.empty() && !aggregate.groups.empty(),"copy fixture requires group-only aggregate");
            aggregate.aggregate_index=aggregate.groups[0]->Cast<d::BoundColumnRefExpression>().Binding().table_index;
            exercised=true;
        }
        for(auto &child:op.children)self(self,*child);
    };visit(visit,*plan.root);require(exercised,"copy fixture omitted grouping");
    lemo::NativeLogicalPlan copied;
    connection.context->RunFunctionInTransaction([&]{auto binder=d::Binder::CreateBinder(*connection.context);
        copied=lemo::copy_native_logical_plan(*binder,plan);});
    copied.root->ResolveOperatorTypes();
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(copied.root)));
    auto actual=collect(*result);std::sort(actual.begin(),actual.end());
    std::string observed;for(const auto &row:actual)for(const auto &value:row)observed+=" ["+value+"]";
    require(actual==Rows{{"1"},{"2"}},"native copy changed grouped values:"+observed);
}

void window_frame_demand_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr); d::Connection owner(database);
    NativeTaskSource source{1,"frame-demand",{{1,"k",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for (const auto &function : {"lag", "lead", "sum"}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT "+std::string(function)+
            "(k) OVER (ORDER BY k RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM "+native_source_function(1)+"()"));
        bool changed=false;
        const auto narrow=[&](const auto &self,d::LogicalOperator &op)->void {
            for (auto &expression:op.expressions) {
                if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_WINDOW)continue;
                auto &window=expression->Cast<d::BoundWindowExpression>();
                window.StartExprMutable()=d::BoundCastExpression::AddCastToType(
                    *owner.context,window.StartExpr()->Copy(),d::LogicalType::INTEGER);
                changed=true;
            }
            for(auto &child:op.children)self(self,*child);
        };
        owner.context->RunFunctionInTransaction([&]{narrow(narrow,*plan.root);});
        require(changed,"frame demand fixture lost its native Window");
        if(std::string(function)=="sum")
            fails([&]{(void)serialize_native_fragment(owner,plan);},"native RANGE endpoint type");
        else (void)serialize_native_fragment(owner,plan);
    }
}

void composite_window_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    configure_native_planning_kernel(d::DBConfig::GetConfig(*owner.context));
    NativeTaskSource source{1,"tuple-window",{{7,"k",{},true},{9,"v",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for(const auto &sql:{
        "SELECT count(*) OVER (PARTITION BY k,v ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS n FROM "+native_source_function(1)+"()",
        "SELECT sum(v) OVER (PARTITION BY v,k ORDER BY k RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS n FROM "+native_source_function(1)+"()",
        "SELECT row_number() OVER (PARTITION BY k,k,v ORDER BY v DESC NULLS FIRST) AS n FROM "+native_source_function(1)+"()"}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        auto fragment=serialize_native_composite_window_fragment(owner,plan);
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==55 && native_task_validation_class(task)==66 && task.partitioning.keys.size()>1,"Window tuple lost capability");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto wrong=task;std::swap(wrong.partitioning.keys.front(),wrong.partitioning.keys.back());
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
        wrong=task;wrong.format_version=29;wrong.state_codec=true;
        fails([&]{validate_native_task_fragment(wrong);},"native partition key count");
        wrong=task;wrong.partitioning.keys.resize(1);
        fails([&]{validate_native_task_fragment(wrong);},"composite Window requires");
    }
    for(bool all_unsupported:{false,true}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT count(*) OVER (PARTITION BY wide,"+
            std::string(all_unsupported?"CAST(v AS HUGEINT)":"v")+
            ") n FROM (SELECT CAST(k AS HUGEINT) wide,v FROM "+native_source_function(1)+"()) x"));
        const auto requirements=native_distribution_requirements(*plan.root,3,false,false,true);
        bool window=false;
        for(const auto &entry:requirements) {
            auto *op=plan.root.get();for(auto side:entry.path)op=op->children[side].get();
            if(op->type!=d::LogicalOperatorType::LOGICAL_WINDOW)continue;
            const auto &input=entry.children.front();window=true;
            require(input.key_fields.empty() && (all_unsupported?input.kind==NativeDistributionKind::Single:
                input.kind==NativeDistributionKind::Hash && input.key_field==1),"unsupported Window tuple lost legal fallback");
        }
        require(window,"fallback fixture lost Window");
        const auto fragment=serialize_native_fragment(owner,plan);
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto fallback=native_task_fragment(fragment,{source},schema);
        require(fallback.format_version!=55 && fallback.partitioning.scope==(all_unsupported?NativePartitionScope::Single:NativePartitionScope::HashWindow),
            "unsupported Window tuple acquired composite capability");
        (void)restore_native_task_plan(receiver,fallback);
    }
}

void codec_window_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr), remote(nullptr);
    d::Connection owner(database), receiver(remote);
    NativeTaskSource source{1,"codec-window",{{7,"k",{StorageTypeId::BigInt},true},{9,"v",{StorageTypeId::BigInt},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    d::Parser parser(*owner.context);
    parser.ParseQuery("SELECT SUM(v) OVER (PARTITION BY k ORDER BY v) AS total FROM "+native_source_function(1)+"()");
    auto plan=lemo::test::bind_fragment(owner,std::move(parser.statements[0]));
    const auto fragment=serialize_native_fragment(owner,plan);
    StorageSchema schema{{1,"total",{StorageTypeId::Uuid},true}};
    auto task=native_task_fragment(fragment,{source},schema);
    require(task.format_version==29 && task.state_codec && task.window &&
        task.partitioning.scope==NativePartitionScope::HashWindow,"wide Window lost its typed partition capability");
    (void)restore_native_task_plan(receiver,task);
    auto wrong=task;wrong.partitioning.keys.front().field=9;
    fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
    auto legacy=task;legacy.format_version=task.window_frames?9:8;
    fails([&]{validate_native_task_fragment(legacy);},"window graph requires");
    auto missing=task;missing.state_codec=false;
    fails([&]{validate_native_task_fragment(missing);},"format29 requires");
    auto later=lemo::test::bind_fragment(owner,parse(owner,
        "SELECT SUM(v) OVER (PARTITION BY wide,v ORDER BY k) AS total FROM "
        "(SELECT k,CAST(k AS HUGEINT) AS wide,v FROM "+native_source_function(1)+"()) x"));
    const auto encoded=serialize_native_fragment(owner,later);
    require(encoded.partitioning && encoded.partitioning->scope==NativePartitionScope::HashWindow &&
        encoded.partitioning->keys.size()==1 && encoded.partitioning->keys[0].field==1,
        "Window did not select its later legal partition key");
    auto later_task=native_task_fragment(encoded,{source},schema);
    (void)restore_native_task_plan(receiver,later_task);
    auto wrong_later=later_task;wrong_later.partitioning.keys.front().field=7;
    fails([&]{(void)restore_native_task_plan(receiver,wrong_later);},"partition contract mismatch");

}
void composite_aggregate_lineage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"aggregate-tuple",{{7,"k",{},true},{9,"v",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for(unsigned mode=0;mode<3;++mode) {
        const auto sql="SELECT k,v"+std::string(mode==0?",count(*) n":mode==1?",count(*) EXPORT_STATE n":"")+
            " FROM "+native_source_function(1)+"() GROUP BY k,v";
        auto plan=lemo::test::bind_fragment(owner,parse(owner,sql));
        auto fragment=mode==2?serialize_native_partial_groups_fragment(owner,plan):serialize_native_fragment(owner,plan);
        attach_native_aggregate_lineage(fragment,plan,true);
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==62 && native_task_validation_class(task)==73 && task.partitioning.keys.size()==2 &&
            task.output_lineage.size()==2,"aggregate tuple lost complete group/source proof");
        (void)restore_native_task_plan(receiver,decode_native_task_fragment(encode_native_task_fragment(task)));
        auto wrong=task;std::swap(wrong.partitioning.keys[0],wrong.partitioning.keys[1]);
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
        wrong=task;wrong.output_lineage.clear();fails([&]{validate_native_task_fragment(wrong);},"aggregate tuple");
        wrong=task;wrong.format_version=54;fails([&]{validate_native_task_fragment(wrong);},"aggregate lineage");
        if(mode==0) {
            wrong=task;wrong.output_lineage.push_back({schema.back().id,{1,7}});
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"lineage");
        }
    }
    {
        d::DuckDB wide_db(nullptr),wide_remote(nullptr);d::Connection wide(wide_db),wide_receiver(wide_remote);
        NativeFragmentSource typed{1,"wide-group",{"k","v"},{d::LogicalType::HUGEINT,d::LogicalType::BIGINT}};
        register_native_fragment_source(wide,typed);
        auto graph=lemo::test::bind_fragment(wide,parse(wide,"SELECT k,v,count(*) n FROM "+native_source_function(1)+"() GROUP BY k,v"));
        auto encoded=serialize_native_fragment(wide,graph);attach_native_aggregate_lineage(encoded,graph,true);
        auto storage=graph.types;for(auto &type:storage)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(storage);for(size_t i=0;i<schema.size();++i)schema[i].name=encoded.names[i];
        NativeTaskSource wire{1,"wide-group",{{7,"k",{StorageTypeId::Uuid},true},{9,"v",{},true}}};
        const auto task=native_task_fragment(encoded,{wire},schema);
        require(task.state_codec && task.output_lineage.size()==2,"wide ordinary grouping tuple lost direct-key proof");
        (void)restore_native_task_plan(wide_receiver,task);
    }
    auto grouping=lemo::test::bind_fragment(owner,parse(owner,"SELECT k,v,count(*) n FROM "+native_source_function(1)+
        "() GROUP BY GROUPING SETS ((k,v),(k))"));
    auto fragment=serialize_native_fragment(owner,grouping);
    fails([&]{attach_native_aggregate_lineage(fragment,grouping,true);},"ordinary grouped aggregate");
}

void aggregate_lineage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource source{1,"aggregate-lineage",{{7,"k",{},true},{9,"v",{},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    for(bool wide:{false,true}) {
        auto plan=lemo::test::bind_fragment(owner,parse(owner,"SELECT k AS renamed,"+std::string(wide?"sum(v)":"count(*)")+
            " AS total FROM "+native_source_function(1)+"() GROUP BY k"));
        auto fragment=serialize_native_fragment(owner,plan);attach_native_aggregate_lineage(fragment,plan);
        require(fragment.output_lineage.size()==1 && fragment.output_lineage.front().output==0 &&
            fragment.output_lineage.front().source.field==0,"aggregate proof included a computed aggregate output");
        auto types=plan.types;for(auto &type:types)type=native_boundary_vector_type(type);
        auto schema=native_intermediate_schema(types);for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names[i];
        const auto task=native_task_fragment(fragment,{source},schema);
        require(task.format_version==54 && native_task_validation_class(task)==65,"aggregate output proof capability missing");
        const auto decoded=decode_native_task_fragment(encode_native_task_fragment(task));
        (void)restore_native_task_plan(receiver,decoded);
        auto wrong=task;wrong.partitioning.keys.front().field=9;wrong.output_lineage.front().source.field=9;
        fails([&]{(void)restore_native_task_plan(receiver,wrong);},"partition contract mismatch");
        if(!wide) {
            wrong=task;wrong.output_lineage.front().output=2;
            fails([&]{(void)restore_native_task_plan(receiver,wrong);},"native output lineage differs");
        }
        wrong=task;wrong.format_version=wide?28:21;
        fails([&]{validate_native_task_fragment(wrong);},"native lineage scope");
    }
    for(const auto &sql:{"SELECT k,v,count(*) n FROM "+native_source_function(1)+"() GROUP BY k,v",
                        "SELECT k,count(*) n FROM "+native_source_function(1)+"() GROUP BY GROUPING SETS ((k),())"}) {
        auto unsupported=lemo::test::bind_fragment(owner,parse(owner,sql));
        auto encoded=serialize_native_fragment(owner,unsupported);
        bool rejected=false;try{attach_native_aggregate_lineage(encoded,unsupported);}catch(const std::exception &){rejected=true;}
        require(rejected,"aggregate proof admitted multi-key or synthetic NULL groups");
    }
    auto local=lemo::test::bind_fragment(owner,parse(owner,"SELECT k FROM "+native_source_function(1)+"()"));
    auto fragment=serialize_native_fragment(owner,local);
    fails([&]{attach_native_aggregate_lineage(fragment,local);},"requires ordinary grouped aggregate");
}

void codec_lineage_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr), remote(nullptr);
    d::Connection owner(database), receiver(remote);
    NativeTaskSource source{1,"codec-lineage",{{7,"k",{StorageTypeId::BigInt},true},
        {9,"raw",{StorageTypeId::Uuid},true}}};
    register_native_fragment_source(owner,native_source_definition(source));
    auto plan=lemo::test::bind_fragment(owner,parse(owner,
        "SELECT k,k::HUGEINT AS payload FROM lemo_fragment_input_1()"));
    const auto fragment=serialize_native_hash_lineage_fragment(owner,plan);
    require(fragment.state_codec && fragment.output_lineage.size()==1 &&
        fragment.output_lineage.front().output==0 && fragment.output_lineage.front().source.field==0,
        "codec payload borrowed a direct field identity");
    auto task=native_task_fragment(fragment,{source},{{11,"k",{StorageTypeId::BigInt},true},
        {13,"payload",{StorageTypeId::Uuid},true}});
    require(task.format_version==28 && task.state_codec && native_task_validation_class(task)==38 &&
        task.output_lineage.front().source.field==7 && task.output_lineage.front().output==11,
        "codec lineage lost type/field/version identity");
    const auto wire=encode_native_task_fragment(task);
    task=decode_native_task_fragment(wire);
    auto restored=restore_native_task_plan(receiver,task);
    require(serialize_native_hash_lineage_fragment(receiver,restored).state_codec,
        "codec lineage lost its codec on restore");
    auto right=source;right.port=2;right.identity="codec-lineage-right";
    register_native_fragment_source(owner,native_source_definition(right));
    auto joined=lemo::test::bind_fragment(owner,parse(owner,
        "SELECT a.k,a.k::HUGEINT AS payload "
        "FROM lemo_fragment_input_1() a JOIN lemo_fragment_input_2() b ON a.k=b.k"));
    for (bool broadcast : {false,true}) {
        const auto encoded=broadcast?serialize_native_broadcast_fragment(owner,joined,{2,1},true):
            serialize_native_hash_lineage_fragment(owner,joined);
        auto joined_task=native_task_fragment(encoded,{source,right},task.output_schema);
        require(joined_task.format_version==28 && joined_task.state_codec,
            "Join codec lineage lost its capability");
        (void)restore_native_task_plan(receiver,joined_task);
        if (broadcast) {
            auto build_side=joined_task;build_side.output_lineage.front().source.port=2;
            fails([&]{validate_native_task_fragment(build_side);},"probe side");
        }
    }
    auto legacy=task;legacy.format_version=21;
    fails([&]{validate_native_task_fragment(legacy);},"codec lineage requires format28");
    auto missing=task;missing.state_codec=false;
    fails([&]{validate_native_task_fragment(missing);},"codec lineage requires format28");
    auto forged=task;forged.output_lineage.push_back({13,{1,9}});
    // Matching UUID wire fields do not make k::HUGEINT identical to a
    // business UUID input. Inspect the native expression and type identity.
    fails([&]{(void)restore_native_task_plan(receiver,forged);},"output lineage differs");
    auto wrong=task;wrong.output_lineage.front().source.field=9;
    fails([&]{validate_native_task_fragment(wrong);},"field/type mismatch");
    auto lied=fragment;lied.state_codec=false;
    register_native_fragment_source(receiver,native_source_definition(source));
    fails([&]{
        std::vector<NativeFragmentInput> inputs;
        inputs.push_back({native_source_definition(source),query(receiver,"SELECT 1::BIGINT k, NULL::UUID raw")});
        (void)restore_native_fragment(receiver,lied,std::move(inputs));
    },"state format mismatch");
}
void shuffle_footer_handoff() {
    using namespace lemo;
    auto pattern = (std::filesystem::temp_directory_path() / "lemo-shuffle-footer-XXXXXX").string();
    require(mkdtemp(pattern.data()) != nullptr, "cannot create Shuffle footer fixture");
    const std::filesystem::path directory(pattern);
    struct Cleanup {
        const std::filesystem::path &path;
        ~Cleanup() {
            std::error_code error;
            std::filesystem::remove_all(path, error);
            if (error) std::cerr << "Shuffle footer cleanup failed for " << path << ": " << error.message() << '\n';
        }
    } cleanup{directory};
    d::DuckDB database(nullptr), worker(nullptr);
    d::Connection owner(database), receiver(worker);
    StorageSchema schema{{7, "k", {StorageTypeId::BigInt}, true}, {12, "note", {StorageTypeId::Varchar}, true}};
    NativeTaskSource source{1, "shuffle-input", schema};
    register_native_fragment_source(owner, native_source_definition(source));
    auto projected = lemo::test::bind_fragment(owner, parse(owner,
        "SELECT note AS a, note AS b FROM lemo_fragment_input_1() WHERE k = 2"));
    auto encoded = serialize_native_fragment(owner, projected);
    auto fields = native_intermediate_schema(projected.types);
    for (size_t i = 0; i < fields.size(); ++i) fields[i].name = encoded.names[i];
    const auto filtered = native_task_fragment(encoded, {source}, fields);
    // Ordinary immutable Shuffle blocks use the exact physical schema.
    // The first block does not match the predicate. Scanning the second
    // must still produce both projected columns, also in reverse order.
    const auto first = (directory / "first.parquet").string();
    const auto wrong = (directory / "wrong.parquet").string();
    execute(receiver, "COPY (SELECT 1::BIGINT k,'first'::VARCHAR note) TO " +
        sql_string(first) + " (FORMAT PARQUET)");
    execute(receiver, "COPY (SELECT 1::BIGINT k) TO " + sql_string(wrong) + " (FORMAT PARQUET)");
    const auto second = (directory / "second.parquet").string();
    execute(receiver, "COPY (SELECT 2::BIGINT k,'second'::VARCHAR note) TO " +
        sql_string(second) + " (FORMAT PARQUET)");
    auto shuffle = [&](std::vector<std::string> paths, bool alias) {
        NativeFileInput input;
        input.port = 1;
        input.locations = std::move(paths);
        input.preparation = std::make_shared<NativeFilePreparation>();
        for (size_t i = 0; i < input.locations.size(); ++i) {
            if (alias && i) input.physical_files.push_back(input.physical_files.front());
            else input.physical_files.push_back(std::make_shared<const char>(0));
        }
        auto plan = restore_native_task(receiver, filtered, {input});
        auto *scan = plan.get();
        while (scan->children.size() == 1) scan = scan->children.front().get();
        const auto &bind = scan->Cast<d::LogicalGet>().bind_data->Cast<d::MultiFileBindData>();
        require(!bind.file_options.union_by_name, "Shuffle validation cannot enable schema union");
        require(bind.union_readers.size() == (alias ? 0 : input.locations.size()),
                "Shuffle footer handoff requires every reader");
        for (size_t i = 0; i < bind.union_readers.size(); ++i) {
            require(bind.union_readers[i]->GetFileName() == input.locations[i] &&
                    bool(bind.union_readers[i]->reader) == (i == 0), "Shuffle footer order or ownership changed");
        }
        auto query_result = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
        return collect(*query_result);
    };
    require(shuffle({first, second}, false) == Rows{{"second", "second"}} &&
            shuffle({second, first}, false) == Rows{{"second", "second"}}, "Shuffle filter depended on file order");
    require(shuffle({second, second}, true) == Rows{{"second", "second"}, {"second", "second"}},
            "physical alias lost a logical occurrence");
    fails([&] { (void)shuffle({second, wrong}, false); }, "native file physical schema width mismatch");
    require(shuffle({first, second}, false) == Rows{{"second", "second"}},
            "failed validation poisoned the next Shuffle scan");
}

void iceberg_field_id_contracts() {
    using namespace lemo;
    const auto directory=std::filesystem::temp_directory_path()/("lemo-schema-read-"+std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    d::DuckDB database(nullptr),worker(nullptr);d::Connection owner(database),receiver(worker);
    StorageSchema schema{{7,"k",{StorageTypeId::BigInt},true},{12,"note",{StorageTypeId::Varchar},true}};
    NativeTaskSource source{1,"iceberg-fixed",schema};register_native_fragment_source(owner,native_source_definition(source));
    auto graph=lemo::test::bind_fragment(owner,parse(owner,"SELECT k,note FROM lemo_fragment_input_1()"));
    auto native=serialize_native_fragment(owner,graph);auto output=native_intermediate_schema(graph.types);
    for(size_t i=0;i<output.size();++i)output[i].name=native.names[i];
    auto fragment=native_task_fragment(native,{source},output);
    const auto old=(directory/"old.parquet").string(),fresh=(directory/"new.parquet").string(),invalid=(directory/"no-ids.parquet").string(),wrong=(directory/"wrong.parquet").string();
    execute(receiver,"COPY (SELECT 1::BIGINT physical_old_name) TO "+sql_string(old)+" (FORMAT PARQUET,FIELD_IDS {physical_old_name:7})");
    execute(receiver,"COPY (SELECT 'new'::VARCHAR physical_note,2::BIGINT physical_key) TO "+sql_string(fresh)+" (FORMAT PARQUET,FIELD_IDS {physical_note:12,physical_key:7})");
    execute(receiver,"COPY (SELECT 1::BIGINT k,'x'::VARCHAR note) TO "+sql_string(invalid)+" (FORMAT PARQUET)");
    execute(receiver,"COPY (SELECT 'wrong'::VARCHAR k) TO "+sql_string(wrong)+" (FORMAT PARQUET,FIELD_IDS {k:7})");
    const auto run = [&](std::vector<std::string> files, StorageSchema mapping,
                         std::vector<std::optional<ParquetReadRange>> ranges = {}) {
        NativeFileInput input;
        input.port = 1;
        input.locations = std::move(files);
        input.ranges = std::move(ranges);
        input.parquet_read_schema = std::move(mapping);
        auto plan = restore_native_task(receiver, fragment, {input});
        auto *scan = plan.get();
        while (scan->children.size() == 1) scan = scan->children.front().get();
        auto &bind = scan->Cast<d::LogicalGet>().bind_data->Cast<d::MultiFileBindData>();
        if (input.locations.size() == 1 && input.ranges.empty()) {
            require(!bind.initial_reader && bind.union_readers.size() == 1 && bind.union_readers[0]->reader &&
                bind.union_readers[0]->reader->GetFileName() == input.locations[0],
                "mapped scan should retain only its own validated reader without exposing physical statistics");
        } else {
            require(bind.union_readers.empty(), "multi-file or ranged scan retained a single-file reader");
        }
        auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));
        auto rows=collect(*result);std::sort(rows.begin(),rows.end());return rows;
    };
    require(run({old},schema)==Rows{{"1","<NULL>"}},"missing optional field did not produce NULL");
    require(run({fresh},schema)==Rows{{"2","new"}},"single-file reader ignored field IDs");
    const Rows mixed{{"1","<NULL>"},{"2","new"}};
    require(run({old,fresh},schema)==mixed && run({fresh,old},schema)==mixed,"field IDs depended on file order/name/position");
    require(run({old},schema,{ParquetReadRange{0,1}})==Rows{{"1","<NULL>"}},"ranged mapped read changed results");
    // Project the non-leading field twice while the key is used only as a
    // filter. File order and physical column order both differ from the schema.
    auto projected = lemo::test::bind_fragment(owner, parse(owner,
        "SELECT note AS a, note AS b FROM lemo_fragment_input_1() WHERE k = 2"));
    auto encoded = serialize_native_fragment(owner, projected);
    auto fields = native_intermediate_schema(projected.types);
    for (size_t i = 0; i < fields.size(); ++i) fields[i].name = encoded.names[i];
    const auto filtered = native_task_fragment(encoded, {source}, fields);
    NativeFileInput files;
    files.port = 1;
    files.locations = {fresh, old, fresh};
    files.parquet_read_schema = schema;
    auto restored = restore_native_task(receiver, filtered, {files});
    auto result = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(restored)));
    require(collect(*result) == Rows{{"new", "new"}, {"new", "new"}},
        "mapped scan lost a repeated file, repeated output or filter-only column");
    files.locations = {fresh};
    auto single = restore_native_task(receiver, filtered, {files});
    auto selected = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(single)));
    require(collect(*selected) == Rows{{"new", "new"}}, "retained reader lost a filter or repeated projection");
    files.locations = {old};
    auto excluded = restore_native_task(receiver, filtered, {files});
    auto empty = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(excluded)));
    require(collect(*empty).empty(), "retained reader ignored a filter on a non-output field");
    const auto rejects = [&](const std::string &path, const StorageSchema &mapping, const std::string &reason) {
        NativeFileInput input;
        input.port = 1;
        input.locations = {path};
        input.parquet_read_schema = mapping;
        fails([&] { (void)restore_native_task(receiver, fragment, {input}); }, reason);
    };
    rejects(invalid, schema, "Parquet field ID missing");
    rejects(wrong, schema, "Parquet field ID type mismatch");
    auto required = schema;
    required.back().nullable = false;
    rejects(old, required, "required Parquet field ID missing");
    rejects(old, {}, "native file physical schema width mismatch");
    std::filesystem::remove_all(directory);
}
void parquet_timestamp_input_contracts() {
    using namespace lemo;
    auto directory = (std::filesystem::temp_directory_path() / "lemo-parquet-time-XXXXXX").string();
    require(mkdtemp(directory.data()) != nullptr, "cannot create Parquet time fixture directory");
    d::DuckDB database(nullptr), worker(nullptr);
    d::Connection owner(database), receiver(worker);
    const StorageSchema schema{{7, "ts", {StorageTypeId::Timestamp}, true}};
    const NativeTaskSource source{1, "timestamp-fixed", schema};
    register_native_fragment_source(owner, native_source_definition(source));
    auto graph = lemo::test::bind_fragment(owner, parse(owner, "SELECT ts FROM lemo_fragment_input_1()"));
    auto native = serialize_native_fragment(owner, graph);
    auto output = native_intermediate_schema(graph.types);
    output.front().name = native.names.front();
    const auto fragment = native_task_fragment(native, {source}, output);
    const auto standard = (std::filesystem::path(directory) / "micros.parquet").string();
    const auto millis = (std::filesystem::path(directory) / "millis.parquet").string();
    const auto nanos = (std::filesystem::path(directory) / "nanos.parquet").string();
    const auto legacy = (std::filesystem::path(directory) / "int96.parquet").string();
    const std::string copy = "COPY (SELECT TIMESTAMP '2020-01-01 12:00:00.123456' AS ts) TO ";
    execute(receiver, copy + sql_string(standard) + " (FORMAT PARQUET, FIELD_IDS {ts:7})");
    execute(receiver, "COPY (SELECT TIMESTAMP_MS '2020-01-01 12:00:00.123' AS ts) TO " +
        sql_string(millis) + " (FORMAT PARQUET, FIELD_IDS {ts:7})");
    execute(receiver, "COPY (SELECT TIMESTAMP_NS '2020-01-01 12:00:00.123456789' AS ts) TO " +
        sql_string(nanos) + " (FORMAT PARQUET, FIELD_IDS {ts:7})");
    execute(receiver, copy + sql_string(legacy) +
        " (FORMAT PARQUET, FIELD_IDS {ts:7}, WRITE_TIMESTAMP_AS_INT96 true)");
    for (bool mapped : {false, true}) {
        NativeFileInput input;
        input.port = 1;
        input.locations = {standard};
        if (mapped) input.parquet_read_schema = schema;
        auto read = [&](const NativeFileInput &files) {
            auto result = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(
                restore_native_task(receiver, fragment, {files})));
            return collect(*result);
        };
        require(read(input) == Rows{{"2020-01-01 12:00:00.123456"}}, "microsecond Parquet timestamp changed");
        input.locations = {millis};
        require(read(input) == Rows{{"2020-01-01 12:00:00.123"}}, "millisecond Parquet timestamp changed");
        input.locations = {standard, nanos};
        fails([&] { (void)read(input); }, mapped ? "Parquet field ID type mismatch" : "native file physical schema mismatch");
        input.locations = {standard, legacy};
        fails([&] { (void)read(input); }, mapped ? "Parquet field ID type mismatch" : "native file physical schema mismatch");
        input.locations = {legacy};
        input.ranges = {ParquetReadRange{0, 1}};
        fails([&] { (void)read(input); }, mapped ? "Parquet field ID type mismatch" : "native file physical schema mismatch");
    }
    std::filesystem::remove_all(directory);
}
void parquet_decimal_input_contracts() {
    using namespace lemo;
    auto directory = (std::filesystem::temp_directory_path() / "lemo-parquet-decimal-XXXXXX").string();
    require(mkdtemp(directory.data()) != nullptr, "cannot create Parquet decimal fixture directory");
    d::DuckDB database(nullptr), worker(nullptr);
    d::Connection receiver(worker);
    const auto approximate = (std::filesystem::path(directory) / "double.parquet").string();
    const auto exact = (std::filesystem::path(directory) / "decimal38.parquet").string();
    // DECIMAL(39,2) values one cent apart, stored under field ID 7.
    const auto wide_decimal = (std::filesystem::path(__FILE__).parent_path() / "fixtures/decimal39.parquet").string();
    const std::string exact_value = "123456789012345678901234567890123456.78";
    execute(receiver, "COPY (SELECT 1.5::DOUBLE AS x) TO " + sql_string(approximate) + " (FORMAT PARQUET, FIELD_IDS {x:7})");
    execute(receiver, "COPY (SELECT " + sql_string(exact_value) + "::DECIMAL(38,2) AS x) TO " +
        sql_string(exact) + " (FORMAT PARQUET, FIELD_IDS {x:7})");
    const auto read = [&](StorageType type, std::vector<std::string> files, bool mapped, bool ranged = false) {
        d::Connection owner(database), reader(worker);
        const StorageSchema schema{{7, "x", type, true}};
        const NativeTaskSource source{1, "decimal-fixed", schema};
        register_native_fragment_source(owner, native_source_definition(source));
        auto graph = lemo::test::bind_fragment(owner, parse(owner, "SELECT x FROM lemo_fragment_input_1()"));
        auto native = serialize_native_fragment(owner, graph);
        auto output = native_intermediate_schema(graph.types);
        output.front().name = native.names.front();
        const auto fragment = native_task_fragment(native, {source}, output);
        NativeFileInput input;
        input.port = 1;
        input.locations = std::move(files);
        if (mapped) input.parquet_read_schema = schema;
        if (ranged) input.ranges = {ParquetReadRange{0, 1}};
        auto result = reader.Query(d::make_uniq<d::LogicalPlanStatement>(
            restore_native_task(reader, fragment, {input})));
        return collect(*result);
    };
    const std::string diagnostic = "x: DECIMAL(39,2) exceeds the supported precision of 38";
    for (bool mapped : {false, true}) {
        require(read({StorageTypeId::Double}, {approximate}, mapped) == Rows{{"1.5"}}, "declared DOUBLE changed");
        require(read({StorageTypeId::Decimal, 38, 2}, {exact}, mapped) == Rows{{exact_value}}, "DECIMAL(38,2) changed");
        fails([&] { (void)read({StorageTypeId::Double}, {approximate, wide_decimal}, mapped); }, diagnostic);
        fails([&] { (void)read({StorageTypeId::Double}, {wide_decimal}, mapped, true); }, diagnostic);
    }
    std::filesystem::remove_all(directory);
}
void parquet_unsigned_input_contracts() {
    using namespace lemo;
    d::DuckDB database(nullptr), worker(nullptr);
    const auto fixtures = std::filesystem::path(__FILE__).parent_path() / "fixtures";
    const auto signed_file = (fixtures / "int64_signed.parquet").string();
    const auto unsigned_file = (fixtures / "uint64_compatible.parquet").string();
    const auto modern_only = (fixtures / "uint64_modern_only.parquet").string();
    const auto read = [&](StorageTypeId kind, std::vector<std::string> files, bool mapped, bool ranged = false) {
        d::Connection owner(database), reader(worker);
        const StorageSchema schema{{7, "x", {kind}, true}};
        const NativeTaskSource source{1, "unsigned-fixed", schema};
        register_native_fragment_source(owner, native_source_definition(source));
        auto graph = lemo::test::bind_fragment(owner, parse(owner, "SELECT x FROM lemo_fragment_input_1()"));
        auto native = serialize_native_fragment(owner, graph);
        auto output = native_intermediate_schema(graph.types);
        output.front().name = native.names.front();
        const auto fragment = native_task_fragment(native, {source}, output);
        NativeFileInput input;
        input.port = 1;
        input.locations = std::move(files);
        if (mapped) input.parquet_read_schema = schema;
        if (ranged) input.ranges = {ParquetReadRange{0, 1}};
        auto result = reader.Query(d::make_uniq<d::LogicalPlanStatement>(
            restore_native_task(reader, fragment, {input})));
        auto rows = collect(*result);
        std::sort(rows.begin(), rows.end());
        return rows;
    };
    const Rows unsigned_rows{{"18446744073709551615"}, {"9223372036854775807"}, {"9223372036854775808"}};
    Rows combined = unsigned_rows;
    combined.insert(combined.end(), unsigned_rows.begin(), unsigned_rows.end());
    std::sort(combined.begin(), combined.end());
    for (bool mapped : {false, true}) {
        require(read(StorageTypeId::BigInt, {signed_file}, mapped) ==
            Rows{{"-1"}, {"-9223372036854775808"}, {"9223372036854775807"}}, "signed INT64 changed");
        require(read(StorageTypeId::UBigInt, {unsigned_file, modern_only}, mapped) == combined,
            "mixed UINT64 annotations changed the unsigned values");
        require(read(StorageTypeId::UBigInt, {modern_only}, mapped, true) == Rows{{"9223372036854775807"}},
            "ranged UINT64 input changed the unsigned values");
        const std::string diagnostic = mapped ? "Parquet field ID type mismatch" : "native file physical schema mismatch";
        fails([&] { (void)read(StorageTypeId::BigInt, {signed_file, modern_only}, mapped); }, diagnostic);
        fails([&] { (void)read(StorageTypeId::BigInt, {modern_only}, mapped, true); }, diagnostic);
    }
    // Managed tables store narrow/unsigned domains in standard Iceberg types.
    // Field-ID mapping must recover the logical type using DuckDB native casts.
    const auto directory = std::filesystem::temp_directory_path() /
        ("lemo-managed-integers-" + std::to_string(getpid()));
    require(std::filesystem::create_directory(directory), "managed type fixture already exists");
    struct Domain { StorageTypeId logical; StorageType physical; const char *minimum; const char *maximum;
        const char *expected_minimum = nullptr; const char *expected_maximum = nullptr; };
    for (const auto &domain : {
            Domain{StorageTypeId::TinyInt, {StorageTypeId::Integer}, "-128", "127"},
            Domain{StorageTypeId::SmallInt, {StorageTypeId::Integer}, "-32768", "32767"},
            Domain{StorageTypeId::UTinyInt, {StorageTypeId::Integer}, "0", "255"},
            Domain{StorageTypeId::USmallInt, {StorageTypeId::Integer}, "0", "65535"},
            Domain{StorageTypeId::UInteger, {StorageTypeId::BigInt}, "0", "4294967295"},
            Domain{StorageTypeId::UBigInt, {StorageTypeId::Decimal, 20, 0}, "0", "18446744073709551615"},
            Domain{StorageTypeId::Time, {StorageTypeId::BigInt}, "0", "86400000000", "00:00:00", "24:00:00"}}) {
        d::Connection planner(database), reader(worker);
        const StorageSchema logical{{7, "x", {domain.logical}, true}};
        const StorageSchema physical{{7, "x", domain.physical, true}};
        const NativeTaskSource source{1, "managed-integer", logical};
        register_native_fragment_source(planner, native_source_definition(source));
        auto graph = lemo::test::bind_fragment(planner, parse(planner, "SELECT x FROM lemo_fragment_input_1()"));
        auto native = serialize_native_fragment(planner, graph);
        auto output = native_intermediate_schema(graph.types);
        output.front().name = native.names.front();
        const auto fragment = native_task_fragment(native, {source}, output);
        const auto file = (directory / (type_sql({domain.logical}) + ".parquet")).string();
        execute(reader, "COPY (SELECT v::" + type_sql(domain.physical) +
            " old_name FROM (VALUES (" + std::string(domain.minimum) + "),(" + domain.maximum +
            "),(NULL)) t(v)) TO " + sql_string(file) + " (FORMAT PARQUET, FIELD_IDS {old_name:7})");
        NativeFileInput input;
        input.port = 1;
        input.locations = {file};
        input.parquet_read_schema = physical;
        auto result = reader.Query(d::make_uniq<d::LogicalPlanStatement>(restore_native_task(reader, fragment, {input})));
        auto rows = collect(*result);
        Rows expected{{domain.expected_minimum ? domain.expected_minimum : domain.minimum},
            {domain.expected_maximum ? domain.expected_maximum : domain.maximum}, {"<NULL>"}};
        std::sort(rows.begin(), rows.end());
        std::sort(expected.begin(), expected.end());
        require(rows == expected, "managed physical domain read lost boundary values or NULL");
        if (domain.logical==StorageTypeId::Time) fails([&] {
            auto ordinary=reader.Query("SELECT CAST(86400000000::BIGINT AS TIME)");
            (void)collect(*ordinary);
        },"Unimplemented type for cast");
    }
    std::filesystem::remove_all(directory);

}
void map_join_execution_contracts() {
    using namespace lemo;
    const auto directory = std::filesystem::temp_directory_path() /
        ("lemo-map-join-" + std::to_string(getpid()));
    require(std::filesystem::create_directory(directory), "Map fixture already exists");
    d::DuckDB database(nullptr), worker(nullptr);
    d::Connection owner(database), receiver(worker);
    // Freeze only the master's initial fixture tree. Worker optimizers keep
    // their defaults on a separate database, as in production.
    execute(owner,"SET disabled_optimizers='join_order,build_side_probe_side'");
    const StorageSchema schema{{1,"k",{StorageTypeId::BigInt},true},{2,"v",{StorageTypeId::BigInt},true},
                        {3,"city",{StorageTypeId::Varchar},true}};
    std::vector<NativeTaskSource> sources;
    std::vector<NativeFileInput> inputs;
    std::vector<std::string> relations;
    for (uint32_t port = 1; port <= 3; ++port) {
        sources.push_back({port,"map-fixture-"+std::to_string(port),schema});
        register_native_fragment_source(owner,native_source_definition(sources.back()));
        inputs.push_back({port,{},false,{}});
        const auto values = port == 1 ? "(1,10,'A'),(1,10,'A'),(2,20,'B'),(NULL,30,NULL)" :
                            port == 2 ? "(1,10,'B'),(2,20,'B'),(3,30,'C'),(NULL,30,'D')" :
                                        "(10,1,'A'),(10,2,NULL),(30,3,'E'),(NULL,4,'F')";
        const std::string rows = "SELECT k::BIGINT k,v::BIGINT v,city::VARCHAR city FROM (VALUES "+
            std::string(values)+") t(k,v,city)";
        // Materialized sources with unequal file counts, not VALUES replacing
        // the task tree. Keep duplicates and NULLs in every input.
        for (uint32_t file = 0; file < (port == 1 ? 4u : port == 2 ? 1u : 3u); ++file) {
            const auto path = (directory/(std::to_string(port)+"-"+std::to_string(file)+".parquet")).string();
            execute(receiver,"COPY ("+rows+") TO "+sql_string(path)+" (FORMAT PARQUET)");
            inputs.back().locations.push_back(path);
        }
        std::string paths;
        for (const auto &path : inputs.back().locations) { if (!paths.empty()) paths += ','; paths += sql_string(path); }
        relations.push_back("read_parquet(["+paths+"])");
    }
    for (const std::string kind : {"INNER","LEFT","SEMI","ANTI"}) for (bool null_safe : {false,true}) {
        const std::string equality = null_safe ? " IS NOT DISTINCT FROM " : "=";
        const auto join = [&](const std::vector<std::string> &tables) {
            return "SELECT a.k AS ak,p.v AS pv,p.city AS pc FROM "+tables[0]+" a RIGHT JOIN "+tables[1]+
                " p ON a.k"+equality+"p.k "+kind+" JOIN "+tables[2]+
                " b ON a.v"+equality+"b.k AND p.city<>b.city";
        };
        auto graph = lemo::test::bind_fragment(owner,parse(owner,join({"lemo_fragment_input_1()",
            "lemo_fragment_input_2()","lemo_fragment_input_3()"})));
        const auto native = serialize_native_map_fragment(owner,graph,2,{1,3});
        auto output_schema = native_intermediate_schema(graph.types);
        for (size_t index = 0; index < output_schema.size(); ++index) output_schema[index].name = native.names[index];
        const auto fragment = native_task_fragment(native,sources,std::move(output_schema));
        const auto restore = [&] { return restore_native_task(receiver,fragment,inputs); };
        auto explain = d::make_uniq<d::LogicalExplain>(restore(),d::ExplainType::EXPLAIN_STANDARD,
                                                     d::ProfilerPrintFormat::Default());
        explain->ResolveOperatorTypes();
        auto plan = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(explain)));
        std::string physical;
        for (const auto &row : collect(*plan)) {
            require(row.size() == 2,"EXPLAIN fixture requires a resolved two-column schema");
            if (row[0] == "physical_plan") physical += row[1];
        }
        const auto first_hash = physical.find("Hash Join");
        require(physical.find("Nested Loop Join") == std::string::npos &&
                first_hash != std::string::npos && physical.find("Hash Join",first_hash+1) != std::string::npos,
                "Map Join lost its selected equality spine: "+physical);
        auto actual_result = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(restore()));
        auto actual = collect(*actual_result);
        auto expected_result = receiver.Query(join(relations));
        auto expected = collect(*expected_result);
        std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
        require(actual == expected,"Map changed outer/semi/anti, residual, NULL or duplicate semantics");
    }
    // The selected Map must retain native dynamic filters when real Parquet
    // inputs replace planning proxies. Independent SQL supplies the row bag;
    // DuckDB 2.0's JoinFilterPushdown Join/type rules supply eligibility.
    const auto probe_path = (directory/"filter-probe.parquet").string();
    const auto build_path = (directory/"filter-build.parquet").string();
    execute(receiver,"COPY (SELECT i::BIGINT k,(i%7)::BIGINT v,'P'::VARCHAR city FROM range(512) t(i)) TO "+
        sql_string(probe_path)+" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    register_filter_observer(receiver);
    // Keep the distributed probe and both complete inputs fixed. The first
    // local pair and the hash build need not follow their submitted positions.
    const auto large_path = (directory/"large.parquet").string();
    const auto small_path = (directory/"small.parquet").string();
    execute(receiver, "COPY (SELECT i k,i v,'S'::VARCHAR city FROM range(0,503,251) t(i)) TO " +
        sql_string(small_path) + " (FORMAT PARQUET)");
    execute(receiver, "COPY (SELECT i k,i%503 v,'L'::VARCHAR city FROM range(65536) t(i)) TO " +
        sql_string(large_path) + " (FORMAT PARQUET)");
    for (bool three : {false, true}) {
        const auto statement = [&](const std::string &a, const std::string &b, const std::string &c) {
            return "SELECT a.k,b.v" + std::string(three ? ",c.city" : "") + " FROM " + a +
                " a JOIN " + b + " b ON a.k=b.k" + (three ? " JOIN " + c + " c ON b.v=c.k" : "");
        };
        auto graph = lemo::test::bind_fragment(owner, parse(owner, statement("lemo_fragment_input_1()",
            "lemo_fragment_input_2()", "lemo_fragment_input_3()")));
        std::vector<uint32_t> complete{1};
        if (three) complete.push_back(3);
        const auto native = serialize_native_map_fragment(owner, graph, 2, complete);
        auto output = native_intermediate_schema(graph.types);
        for (size_t i = 0; i < output.size(); ++i) output[i].name = native.names[i];
        auto task_sources = sources;
        if (!three) task_sources.pop_back();
        const auto task = native_task_fragment(native, task_sources, std::move(output));
        const auto left = three ? large_path : small_path;
        std::vector<NativeFileInput> local{{1,{left},false,{}},{2,{large_path},false,{}}};
        if (three) local.push_back({3,{small_path},false,{}});
        const auto parquet = [](const std::string &p) { return "read_parquet(" + sql_string(p) + ")"; };
        auto expected = collect(*receiver.Query(statement(parquet(left), parquet(large_path), parquet(small_path))));
        std::sort(expected.begin(), expected.end());
        require(!expected.empty(), "local Join choice fixture is empty");
        for (bool enabled : {false, true}) {
            execute(receiver, enabled ? "SET disabled_optimizers=''" :
                "SET disabled_optimizers='join_order,build_side_probe_side'");
            auto root = restore_native_task(receiver, task, local);
            auto before = leaf_join_pairs(*root);
            auto observation = receiver.context->registered_state->GetOrCreate<ScanFilterObservation>("lemo_filter_test");
            observation->pairs.clear();
            auto actual = collect(*receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))));
            std::sort(actual.begin(), actual.end());
            require(actual == expected, "local Join choice changed the row bag");
            const auto &after = observation->pairs;
            require(before.size() == 1 && after.size() == 1, "Task hid the native Join graph");
            if (!enabled) require(before == after, "disabled local Join rules changed the pair");
            else if (three) require(std::minmax(before[0].first,before[0].second) !=
                std::minmax(after[0].first,after[0].second), "local optimizer could not change Join order");
            else require(before[0] == JoinPair(after[0].second, after[0].first),
                "local optimizer could not switch the build to the small input");
        }
    }
    for (bool empty : {false,true}) {
        execute(receiver,"COPY (SELECT k::BIGINT k,v::BIGINT v,city::VARCHAR city FROM "
            "(VALUES (256,1,'B'),(256,2,'B'),(259,3,'B'),(NULL,4,'B')) t(k,v,city)"+
            std::string(empty?" WHERE false":"")+") TO "+sql_string(build_path)+" (FORMAT PARQUET)");
        const std::vector<NativeFileInput> scan_inputs{{1,{probe_path},false,{}},{2,{build_path},false,{}}};
        for (const std::string kind : {"INNER","LEFT","SEMI","ANTI"}) for (bool null_safe : {false,true}) {
            const auto sql = [&](const std::string &a,const std::string &b) {
                return "SELECT a.k,a.v FROM "+a+" a "+kind+" JOIN "+b+" b ON a.k"+
                    (null_safe?" IS NOT DISTINCT FROM ":"=")+"b.k";
            };
            auto graph=lemo::test::bind_fragment(owner,parse(owner,sql("lemo_fragment_input_1()","lemo_fragment_input_2()")));
            const auto native=serialize_native_map_fragment(owner,graph,1,{2});
            auto schema=native_intermediate_schema(graph.types);
            for(size_t i=0;i<schema.size();++i)schema[i].name=native.names[i];
            const auto fragment=native_task_fragment(native,{sources[0],sources[1]},std::move(schema));
            auto expected_result=receiver.Query(sql("read_parquet("+sql_string(probe_path)+")",
                "read_parquet("+sql_string(build_path)+")"));
            auto expected=collect(*expected_result);std::sort(expected.begin(),expected.end());
            for(unsigned mode=0;mode<3;++mode) {
                execute(receiver,mode==1?"SET disabled_optimizers='join_filter_pushdown'":"SET disabled_optimizers=''");
                if(mode==2)execute(receiver,"PRAGMA disable_optimizer");
                auto root=restore_native_task(receiver,fragment,scan_inputs);
                auto observation=receiver.context->registered_state->GetOrCreate<ScanFilterObservation>("lemo_filter_test");
                observation->dynamic_scan=false;
                const bool eligible=mode==0 && !null_safe && (kind=="INNER" || kind=="SEMI");
                auto actual_result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
                auto actual=collect(*actual_result);std::sort(actual.begin(),actual.end());
                require(observation->dynamic_scan==eligible,"selected Map runtime filter eligibility/off contract differs");
                require(actual==expected,"selected Map filtering changed duplicate/NULL/empty/outer row bag");
                if(mode==2)execute(receiver,"PRAGMA enable_optimizer");
            }
        }
        std::filesystem::remove(build_path);
    }
    execute(receiver,"SET disabled_optimizers=''");
    require(!d::DBConfig::GetConfig(*receiver.context).IsOptimizerDisabled(d::OptimizerType::JOIN_ORDER) &&
            !d::DBConfig::GetConfig(*receiver.context).IsOptimizerDisabled(d::OptimizerType::BUILD_SIDE_PROBE_SIDE),
            "Map execution changed shared optimizer settings");
    std::filesystem::remove_all(directory);
}
void pruned_map_filter_contracts() {
    using namespace lemo;
    const auto directory=std::filesystem::temp_directory_path()/("lemo-pruned-map-"+std::to_string(getpid()));
    require(std::filesystem::create_directory(directory),"pruned Map fixture already exists");
    d::DuckDB master(nullptr),worker(nullptr);
    d::Connection owner(master),receiver(worker);
    execute(owner,"SET disabled_optimizers='join_order,build_side_probe_side'");
    StorageSchema schema;
    std::string columns;
    for (unsigned i=0;i<16;++i) {
        const auto name="c"+std::to_string(i);
        schema.push_back({i+1,name,{StorageTypeId::BigInt},true});
        if (!columns.empty()) columns+=",";
        columns+=(i==12?"i":"i%7")+std::string("::BIGINT ")+name;
    }
    std::vector<NativeTaskSource> sources;
    std::vector<NativeFileInput> inputs;
    std::vector<std::string> relations;
    for (uint32_t port=1;port<=2;++port) {
        sources.push_back({port,"wide-map-"+std::to_string(port),schema});
        register_native_fragment_source(owner,native_source_definition(sources.back()));
        const auto path=(directory/(std::to_string(port)+".parquet")).string();
        execute(receiver,"COPY (SELECT "+columns+" FROM range("+std::string(port==1?"512":"257,260")+
            ") t(i)) TO "+sql_string(path)+" (FORMAT PARQUET)");
        inputs.push_back({port,{path},false,{}});
        relations.push_back("read_parquet("+sql_string(path)+")");
    }
    const auto sql=[](const std::string &a,const std::string &b) {
        return "SELECT a.c15,a.c12,a.c0 FROM "+a+" a JOIN "+b+" b ON a.c12=b.c12";
    };
    auto graph=lemo::test::bind_fragment(owner,parse(owner,sql("lemo_fragment_input_1()","lemo_fragment_input_2()")));
    const auto native=serialize_native_map_fragment(owner,graph,1,{2});
    auto output=native_intermediate_schema(graph.types);
    for (size_t i=0;i<output.size();++i)output[i].name=native.names[i];
    const auto fragment=native_task_fragment(native,sources,std::move(output));
    NativeExecutionRegionNode node{1,fragment,{{1,0,1},{2,0,2}}};
    const auto region=make_native_region_base({{node},{{0,1}}},sources)->fragment();
    auto producer_graph=lemo::test::bind_fragment(owner,parse(owner,"SELECT * FROM lemo_fragment_input_2()"));
    const auto producer_native=serialize_native_fragment(owner,producer_graph);
    auto producer_schema=schema;
    for (size_t i=0;i<producer_schema.size();++i)producer_schema[i].name=producer_native.names[i];
    const auto producer=native_task_fragment(producer_native,{sources[1]},std::move(producer_schema));
    NativeExecutionRegionNode shared_node{1,producer,{{2,0,2}},true};
    NativeExecutionRegionNode consumer{2,fragment,{{1,0,1},{2,1,0}}};
    const auto shared=make_native_region_base({{shared_node,consumer},{{0,2}}},sources)->fragment();
    // Independently bound sibling trees reuse local table indexes. Check
    // both grafts, and a mixed graft with one freshly bound file.
    shared_node.shared = false;
    const auto mixed = make_native_region_base({{shared_node, consumer}, {{0, 2}}}, sources)->fragment();
    auto left_graph = lemo::test::bind_fragment(owner, parse(owner, "SELECT * FROM lemo_fragment_input_1()"));
    const auto left_native = serialize_native_fragment(owner, left_graph);
    auto left_schema = schema;
    for (size_t i = 0; i < left_schema.size(); ++i) left_schema[i].name = left_native.names[i];
    const auto left = native_task_fragment(left_native, {sources[0]}, std::move(left_schema));
    NativeExecutionRegionNode sibling{2, left, {{1, 0, 1}}};
    NativeExecutionRegionNode join{3, fragment, {{1, 2, 0}, {2, 1, 0}}};
    const auto tree = make_native_region_base({{shared_node, sibling, join}, {{0, 3}}}, sources)->fragment();
    // A local ORDER BY is observable through LIMIT even if the next
    // consumer of the slice is an unordered relational Join.
    execute(owner, "PRAGMA disable_optimizer");
    auto slice_graph = lemo::test::bind_fragment(owner, parse(owner,
        "SELECT * FROM lemo_fragment_input_2() ORDER BY c12 DESC LIMIT 1"));
    auto slice_native = serialize_native_local_pipeline_fragment(owner, slice_graph);
    const auto slice = native_task_fragment(slice_native, {sources[1]}, producer.output_schema);
    NativeExecutionRegionNode sliced_node{1, slice, {{2, 0, 2}}};
    const auto sliced = make_native_region_base({{sliced_node, consumer}, {{0, 2}}}, sources)->fragment();
    // LIMIT needs the local binder. If it owns the sole surviving subtree,
    // the Join can take that subtree directly, including its checked footers.
    // With a live sibling the two local index spaces must still be reconciled.
    NativeExecutionRegionNode first_left{1, left, {{1, 0, 1}}};
    NativeExecutionRegionNode second_slice{2, slice, {{2, 0, 2}}};
    NativeExecutionRegionNode merge{3, fragment, {{1, 1, 0}, {2, 2, 0}}};
    const auto branches = make_native_region_base({{first_left, second_slice, merge}, {{0, 3}}}, sources)->fragment();
    const auto empty = (directory / "empty.parquet").string();
    execute(receiver, "COPY (SELECT " + columns + " FROM range(0) t(i)) TO " + sql_string(empty) + " (FORMAT PARQUET)");
    auto files = inputs;
    files[1].locations.push_back(empty);
    files[1].physical_files = {std::make_shared<const char>(0), std::make_shared<const char>(0)};
    for (const auto *candidate : {&sliced, &branches}) {
        files[1].preparation = std::make_shared<NativeFilePreparation>();
        auto sliced_root = restore_native_task(receiver, *candidate, files);
        size_t retained = 0;
        const auto inspect = [&](const auto &self, d::LogicalOperator &op) -> void {
            if (op.type == d::LogicalOperatorType::LOGICAL_GET) {
                const auto &get = op.Cast<d::LogicalGet>();
                retained += get.bind_data->Cast<d::MultiFileBindData>().union_readers.size();
            }
            for (auto &child : op.children) self(self, *child);
        };
        inspect(inspect, *sliced_root);
        require(retained == (candidate == &sliced ? 2U : 0U), "Region resumed in the wrong index space");
        const auto rows = collect(*receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(sliced_root))));
        require(rows == Rows{{"0", "259", "0"}}, "Join lost the ORDER BY below a local LIMIT");
    }
    auto expected_result=receiver.Query(sql(relations[0],relations[1]));
    auto expected=collect(*expected_result);std::sort(expected.begin(),expected.end());
    register_filter_observer(receiver);
    for (const auto *candidate : {&fragment,&region,&shared,&mixed,&tree}) for (unsigned mode=0;mode<4;++mode) {
        execute(receiver,mode==1?"SET disabled_optimizers='join_filter_pushdown'":
                         mode==3?"SET disabled_optimizers='extension'":"SET disabled_optimizers=''");
        if (mode==2)execute(receiver,"PRAGMA disable_optimizer");
        auto observation=receiver.context->registered_state->GetOrCreate<ScanFilterObservation>("lemo_filter_test");
        observation->dynamic_scan=false;observation->pruned_scan=false;
        auto root=restore_native_task(receiver,*candidate,inputs);
        auto actual_result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        auto actual=collect(*actual_result);std::sort(actual.begin(),actual.end());
        require(actual==expected,"pruned Map/region filter changed the independent row bag");
        require(observation->dynamic_scan==(mode==0),"pruned Map/region dynamic filter or off contract differs");
        if (mode==0) require(observation->pruned_scan,"wide filter fixture did not exercise column pruning");
        if (mode==2)execute(receiver,"PRAGMA enable_optimizer");
    }
    // Exercise the single Shuffle sink, including failure and a fresh retry
    // on the same connection. A consumed tree must not escape the attempt.
    bool append_attempted = false;
    const NativeTaskOutputFactory rejecting = [&](uint32_t, const auto &) {
        return NativeTaskOutputSink{[&](d::DataChunk &) {
            append_attempted = true;
            throw std::runtime_error("reject region output");
        }};
    };
    fails([&] {
        auto failed = restore_native_task(receiver, tree, inputs, rejecting);
        auto result = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(failed)));
        (void)collect(*result);
    }, "reject region output");
    require(append_attempted, "region failed before reaching the Shuffle sink");
    Rows delivered;
    auto retry = restore_native_task(receiver, tree, inputs, [&](uint32_t port, const auto &types) {
        require(port == 0 && types == graph.types, "region changed the Shuffle output signature");
        return NativeTaskOutputSink{[&](d::DataChunk &chunk) {
            for (d::idx_t i = 0; i < chunk.size(); ++i) {
                auto &row = delivered.emplace_back();
                for (d::idx_t j = 0; j < chunk.ColumnCount(); ++j)
                    row.push_back(chunk.GetValue(j, i).ToString());
            }
        }};
    });
    auto retried = receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(retry)));
    require(collect(*retried) == Rows{{std::to_string(expected.size())}}, "region sink count changed");
    std::sort(delivered.begin(), delivered.end());
    require(delivered == expected, "region retry lost or duplicated output");
    std::filesystem::remove_all(directory);
}
void optimizer_contract(){
    lemo::NativeOptimizerOptions options;duckdb::DBConfig config;
    lemo::configure_native_planning_kernel(config);
    using Type = duckdb::OptimizerType;
    for (auto rule : {Type::FILTER_PUSHDOWN, Type::UNUSED_COLUMNS, Type::JOIN_ORDER,
                      Type::BUILD_SIDE_PROBE_SIDE, Type::TOP_N})
        require(!config.IsOptimizerDisabled(rule), "planning kernel lost an enabled default");
    for (auto rule : {Type::IN_CLAUSE, Type::GROUPING_SETS, Type::WINDOW_SELF_JOIN, Type::TOP_N_WINDOW_ELIMINATION})
        require(config.IsOptimizerDisabled(rule), "planning kernel lost a fixed protection");
    lemo::set_native_optimizer_rule(options, "distributed-topn", false);
    lemo::set_native_optimizer_rule(options, "window-group-limit", true);
    lemo::set_native_optimizer_rule(options, "runtime-filter", false);
    require(options.rules.size() == 3 && !options.rules.at(lemo::NativeOptimizerRule::DistributedTopN) &&
            options.rules.at(lemo::NativeOptimizerRule::WindowGroupLimit) &&
            !options.rules.at(lemo::NativeOptimizerRule::RuntimeFilter), "independent planning rules collided");
    for (const auto *name : {"build-side-probe-side",
                             "top-n", "in-clause", "closed-input-pushdown", "grouping-sets",
                             "distributed-grouping-sets"}) for(bool enabled:{false,true}) {
        const auto before = options.rules;
        bool retired = false;
        try { lemo::set_native_optimizer_rule(options, name, enabled); }
        catch (const std::invalid_argument &) { retired = true; }
        require(retired && options.rules == before, "retired optimizer switch must fail without changing policy");
    }
    bool rejected=false;try{lemo::set_native_optimizer_rule(options,"collapse-project",false);}catch(const std::invalid_argument &){rejected=true;}
    require(rejected,"legacy rule was falsely mapped to a native optimizer stage");
}

}
int main(int argc, char **argv) {
    try {
        if (argc == 2 && std::string(argv[1]) == "--subquery-classification") {
            partial_first_classification();
            partitioned_scalar_guard_roundtrip();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--ordered-joins") {
            ordered_join_contracts();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--ordered-windows") {
            ordered_hash_window_contracts();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--parquet-timestamps") {
            parquet_timestamp_input_contracts();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--parquet-decimals") {
            parquet_decimal_input_contracts();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--shuffle-footer") {
            shuffle_footer_handoff();
            return 0;
        }
        if (argc == 2 && std::string(argv[1]) == "--parquet-unsigned") {
            parquet_unsigned_input_contracts();
            return 0;
        }
        require(argc == 1,"expected --ordered-joins, --ordered-windows, or no arguments");
        const std::pair<const char *, void (*)()> scenarios[] = {
            {"verify_fragment_port_contracts", lemo::test::verify_fragment_port_contracts},
            {"partitioned_subquery_stability_contracts", partitioned_subquery_stability_contracts},
            {"partial_first_classification", partial_first_classification},
            {"partitioned_scalar_guard_roundtrip", partitioned_scalar_guard_roundtrip},
            {"values_runtime_contracts", values_runtime_contracts},
            {"roundtrip_contracts", roundtrip_contracts},
            {"intermediate_batches_contract", intermediate_batches_contract},
            {"aggregate_state_contracts", aggregate_state_contracts},
            {"rejection_contracts", rejection_contracts},
            {"distribution_contracts", distribution_contracts},
            {"join_key_capability_contracts", join_key_capability_contracts},
            {"preserved_join_lineage_contracts", preserved_join_lineage_contracts},
            {"composite_join_contracts", composite_join_contracts},
            {"ordered_join_contracts", ordered_join_contracts},
            {"aggregate_lineage_contracts", aggregate_lineage_contracts},
            {"composite_aggregate_lineage_contracts", composite_aggregate_lineage_contracts},
            {"codec_lineage_contracts", codec_lineage_contracts},
            {"window_frame_demand_contracts", window_frame_demand_contracts},
            {"unused_aggregate_index_copy_contract", unused_aggregate_index_copy_contract},
            {"composite_window_contracts", composite_window_contracts},
            {"ordered_hash_window_contracts", ordered_hash_window_contracts},
            {"window_lineage_contracts", window_lineage_contracts},
            {"dedup_lineage_contracts", dedup_lineage_contracts},
            {"composite_distinct_contracts", composite_distinct_contracts},
            {"composite_set_contracts", composite_set_contracts},
            {"codec_window_contracts", codec_window_contracts},
            {"codec_topn_contracts", codec_topn_contracts},
            {"seeded_generator_contracts", seeded_generator_contracts},
            {"offset_contracts", offset_contracts},
            {"global_ntile_phase_contracts", global_ntile_phase_contracts},
            {"local_pipeline_contracts", local_pipeline_contracts},
            {"full_outer_stage_contracts", full_outer_stage_contracts},
            {"partial_group_contracts", partial_group_contracts},
            {"set_partition_contracts", set_partition_contracts},
            {"optimizer_contract", optimizer_contract},
            {"iceberg_field_id_contracts", iceberg_field_id_contracts},
            {"map_join_execution_contracts", map_join_execution_contracts},
            {"pruned_map_filter_contracts", pruned_map_filter_contracts},
        };
        bool passed = true;
        for (const auto &[name, test] : scenarios) {
            try {
                test();
            } catch (const std::exception &error) {
                std::cerr << name << ": " << error.what() << '\n';
                passed = false;
            }
        }
        if (!passed) return 1;
        std::cout << "PASS native fragment codec, bindings, states, rejection and optimizer controls\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
