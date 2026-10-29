#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/native_planning/stage.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/function/scalar_function.hpp>
#include <duckdb/main/client_context.hpp>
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
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <algorithm>
#include <functional>
#include <iostream>
#include <stdexcept>

namespace {
namespace d = duckdb;
using cspark::NativeFragment;
using cspark::NativeFragmentInput;
using cspark::NativeFragmentSource;
using Rows = std::vector<std::vector<std::string>>;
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
        d::ScalarFunction function(d::Identifier("cspark_missing_on_receiver"), {d::LogicalType::BIGINT},
            d::LogicalType::BIGINT, d::ScalarFunction::UnaryFunction<int64_t, int64_t, TestIdentity>);
        d::CreateScalarFunctionInfo info(std::move(function));
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context, info);
    });
}
NativeFragment compile(const std::string &sql, bool optimize = true, bool custom_function = false,
    const NativeFragmentSource &source = source_a()) {
    // Every return destroys the planner, its connection and its entire database.
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::register_native_fragment_source(connection, source);
    cspark::register_native_fragment_source(connection, source_b());
    if (!optimize) execute(connection, "PRAGMA disable_optimizer");
    if (custom_function) register_test_function(connection);
    auto plan = cspark::plan_native_query(connection, parse(connection, sql));
    BindingCounter counter; counter.VisitOperator(*plan.root);
    require(counter.positions == 0, "planner returned position-bound expressions");
    if (sql.find("WHERE false") == std::string::npos) require(counter.columns > 0, "missing native column bindings");
    if (optimize && sql.find("upper(y.label)") != std::string::npos)
        require(counter.scanned_columns < 5, "native optimizer did not prune source columns");
    return cspark::serialize_native_fragment(connection, plan);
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
    auto root = cspark::restore_native_fragment(connection, fragment, inputs);
    BindingCounter counter; counter.VisitOperator(*root);
    require(counter.positions == 0, "receiver bound positions before local execution");
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    return collect(*result);
}
void roundtrip_contracts() {
    const std::string sql = "SELECT x.k AS renamed, x.v+1 AS adjusted, upper(y.label) AS tag "
        "FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k "
        "WHERE x.v>5 ORDER BY renamed,tag";
    for (bool optimize : {true, false}) {
        auto fragment = compile(sql, optimize);
        require(fragment.names == std::vector<std::string>({"renamed", "adjusted", "tag"}), "result aliases lost");
        d::DuckDB database(nullptr); d::Connection receiver(database);
        setup(receiver);
        cspark::register_native_fragment_source(receiver, source_a());
        cspark::register_native_fragment_source(receiver, source_b());
        const Rows expected{{"1", "11", "ONE"}, {"1", "11", "ONE"}, {"1", "11", "UNO"}, {"1", "11", "UNO"}};
        require(run(receiver, fragment, bind_inputs(receiver, true)) == expected, "native join/alias/bag roundtrip mismatch");
        require(run(receiver, fragment, bind_inputs(receiver, true)) == expected, "fresh rebuild was not repeatable");
        require(run(receiver, fragment, bind_inputs(receiver, true, "SELECT k,v,unused FROM a WHERE false")).empty(),
            "empty replacement input produced rows");
    }
    auto nulls = compile("SELECT upper(unused) AS value FROM cspark_fragment_input_1() WHERE k IS NULL OR v IS NULL ORDER BY value");
    auto repeated = compile("SELECT x.v FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_1() y ON x.k=y.k WHERE x.k=1");
    auto upstream = compile("SELECT v FROM cspark_fragment_input_1() WHERE v>5 ORDER BY v");
    d::DuckDB database(nullptr); d::Connection receiver(database); setup(receiver);
    cspark::register_native_fragment_source(receiver, source_a());
    fails([&] { execute(receiver, "SELECT * FROM cspark_fragment_input_1()"); }, "must be replaced before execution");
    require(run(receiver, nulls, bind_inputs(receiver)) == Rows({{"Y"}, {"Z"}}), "NULL filter/function mismatch");
    require(run(receiver, repeated, bind_inputs(receiver)) == Rows({{"10"}, {"10"}, {"10"}, {"10"}}), "self join lost multiplicity");
    require(run(receiver, upstream, bind_inputs(receiver, false, "SELECT k,v,unused FROM a WHERE k=1")) ==
        Rows({{"10"}, {"10"}}), "upstream input query was not honored");
}
void intermediate_batches_contract() {
    auto producer = compile("SELECT k,v+1 AS v,unused FROM cspark_fragment_input_1() WHERE k%2=0");
    auto intermediate = source_a(); intermediate.identity = "upstream-fragment@revision-1";
    auto consumer = compile("SELECT k AS renamed,v,upper(unused) FROM cspark_fragment_input_1() WHERE v IS NOT NULL ORDER BY renamed",
        true, false, intermediate);
    d::DuckDB receiving_database(nullptr); d::Connection receiver(receiving_database);
    execute(receiver, "CREATE TABLE intermediate(k BIGINT,v BIGINT,unused VARCHAR)");
    cspark::register_native_fragment_source(receiver, intermediate);
    size_t batches = 0, rows = 0;
    {
        d::DuckDB producing_database(nullptr); d::Connection producing(producing_database);
        execute(producing, "CREATE TABLE a AS SELECT i::BIGINT k,CASE WHEN i%11=0 THEN NULL ELSE i*3 END::BIGINT v,"
            "'row-'||i::VARCHAR AS unused FROM range(12000) t(i)");
        cspark::register_native_fragment_source(producing, source_a());
        auto root = cspark::restore_native_fragment(producing, producer, bind_inputs(producing));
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
struct PackedState {
    std::string bytes;
    d::LogicalType type;
};
PackedState pack_state(d::Connection &connection,const std::string &call,const std::string &filter={}) {
    const auto tail=" FROM cspark_fragment_input_1()"+filter;
    auto exported=cspark::plan_native_query(connection,parse(connection,"SELECT "+call+" EXPORT_STATE"+tail));
    auto packed=cspark::plan_native_query(connection,parse(connection,
        "SELECT cspark_native_state_pack_v1("+call+" EXPORT_STATE)"+tail));
    const auto fragment=cspark::serialize_native_fragment(connection,packed);
    require(fragment.state_codec,"packed aggregate did not record state codec");
    bool any_input=false;
    for(const auto &entry:cspark::native_distribution_requirements(*packed.root,5))
        for(const auto &child:entry.children)any_input=any_input || child.kind==cspark::NativeDistributionKind::Any;
    require(any_input,"partial aggregate unexpectedly requires complete group input");
    auto root=cspark::restore_native_fragment(connection,fragment,bind_inputs(connection));
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    require(!result->HasError(),result->HasError()?result->GetError():"state producer failed");
    auto chunk=result->Fetch();require(chunk && chunk->size()==1,"state producer cardinality");
    const auto value=chunk->GetValue(0,0);require(!value.IsNull(),"state envelope was NULL");
    return {d::StringValue::Get(value),exported.types[0]};
}
NativeFragment decode_state(d::Connection &connection,const PackedState &state) {
    auto node=d::make_uniq<d::SelectNode>();node->from_table=d::make_uniq<d::EmptyTableRef>();
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    args.push_back(d::ConstantExpression::FromValue(d::Value::BLOB_RAW(state.bytes)));
    args.push_back(d::ConstantExpression::FromValue(d::Value::TYPE(state.type)));
    auto unpack=d::make_uniq<d::FunctionExpression>(d::Identifier(cspark::native_state_unpack),std::move(args));
    d::vector<d::unique_ptr<d::ParsedExpression>> finalize;finalize.push_back(std::move(unpack));
    node->select_list.push_back(d::make_uniq<d::FunctionExpression>(d::Identifier("finalize"),std::move(finalize)));
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
    auto plan=cspark::plan_native_query(connection,std::move(statement));
    return cspark::serialize_native_fragment(connection,plan);
}
void aggregate_state_contracts() {
    std::vector<NativeFragment> values,invalid;
    {
        d::DuckDB database(nullptr);d::Connection owner(database);setup(owner);
        cspark::register_native_fragment_source(owner,source_a());
        execute(owner,"PRAGMA disable_optimizer");
        const auto average=pack_state(owner,"avg(v)");
        const auto count=pack_state(owner,"count(v)");
        values.push_back(decode_state(owner,average));values.push_back(decode_state(owner,count));
        values.push_back(decode_state(owner,pack_state(owner,"avg(v)"," WHERE false")));
        values.push_back(decode_state(owner,pack_state(owner,"count(v)"," WHERE false")));
        auto wrong=average;wrong.type=count.type;invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes[0]='X';invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes.resize(wrong.bytes.size()/2);invalid.push_back(decode_state(owner,wrong));
        wrong=average;wrong.bytes+="trailing";invalid.push_back(decode_state(owner,wrong));
    } // All producer connections, chunks, bind data and instances are gone.
    d::DuckDB database(nullptr);d::Connection receiver(database);
    const std::vector<Rows> expected{{{"22.5"}},{{"4"}},{{"<NULL>"}},{{"0"}}};
    for(size_t i=0;i<values.size();++i)require(run(receiver,values[i],{})==expected[i],"cross-instance aggregate state changed value/empty semantics");
    fails([&]{run(receiver,invalid[0],{});},"function/type mismatch");
    fails([&]{run(receiver,invalid[1],{});},"envelope version/build/size mismatch");
    fails([&]{run(receiver,invalid[2],{});},"");
    fails([&]{run(receiver,invalid[3],{});},"trailing native aggregate state bytes");
    auto downgraded=values[0];downgraded.state_codec=false;
    fails([&]{run(receiver,downgraded,{});},"state format mismatch");
    require(run(receiver,values[0],{})==expected[0],"state rejection poisoned receiver");
}
void rejection_contracts() {
    auto fragment = compile("SELECT v+1 AS value FROM cspark_fragment_input_1() WHERE k=1");
    d::DuckDB database(nullptr); d::Connection receiver(database); setup(receiver);
    cspark::register_native_fragment_source(receiver, source_a());
    fails([&] { cspark::restore_native_fragment(receiver, fragment, {}); }, "missing native fragment input");
    auto duplicate = bind_inputs(receiver); duplicate.push_back({source_a(), query(receiver, "SELECT * FROM a")});
    fails([&] { cspark::restore_native_fragment(receiver, fragment, duplicate); }, "duplicate native fragment input");
    auto stale = bind_inputs(receiver); stale[0].source.identity = "orders@snapshot-12";
    fails([&] { cspark::restore_native_fragment(receiver, fragment, stale); }, "source identity mismatch");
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
        cspark::register_native_fragment_source(wrong, expected);
        fails([&] { cspark::restore_native_fragment(wrong, fragment, {}); },
            schema ? "source schema mismatch" : "source identity mismatch");
    }
    d::DuckDB missing_database(nullptr); d::Connection missing(missing_database);
    fails([&] { cspark::restore_native_fragment(missing, fragment, {}); }, "cspark_fragment_input_1");
    auto function = compile("SELECT cspark_missing_on_receiver(v) FROM cspark_fragment_input_1()", true, true);
    fails([&] { run(receiver, function, bind_inputs(receiver)); }, "cspark_missing_on_receiver");
    auto failing = compile("SELECT CAST(unused AS BIGINT) FROM cspark_fragment_input_1()");
    fails([&] { run(receiver, failing, bind_inputs(receiver)); }, "Conversion Error");
    require(run(receiver, fragment, bind_inputs(receiver)) == Rows({{"11"}, {"11"}}), "failure poisoned receiver state");
    auto aggregate=compile("SELECT count(*) FROM cspark_fragment_input_1()");
    require(aggregate.partitioning && aggregate.partitioning->scope==cspark::NativePartitionScope::Single,"aggregate scope not Single");
    aggregate.partitioning->scope=cspark::NativePartitionScope::RowLocal;
    fails([&]{run(receiver,aggregate,bind_inputs(receiver));},"partition contract mismatch");
    execute(receiver, "SELECT 1");
    fails([&] { cspark::plan_native_query(receiver, parse(receiver, "CREATE TABLE forbidden(i INT)")); }, "SELECT only");
    fails([&] { cspark::plan_native_query(receiver, parse(receiver, "SELECT $1")); }, "unresolved parameters");
}
} // namespace

void distribution_contracts() {
    using K = cspark::NativeDistributionKind;
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::register_native_fragment_source(connection, source_a());
    cspark::register_native_fragment_source(connection, source_b());
    execute(connection, "PRAGMA disable_optimizer");
    const std::string from = " FROM cspark_fragment_input_1() x ";
    const std::string right = " cspark_fragment_input_2() y ON ";
    for (const auto &join : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"}) {
        for (const auto &condition : {"x.k=y.k", "x.k IS NOT DISTINCT FROM y.k", "x.k=y.k AND x.v>y.k"}) {
            auto plan = cspark::plan_native_query(connection, parse(connection, "SELECT x.v" + from + join + right + condition));
            auto before = cspark::serialize_native_fragment(connection, plan).payload;
            auto requirements = cspark::native_distribution_requirements(*plan.root, 7);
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
            require(before == cspark::serialize_native_fragment(connection, plan).payload, "analysis modified native graph");
        }
    }
    for (const auto &condition : {"x.k<y.k", "x.k+1=y.k", "x.unused=y.label", "x.k IS DISTINCT FROM y.k"}) {
        auto plan = cspark::plan_native_query(connection, parse(connection, "SELECT x.v" + from + "JOIN" + right + condition));
        for (const auto &entry : cspark::native_distribution_requirements(*plan.root, 3)) {
            auto *op = plan.root.get();
            for (auto index : entry.path) op = op->children[index].get();
            if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN) continue;
            for (const auto &child : entry.children)
                require(child.kind == K::Single && !child.key_field, "unsafe partitioned Join requirement");
        }
    }
    auto reordered = cspark::plan_native_query(connection, parse(connection,
        "SELECT x.v FROM (SELECT v,k FROM cspark_fragment_input_1()) x JOIN "
        "cspark_fragment_input_2() y ON x.k=y.k"));
    bool remapped = false;
    for (const auto &entry : cspark::native_distribution_requirements(*reordered.root, 3)) {
        if (entry.children.size() != 2 || entry.children[0].kind != K::Hash) continue;
        require(entry.children[0].key_field == 1 && entry.children[1].key_field == 0,
            "projection output position confused with original source position");
        remapped = true;
    }
    require(remapped, "reordered child Join not analyzed");
    auto mark = cspark::plan_native_query(connection, parse(connection,
        "SELECT x.k IN (SELECT k FROM cspark_fragment_input_2())" + from));
    bool marked = false;
    for (const auto &entry : cspark::native_distribution_requirements(*mark.root, 3)) {
        auto *op = mark.root.get();
        for (auto index : entry.path) op = op->children[index].get();
        if (op->type != d::LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
            op->Cast<d::LogicalComparisonJoin>().join_type != d::JoinType::MARK) continue;
        marked = true;
        require(entry.children[0].kind == K::Single && entry.children[1].kind == K::Single,
            "MARK Join loses cross-partition NULL semantics");
    }
    require(marked, "MARK fixture did not retain native MARK Join");
    execute(connection, "PRAGMA enable_optimizer");
    auto plan = cspark::plan_native_query(connection, parse(connection,
        "SELECT x.v" + from + "JOIN" + right + "x.k=y.k ORDER BY x.v LIMIT 5"));
    size_t hash = 0, single = 0;
    for (const auto &entry : cspark::native_distribution_requirements(*plan.root, 5))
        for (const auto &child : entry.children) {
            if (child.kind == K::Hash) ++hash;
            if (child.kind == K::Single) ++single;
        }
    require(hash == 2 && single > 0, "optimized Join/global limit requirements missing");
    fails([&] { cspark::native_distribution_requirements(*plan.root, 0); }, "bucket count");
    fails([&] { cspark::native_distribution_requirements(*plan.root, 4097); }, "bucket count");
}

void automatic_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr); d::Connection connection(database);
    register_native_fragment_source(connection, source_a());
    register_native_fragment_source(connection, source_b());
    auto occupied = source_a(); occupied.port = 3; occupied.identity = "caller-private-source";
    register_native_fragment_source(connection, occupied);
    NativeSourceFiles a{{1,"orders@snapshot-11",{{1,"k",{},true},{2,"v",{},true},
        {3,"unused",{TypeKind::Varchar,0,0},true}}},{"/native/a.parquet","/native/b.parquet"}};
    NativeSourceFiles b{{2,"dimension@snapshot-7",{{17,"k",{},true},
        {18,"label",{TypeKind::Varchar,0,0},true}}},{"/native/dimension.parquet"}};
    const Schema output{{31,"outkey",{},true},{32,"payload",{},true},{33,"label",{TypeKind::Varchar,0,0},true}};
    const std::string sql="SELECT x.k AS outkey,x.v+1 AS payload,upper(y.label) AS label "
        "FROM (SELECT v,k FROM cspark_fragment_input_1() WHERE v>0) x JOIN "
        "(SELECT label,k FROM cspark_fragment_input_2()) y ON x.k=y.k WHERE x.v<100";
    auto plan=plan_native_query(connection,parse(connection,sql));
    const auto before=serialize_native_fragment(connection,plan).payload;
    auto stages=lower_native_query(connection,plan,{b,a},output,7); // Binding is by port, not argument order.
    require(stages.stages.size()==3 && stages.stages.back().tasks.size()==7,"automatic Stage shape");
    require(stage_output_schema(stages.stages.back())==output,"automatic output signature");
    size_t producers=0;
    for(size_t side=0;side<2;++side) {
        const auto &stage=stages.stages[side];
        producers+=stage.tasks.size();
        require(stage.native_fragment->sources.size()==1 && stage.native_fragment->output_schema.size()==2,
            "column pruning/source boundary lost");
        require(stage.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,
            "producer pipeline not kept row-local");
    }
    require(producers==3,"fixed source files not mapped to producer Tasks");
    require(serialize_native_fragment(connection,plan).payload==before,"split modified original graph");
    auto repeated=lower_native_query(connection,plan,{a,b},output,7);
    require(encode_plan(stages,"repeat")==encode_plan(repeated,"repeat"),"repeated split changed contracts");
    register_native_fragment_source(connection,occupied); // The caller's registered state is untouched.
    auto wrong=a;wrong.source.schema[0].type={TypeKind::Integer,0,0};
    fails([&]{lower_native_query(connection,plan,{wrong,b},output,7);},"source identity/schema mismatch");
    wrong=a;wrong.source.identity="latest";
    fails([&]{lower_native_query(connection,plan,{wrong,b},output,7);},"source identity/schema mismatch");
    fails([&]{lower_native_query(connection,plan,{a},output,7);},"source coverage");
    fails([&]{lower_native_query(connection,plan,{a,a},output,7);},"duplicate source");
    fails([&]{lower_native_query(connection,plan,{a,b},output,0);},"invalid buckets");
    auto wrong_output=output;wrong_output[1].name="wrong";
    fails([&]{lower_native_query(connection,plan,{a,b},wrong_output,7);},"compiled signature");
    auto ordered=plan_native_query(connection,parse(connection,sql+" ORDER BY outkey LIMIT 5"));
    fails([&]{lower_native_query(connection,ordered,{a,b},output,7);},"row-local consumers");
    auto range=plan_native_query(connection,parse(connection,
        "SELECT x.k FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k<y.k"));
    fails([&]{lower_native_query(connection,range,{a,b},{{1,"k",{},true}},7);},"Hash key");
    auto nested=plan_native_query(connection,parse(connection,
        "SELECT x.k FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k "
        "JOIN cspark_fragment_input_2() z ON x.k=z.k"));
    fails([&]{lower_native_query(connection,nested,{a,b},{{1,"k",{},true}},7);},"row-local producers");
    const std::string aggregate_sql="SELECT x.v AS g, count(*) AS n, CAST(sum(y.k) AS BIGINT) AS total "
        "FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k GROUP BY x.v HAVING count(*)>1";
    auto aggregate=plan_native_query(connection,parse(connection,aggregate_sql));
    Schema aggregate_output{{1,"g",{},true},{2,"n",{},true},{3,"total",{},true}};
    const auto aggregate_before=serialize_native_fragment(connection,aggregate).payload;
    auto gathered=lower_native_aggregate(connection,aggregate,{a,b},aggregate_output,7);
    require(serialize_native_fragment(connection,aggregate).payload==aggregate_before,"aggregate split changed original graph");
    require(gathered.stages.size()==4 && gathered.stages[2].tasks.size()==7 && gathered.stages[3].tasks.size()==7,"aggregate Stage shape");
    require(gathered.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashAggregate,"aggregate scope");
    require(gathered.stages.back().tasks[0].inputs.size()==7,"aggregate did not Gather all Join tasks");
    require(encode_plan(decode_plan(encode_plan(gathered,"agg"),"agg"),"agg")==encode_plan(gathered,"agg"),"aggregate Stage codec");
    auto broken=gathered;broken.stages.back().tasks[0].inputs.pop_back();broken.stages.back().tasks[0].input_ports[0].inputs.pop_back();
    fails([&]{validate_plan(broken);},"incomplete shuffle coverage");
    broken=gathered;broken.stages.back().tasks.push_back(broken.stages.back().tasks[0]);
    fails([&]{validate_plan(broken);},"duplicate task");
    broken=gathered;broken.stages[2].exchanges[0].key_field=2;
    fails([&]{validate_plan(broken);},"mismatch");
    broken=gathered;broken.stages.back().tasks[1].inputs[0].producer->partition=0;
    fails([&]{validate_plan(broken);},"split across consumers");
    auto global=plan_native_query(connection,parse(connection,
        "SELECT count(*) AS n FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k"));
    const auto global_stage=lower_native_aggregate(connection,global,{a,b},{{1,"n",{},true}},7);
    require(global_stage.stages.back().tasks.size()==1 && global_stage.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,"global aggregate lost Gather");
    auto variable=plan_native_query(connection,parse(connection,
        "SELECT x.k AS g,min(y.label) AS label FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k GROUP BY x.k"));
    const auto complete=lower_native_aggregate(connection,variable,{a,b},{{1,"g",{},true},{2,"label",{TypeKind::Varchar},true}},7);
    require(complete.stages[2].native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        complete.stages[2].native_fragment->format_version==2 && complete.stages.back().native_fragment->format_version==2,
        "variable-size MIN did not retain complete-group fallback");
    // Inspect the proof directly: optimization may rewrite grouping sets to an unsupported CTE.
    execute(connection,"PRAGMA disable_optimizer");
    auto sets=plan_native_query(connection,parse(connection,
        "SELECT k AS g,count(*) AS n FROM cspark_fragment_input_1() GROUP BY GROUPING SETS ((k),())"));
    const auto sets_fragment=serialize_native_fragment(connection,sets);
    require(sets_fragment.partitioning->scope==NativePartitionScope::Single,"grouping sets falsely proved Hash");
    auto grouped_fragment=compile("SELECT k,count(*) FROM cspark_fragment_input_1() GROUP BY k");
    d::DuckDB receiver_db(nullptr);d::Connection receiver(receiver_db);setup(receiver);
    register_native_fragment_source(receiver,source_a());
    auto expected_grouped=run(receiver,grouped_fragment,bind_inputs(receiver));
    auto conservative=grouped_fragment;conservative.partitioning=cspark::NativePartitionContract{};
    auto actual_grouped=run(receiver,conservative,bind_inputs(receiver));
    std::sort(expected_grouped.begin(),expected_grouped.end());std::sort(actual_grouped.begin(),actual_grouped.end());
    require(actual_grouped==expected_grouped,"old Single grouped fragment changed result");
    grouped_fragment.partitioning->keys[0].field=1; // An existing column which is not a group key.
    fails([&]{run(receiver,grouped_fragment,bind_inputs(receiver));},"partition contract mismatch");

    fails([&]{native_intermediate_schema({d::LogicalType::HUGEINT});},"unsupported native intermediate type");
    const d::vector<d::LogicalType> types{d::LogicalType::BIGINT,d::LogicalType::DECIMAL(18,3),d::LogicalType::BOOLEAN,
        d::LogicalType::VARCHAR,d::LogicalType::DATE,d::LogicalType::INTEGER,d::LogicalType::DOUBLE,
        d::LogicalType::SMALLINT,d::LogicalType::FLOAT,d::LogicalType::UUID,d::LogicalType::BLOB,
        d::LogicalType::TIMESTAMP,d::LogicalType::TIME,d::LogicalType::TIMESTAMP_TZ,d::LogicalType::TINYINT,
        d::LogicalType::UTINYINT,d::LogicalType::USMALLINT,d::LogicalType::UINTEGER,d::LogicalType::UBIGINT};
    const auto fields=native_intermediate_schema(types);
    const auto signature=native_source_definition({4,"type-contract",fields});
    require(signature.types==std::vector<d::LogicalType>(types.begin(),types.end()),"intermediate type mapping changed native types");
    for(size_t i=0;i<fields.size();++i) require(fields[i].id==i+1 && fields[i].nullable,"intermediate field identity/nullability");
}

int main() {
    try {
        roundtrip_contracts();
        intermediate_batches_contract();
        rejection_contracts();
        aggregate_state_contracts();
        distribution_contracts();
        automatic_stage_contracts();
        std::cout << "PASS native planning, cross-instance fragments, input remapping and rejection contracts\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
