#include "cspark/plan/native_query.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/native_planning/range.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/native_planning/stage.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/state.hpp"
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/error_data.hpp>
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
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/window_range_info.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <algorithm>
#include <functional>
#include <cmath>
#include <limits>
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
void streaming_generator_contracts() {
    d::DBConfig generator_limits;
    generator_limits.SetOptionByName(d::Identifier("memory_limit"),d::Value("64MiB"));
    generator_limits.SetOptionByName(d::Identifier("max_temp_directory_size"),d::Value("0B"));
    d::DuckDB database(nullptr,&generator_limits),other(nullptr,&generator_limits);d::Connection owner(database),receiver(other);
    const auto sql=[](const std::string &start,const std::string &end,const std::string &step,const std::string &suffix="",bool empty=false){return "SELECT g.value FROM (SELECT ("+start+")::BIGINT a,("+end+")::BIGINT b,("+step+")::BIGINT s"+(empty?" WHERE FALSE":"")+") seed,generate_series(seed.a,seed.b,seed.s) g(value)"+suffix;};
    for(const auto &query:std::vector<std::string>{sql("1","3","1"),sql("3","1","-1"),sql("1","3","NULL"),sql("NULL","3","0"),sql("1","3","0"," LIMIT 0"),sql("1","3","0","",true),sql("-9223372036854775808","9223372036854775807","1"," LIMIT 1")}) {
        auto plan=cspark::plan_native_query(owner,parse(owner,query));const auto fragment=cspark::serialize_native_fragment(owner,plan);
        require(run(receiver,fragment,{})==collect(*owner.Query(query)),"streaming generator NULL/empty/limit/cross-instance contract changed");
        if(fragment.generators){auto schema=cspark::native_intermediate_schema(plan.types);schema[0].name=fragment.names[0];const auto task=cspark::native_task_fragment(fragment,{},schema);
            require(task.format_version==16 && cspark::native_task_protocol(task)==24,"actual generator graph lost Task24");
            require(cspark::decode_native_task_fragment(cspark::encode_native_task_fragment(task)).generators,"generator Task codec lost capability");
            auto old=fragment;old.generators=false;fails([&]{(void)cspark::restore_native_fragment(receiver,old,{});},"generator graph capability mismatch");
        }
    }
    auto zero=cspark::plan_native_query(owner,parse(owner,sql("1","3","0")));
    const auto zero_fragment=cspark::serialize_native_fragment(owner,zero);
    fails([&]{(void)run(receiver,zero_fragment,{});},"interval cannot be 0");
    auto forged=cspark::plan_native_query(owner,parse(owner,sql("1","3","1")));
    std::function<void(d::LogicalOperator &)> corrupt=[&](d::LogicalOperator &node){if(node.type==d::LogicalOperatorType::LOGICAL_GET){auto &get=node.Cast<d::LogicalGet>();if(get.function.GetName()=="generate_series")get.function.in_out_function=nullptr;}for(auto &child:node.children)corrupt(*child);};corrupt(*forged.root);
    fails([&]{(void)cspark::serialize_native_fragment(owner,forged);},"registered source proxies or builtin generator");
    cspark::NativeQuery query;query.native_query=true;query.native_query_version=22;query.format_version=3;query.native_root=1;query.relational=cspark::LogicalPlan{};
    cspark::NativeQueryGenerator generator;generator.type={cspark::TypeKind::Integer};const auto integer32=[](int64_t number){auto value=std::make_shared<cspark::BoundExpression>(*cspark::integer_expression(number));value->type={cspark::TypeKind::Integer};return cspark::Expression(value);};generator.start=integer32(1);generator.end=integer32(3);generator.step=integer32(1);
    cspark::NativeQueryInput input;input.kind=cspark::NativeQueryInputKind::IntegerSeries;input.alias="g";input.schema={{1,"value",generator.type,false}};input.generator=generator;
    cspark::NativeQueryBlock block;block.inputs={input};block.joins={{1,0,0,cspark::NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=input.schema;block.projections={{"value",cspark::bind_column(1,"s1",input.schema,"value")}};
    query.native_blocks={block};query.relational->output_schema=block.output_schema;const auto compiled=cspark::compile_native_query(query,{},3);
    require(compiled.stages.size()==1 && compiled.stages[0].native_fragment && compiled.stages[0].native_fragment->generators,"owned FROM generator lost complete native streaming graph");
    auto root=cspark::restore_native_task(receiver,*compiled.stages[0].native_fragment,{});const auto generator_graph=root->ToString();auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    auto generator_rows=collect(*result);std::string row_diagnostic;for(const auto &row:generator_rows){row_diagnostic+="[";for(const auto &cell:row)row_diagnostic+=cell+",";row_diagnostic+="]";}
    std::sort(generator_rows.begin(),generator_rows.end());
    require(generator_rows==Rows({{"1"},{"2"},{"3"}}),"owned Integer generator returned wrong values actual="+row_diagnostic+" graph="+generator_graph);
    const auto marker=[](const std::string &name,uint32_t slot,cspark::DataType type=cspark::DataType{}){cspark::BoundExpression value{cspark::ExpressionKind::Scalar,type,false};value.name=name;value.integer=slot;return std::make_shared<const cspark::BoundExpression>(std::move(value));};
    std::string owned_diagnostic;
    const auto run_owned=[&](const cspark::NativeQuery &value){auto stages=cspark::compile_native_query(value,{},3);require(stages.stages.size()==1 && stages.stages[0].native_fragment,"ProjectSet escaped complete native domain");auto root=cspark::restore_native_task(receiver,*stages.stages[0].native_fragment,{});owned_diagnostic=" graph="+root->ToString();auto result=receiver.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));auto rows=collect(*result);std::string actual=" actual=";for(const auto &row:rows){actual+="[";for(const auto &cell:row)actual+=cell+",";actual+="]";}owned_diagnostic=actual+owned_diagnostic;return rows;};
    auto enormous=query;auto &enormous_input=enormous.native_blocks[0].inputs[0];enormous_input.schema[0].type={};enormous_input.generator->type={};
    enormous_input.generator->start=cspark::integer_expression(std::numeric_limits<int64_t>::min());enormous_input.generator->end=cspark::integer_expression(std::numeric_limits<int64_t>::max());enormous_input.generator->step=cspark::integer_expression(1);
    auto &enormous_block=enormous.native_blocks[0];enormous_block.projections={{"value",cspark::bind_column(1,"s1",enormous_input.schema,"value")}};enormous_block.output_schema=enormous_input.schema;enormous.relational->output_schema=enormous_input.schema;enormous_block.has_slice=true;enormous_block.limit=1;
    fails([&]{(void)run_owned(enormous);},"integer series exceeds native signed row-index contract");
    auto supported_enormous=enormous;supported_enormous.native_blocks[0].inputs[0].generator->start=cspark::integer_expression(1);
    const auto enormous_rows=run_owned(supported_enormous);require(enormous_rows==Rows({{"1"}}),"owned FROM supported huge range LIMIT1 failed bounded streaming demand"+owned_diagnostic);
    auto projected=query;auto &target=projected.native_blocks[0];target.inputs.clear();target.joins.clear();target.join_root=0;
    generator.type={};generator.start=cspark::integer_expression(1);generator.end=cspark::integer_expression(2);generator.step=cspark::integer_expression(1);target.project_set=cspark::NativeQueryProjectSet{generator,cspark::NativeQueryProjectSetPhase::AfterWindow};
    const auto series=marker("__cspark_native_series_value",1);target.projections={{"value",series}};target.output_schema={{1,"value",{},false}};projected.relational->output_schema=target.output_schema;
    require(run_owned(projected)==Rows({{"1"},{"2"}}),"source-free ProjectSet rows changed");
    auto enormous_project=projected;enormous_project.native_blocks[0].project_set->generator=*enormous_input.generator;enormous_project.native_blocks[0].has_slice=true;enormous_project.native_blocks[0].limit=1;
    fails([&]{(void)run_owned(enormous_project);},"integer series exceeds native signed row-index contract");
    enormous_project.native_blocks[0].project_set->generator.start=cspark::integer_expression(1);
    const auto enormous_project_rows=run_owned(enormous_project);require(enormous_project_rows==Rows({{"1"}}),"owned ProjectSet supported huge range LIMIT1 failed bounded streaming demand"+owned_diagnostic);
    auto unused=projected;unused.native_blocks[0].projections[0].expression=cspark::integer_expression(9);unused.native_blocks[0].project_set->generator.step=cspark::integer_expression(0);
    fails([&]{(void)run_owned(unused);},"interval cannot be 0");
    unused.native_blocks[0].has_slice=true;unused.native_blocks[0].limit=0;require(run_owned(unused).empty(),"LIMIT0 consumed ProjectSet initialization");
    cspark::Schema seed_schema{{1,"n",{},true}};cspark::NativeQueryInput seeds;seeds.kind=cspark::NativeQueryInputKind::Values;seeds.alias="s1";seeds.schema=seed_schema;seeds.rows={{cspark::integer_expression(2)},{cspark::integer_expression(1)}};
    target.inputs={seeds};target.joins={{1,0,0,cspark::NativeJoinKind::Inner,{}}};target.join_root=1;
    const auto n=cspark::bind_column(1,"s1",seed_schema,"n");target.projections={{"n",n},{"value",series}};target.output_schema={{1,"n",{},true},{2,"value",{},false}};projected.relational->output_schema=target.output_schema;
    target.project_set->phase=cspark::NativeQueryProjectSetPhase::AfterOrder;target.order={{n,false,true}};target.has_slice=true;target.limit=2;target.offset=1;
    require(run_owned(projected)==Rows({{"1","2"},{"2","1"}}),"AfterOrder ProjectSet lost seed order or sliced before expansion");
    target.has_slice=false;target.limit.reset();target.offset=0;target.inputs[0].rows={{cspark::integer_expression(1)},{cspark::integer_expression(1)},{cspark::integer_expression(2)}};
    target.distinct_on={n};require(run_owned(projected)==Rows({{"1","1"},{"1","2"},{"2","1"},{"2","2"}}),"DISTINCT ON selected after late ProjectSet");
    target.distinct_on.clear();target.order.clear();target.project_set->phase=cspark::NativeQueryProjectSetPhase::BeforeGroup;target.aggregation=true;target.groups={series};
    cspark::NativeQueryAggregate count;count.function="count_star";count.type={};target.aggregates={count};const auto counted=marker("__cspark_native_aggregate",1);
    target.projections={{"value",series},{"count",counted}};target.output_schema={{1,"value",{},false},{2,"count",{},false}};projected.relational->output_schema=target.output_schema;
    target.order={{series,false,true}};require(run_owned(projected)==Rows({{"1","3"},{"2","3"}}),"ProjectSet did not run before grouping");
    target.aggregation=false;target.groups.clear();target.aggregates.clear();target.order.clear();target.inputs[0].rows={{cspark::integer_expression(1)},{cspark::integer_expression(2)}};
    cspark::NativeQueryWindow window;window.function="count_star";window.type={};window.end=cspark::NativeWindowBoundary::UnboundedFollowing;window.partitions={series};target.windows={window};const auto window_count=marker("__cspark_native_window",1);
    target.project_set->phase=cspark::NativeQueryProjectSetPhase::BeforeWindow;target.projections={{"n",n},{"value",series},{"count",window_count}};target.output_schema={{1,"n",{},true},{2,"value",{},false},{3,"count",{},false}};projected.relational->output_schema=target.output_schema;
    auto window_rows=run_owned(projected);std::sort(window_rows.begin(),window_rows.end());require(window_rows==Rows({{"1","1","2"},{"1","2","2"},{"2","1","2"},{"2","2","2"}}),"ProjectSet did not feed complete window partitions");
    target.project_set->phase=cspark::NativeQueryProjectSetPhase::AfterWindow;target.windows[0].partitions.clear();window_rows=run_owned(projected);std::sort(window_rows.begin(),window_rows.end());require(window_rows==Rows({{"1","1","2"},{"1","2","2"},{"2","1","2"},{"2","2","2"}}),"late ProjectSet expanded before owner window");
    target.windows.clear();target.inputs[0].rows={{cspark::integer_expression(1)},{cspark::integer_expression(1)}};target.distinct=true;target.projections={{"value",series}};target.output_schema={{1,"value",{},false}};projected.relational->output_schema=target.output_schema;
    auto distinct_rows=run_owned(projected);std::sort(distinct_rows.begin(),distinct_rows.end());require(distinct_rows==Rows({{"1"},{"2"}}),"ordinary DISTINCT ran before generated values");
}
void values_runtime_contracts() {
    d::DuckDB database(nullptr),other_database(nullptr);
    d::Connection owner(database),receiver(other_database);
    bool feature=false;
    for(const auto &sql:std::vector<std::string>{
        "SELECT * FROM (VALUES (1::BIGINT,1.500::DECIMAL(12,3)),(NULL,0.125),(1,1.500)) v(k,n)",
        "SELECT * FROM (VALUES (1::BIGINT),(NULL)) v(k) WHERE false",
        "WITH v AS (SELECT * FROM (VALUES (1::BIGINT),(2),(NULL)) q(k)) SELECT k FROM (SELECT k FROM v) nested"}) {
        auto plan=cspark::plan_native_query(owner,parse(owner,sql));
        const auto fragment=cspark::serialize_native_fragment(owner,plan);
        require(cspark::native_fragment_sources(*plan.root).empty(),"VALUES became a fixed source proxy");
        require(run(receiver,fragment,{})==collect(*owner.Query(sql)),"VALUES cross-instance bag or NULL/decimal mismatch");
        if(fragment.values) {
            feature=true;
            auto schema=cspark::native_intermediate_schema(plan.types);
            for(size_t i=0;i<schema.size();++i)schema[i].name=fragment.names.at(i);
            const auto task=cspark::native_task_fragment(fragment,{},schema);
            require(task.format_version==14 && cspark::native_task_protocol(task)==21,"actual VALUES graph lost Task21");
            const auto decoded=cspark::decode_native_task_fragment(cspark::encode_native_task_fragment(task));
            require(decoded.values && decoded.sources.empty(),"VALUES Task codec lost zero-source capability");
            auto old=fragment;old.values=false;
            fails([&]{(void)cspark::restore_native_fragment(receiver,old,{});},"VALUES graph capability mismatch");
        }
    }
    for(const auto &predicate:{"IN","NOT IN"}) {
        const std::string sql="SELECT k,k "+std::string(predicate)+" (1,3,7,11,17,23,29,31,37,41,43,47,NULL,7) FROM (VALUES (1),(2),(7),(NULL)) v(k) ORDER BY k NULLS LAST";
        auto plan=cspark::plan_native_query(owner,parse(owner,sql));
        const auto fragment=cspark::serialize_native_fragment(owner,plan);
        require(fragment.values,"optimized constant IN collection lost VALUES capability");
        require(run(receiver,fragment,{})==collect(*owner.Query(sql)),"optimized constant IN collection lost NULL/duplicate semantics across instances");
    }
    require(feature,"VALUES capability fixture was optimized away");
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

void multi_join_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr); d::Connection connection(database);
    const Schema schema{{1,"k",{},true},{2,"v",{},true}};
    std::vector<NativeSourceFiles> sources;
    for(uint32_t port=1;port<=4;++port) {
        NativeTaskSource source{port,"multi-"+std::to_string(port),schema};
        register_native_fragment_source(connection,native_source_definition(source));
        sources.push_back({source,{"/native/"+std::to_string(port)+"a.parquet","/native/"+std::to_string(port)+"b.parquet"}});
    }
    const Schema output{{1,"ak",{},true},{2,"bv",{},true},{3,"cv",{},true}};
    for(const std::string &joins : {
        "cspark_fragment_input_1() a JOIN cspark_fragment_input_2() b ON a.k=b.k JOIN cspark_fragment_input_3() c ON b.v=c.k",
        "(cspark_fragment_input_1() a FULL JOIN cspark_fragment_input_2() b ON a.k=b.k) LEFT JOIN cspark_fragment_input_3() c ON b.v=c.k",
        "cspark_fragment_input_1() a RIGHT JOIN (cspark_fragment_input_2() b LEFT JOIN cspark_fragment_input_3() c ON b.v=c.k) ON a.k=b.k"}) {
        auto plan=plan_native_query(connection,parse(connection,"SELECT a.k AS ak,b.v AS bv,c.v AS cv FROM "+joins));
        const auto before=serialize_native_fragment(connection,plan).payload;
        auto stages=lower_native_query(connection,plan,{sources[2],sources[0],sources[1]},output,5);
        require(stages.stages.size()==5 && stages.stages.back().tasks.size()==5,"three-source Join tree Stage shape");
        require(serialize_native_fragment(connection,plan).payload==before,"multi Join split changed original graph");
        require(stage_output_schema(stages.stages.back())==output,"multi Join output signature");
        size_t scan_tasks=0,joins_count=0;
        for(const auto &stage:stages.stages) {
            if(stage.native_fragment->partitioning.scope==NativePartitionScope::RowLocal)scan_tasks+=stage.tasks.size();
            else if(stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin)++joins_count;
        }
        require(scan_tasks==6 && joins_count==2,"multi Join source Task or binary Join coverage");
        auto incomplete=stages;
        auto &last=incomplete.stages.back().tasks[0];
        auto &port=last.input_ports[0];
        if(port.inputs.size()<2)throw std::runtime_error("fixture lacks intermediate producers");
        // Removing a block from only the logical read leaves a dangling input;
        // validation must reject before any Stage can be scheduled.
        port.inputs.pop_back();
        fails([&]{validate_plan(incomplete);},"input");
        auto mismatch=stages;
        auto &task=mismatch.stages.back().tasks[0];
        for(auto index:task.input_ports[0].inputs)task.inputs[index].producer->partition=1;
        fails([&]{validate_plan(mismatch);},"bucket ownership mismatch");
    }
    auto eliminated=plan_native_query(connection,parse(connection,
        "SELECT a.k AS ak,b.v AS bv,c.v AS cv FROM "
        "(cspark_fragment_input_1() a LEFT JOIN cspark_fragment_input_2() b ON a.k=b.k AND false) "
        "JOIN cspark_fragment_input_3() c ON a.k=c.k"));
    const auto eliminated_plan=lower_native_query(connection,eliminated,{sources[0],sources[2]},output,5);
    require(eliminated_plan.stages.size()==3,"eliminated nested outer input coverage");
    size_t retained_files=0;
    for(const auto &stage:eliminated_plan.stages)for(const auto &task:stage.tasks)
        for(const auto &input:task.inputs)if(!input.file.empty())++retained_files;
    require(retained_files==4,"eliminated nested outer child did not retain all files");
    auto extension=plan_native_query(connection,parse(connection,
        "SELECT a.k AS ak,b.v AS bv,c.v AS cv FROM "
        "(cspark_fragment_input_1() a FULL JOIN cspark_fragment_input_2() b ON a.k=b.k) "
        "LEFT JOIN cspark_fragment_input_3() c ON b.k=c.k AND false"));
    const auto extension_plan=lower_native_query(connection,extension,{sources[0],sources[1]},output,5);
    require(extension_plan.stages.size()==4 && extension_plan.stages.back().tasks.size()==1,
        "multi-source outer NULL extension needs complete wrapper Gather");
    require(extension_plan.stages[2].native_fragment->partitioning.scope==NativePartitionScope::HashJoin,
        "outer NULL extension gathered original sources before Join");
    auto bushy=plan_native_query(connection,parse(connection,
        "SELECT a.k AS ak,b.v AS bv,c.v AS cv FROM "
        "(cspark_fragment_input_1() a FULL JOIN cspark_fragment_input_2() b ON a.k=b.k) "
        "FULL JOIN (cspark_fragment_input_3() c FULL JOIN cspark_fragment_input_4() e ON c.k=e.k) ON b.v=c.v"));
    require(lower_native_query(connection,bushy,sources,output,5).stages.size()==7,"bushy four-source Stage shape");
}

void join_key_capability_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr),remote(nullptr);d::Connection owner(database),receiver(remote);
    NativeTaskSource left{1,"broad-left",{{1,"k",{TypeKind::Double},true}}},right{2,"broad-right",left.schema};
    register_native_fragment_source(owner,native_source_definition(left));register_native_fragment_source(owner,native_source_definition(right));
    const auto sql="SELECT a.k AS ak,b.k AS bk FROM cspark_fragment_input_1() a JOIN cspark_fragment_input_2() b ON a.k IS NOT DISTINCT FROM b.k";
    auto graph=plan_native_query(owner,parse(owner,sql));const auto fragment=serialize_native_fragment(owner,graph);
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
    auto wrong=broadcast;std::swap(wrong.partitioning->broadcast->probe_port,wrong.partitioning->broadcast->build_port);fails([&]{(void)execute_fragment(wrong);},"build/probe source mismatch");
    auto old_complete=fragment;old_complete.join_keys=false;old_complete.partitioning=NativePartitionContract{};require(execute_fragment(old_complete)==expected,"old complete-domain DOUBLE Join meaning changed");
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
    require(lower_native_query(connection,ordered,{a,b},output,7).stages.back().tasks.size()==1,"unified query order must retain complete domain");
    auto range=plan_native_query(connection,parse(connection,
        "SELECT x.k FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k<y.k"));
    const auto complete_range=lower_native_query(connection,range,{a,b},{{1,"k",{},true}},7);
    require(complete_range.stages.back().tasks.size()==1 &&
        complete_range.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
        "non-equality Join must retain one complete native domain");
    auto nested=plan_native_query(connection,parse(connection,
        "SELECT x.k FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k "
        "JOIN cspark_fragment_input_2() z ON x.k=z.k"));
    const auto repeated_source=lower_native_query(connection,nested,{a,b},{{1,"k",{},true}},7);
    require(repeated_source.stages.size()==5,"recursive self-reference Join Stage shape");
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
        "SELECT x.v AS g,min(y.label) AS label FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k GROUP BY x.v"));
    const auto complete=lower_native_aggregate(connection,variable,{a,b},{{1,"g",{},true},{2,"label",{TypeKind::Varchar},true}},7);
    require(complete.stages[2].native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        complete.stages[2].native_fragment->format_version==2 && complete.stages.back().native_fragment->format_version==2,
        "variable-size MIN did not retain complete-group fallback");
    for(const std::string &key:{"x.k","y.k"}) {
        auto reused=plan_native_query(connection,parse(connection,"SELECT "+key+" AS g,count(*) AS n "
            "FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k GROUP BY "+key));
        require(native_partitioned_group_key(*reused.root,7).has_value(),"Join group key proof missing");
        const auto reused_stages=lower_native_aggregate(connection,reused,{a,b},{{1,"g",{},true},{2,"n",{},true}},7);
        require(reused_stages.stages.size()==3 && reused_stages.stages.back().tasks.size()==7 &&
            reused_stages.stages.back().native_fragment->format_version==4 &&
            reused_stages.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoinAggregate,
            "Join aggregate did not reuse existing buckets");
        require(encode_plan(decode_plan(encode_plan(reused_stages,"reuse"),"reuse"),"reuse")==
            encode_plan(reused_stages,"reuse"),"reused aggregate Stage codec");
    }
    require(!native_partitioned_group_key(*aggregate.root,7),"payload grouping falsely reused Join buckets");
    require(!native_partitioned_group_key(*global.root,7),"global aggregate falsely reused Join buckets");
    // Inspect the proof directly: optimization may rewrite grouping sets to an unsupported CTE.
    execute(connection,"PRAGMA disable_optimizer");
    for(const std::string &key:{"x.v","x.k+1","CAST(x.k AS INTEGER)"}) {
        auto unproved=plan_native_query(connection,parse(connection,"SELECT "+key+" AS g,count(*) AS n "
            "FROM cspark_fragment_input_1() x JOIN cspark_fragment_input_2() y ON x.k=y.k GROUP BY "+key));
        require(!native_partitioned_group_key(*unproved.root,7),"computed or payload group falsely reused buckets");
    }
    auto outer_group=plan_native_query(connection,parse(connection,
        "SELECT x.k AS g,count(*) AS n FROM cspark_fragment_input_1() x LEFT JOIN cspark_fragment_input_2() y "
        "ON x.k=y.k GROUP BY x.k"));
    require(!native_partitioned_group_key(*outer_group.root,7),"outer Join falsely reused buckets");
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

namespace {
void single_source_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());
    NativeSourceFiles source{{1,"orders@snapshot-11",{{1,"k",{},true},{2,"v",{},true},
        {3,"unused",{TypeKind::Varchar},true}}},{"/native/one.parquet","/native/two.parquet"}};
    const Schema output{{1,"k",{},true},{2,"payload",{},true}};
    auto plan=plan_native_query(connection,parse(connection,
        "SELECT k,v+1 AS payload FROM cspark_fragment_input_1() WHERE v>0"));
    const auto before=serialize_native_fragment(connection,plan).payload;
    const auto scan=lower_native_query(connection,plan,{source},output,7);
    require(scan.stages.size()==1 && scan.result_stage==1 && scan.stages[0].tasks.size()==2,
        "single-source pipeline did not preserve fixed file task domains");
    require(scan.stages[0].native_fragment->partitioning.scope==NativePartitionScope::RowLocal &&
        scan.stages[0].exchanges.empty(),"single-source row-local query added an Exchange");
    for(size_t i=0;i<source.files.size();++i) {
        const auto &task=scan.stages[0].tasks[i];
        require(task.inputs.size()==1 && task.inputs[0].file==source.files[i] &&
            task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Source &&
            task.input_ports[0].inputs==std::vector<uint32_t>{0},"single-source task repeated another file domain");
    }
    require(serialize_native_fragment(connection,plan).payload==before,"single-source lowering changed input graph");
    require(encode_plan(decode_plan(encode_plan(scan,"single"),"single"),"single")==encode_plan(scan,"single"),
        "single-source Stage codec");
    auto empty=source;empty.files.clear();
    const auto empty_scan=lower_native_query(connection,plan,{empty},output,7);
    require(empty_scan.stages[0].tasks.size()==1 && empty_scan.stages[0].tasks[0].inputs[0].empty,
        "single-source empty input lost its typed task");
    auto grouped=plan_native_query(connection,parse(connection,
        "SELECT k AS g,count(*) AS n,CAST(sum(v) AS BIGINT) AS total FROM cspark_fragment_input_1() GROUP BY k HAVING count(*)>1"));
    const Schema grouped_output{{1,"g",{},true},{2,"n",{},true},{3,"total",{},true}};
    require(lower_native_query(connection,grouped,{source},grouped_output,7).stages.size()==2,"unified single-source aggregate must retain merge boundary");
    const auto aggregate=lower_native_aggregate(connection,grouped,{source},grouped_output,7);
    require(aggregate.stages.size()==2 && aggregate.stages[0].tasks.size()==2 && aggregate.stages[1].tasks.size()==7,
        "single-source grouped partial aggregation Stage shape");
    require(aggregate.stages[0].native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate &&
        aggregate.stages[0].native_fragment->partitioning.keys.empty() && aggregate.stages[0].native_fragment->format_version==3 &&
        aggregate.stages[1].native_fragment->partitioning.scope==NativePartitionScope::HashAggregate,
        "single-source grouped partial state contracts");
    require(aggregate.stages[1].tasks[0].inputs.size()==2,"single-source final group omitted a source task");
    auto incomplete=aggregate;incomplete.stages[1].tasks[0].inputs.pop_back();
    incomplete.stages[1].tasks[0].input_ports[0].inputs.pop_back();
    fails([&]{validate_plan(incomplete);},"incomplete shuffle coverage");
    auto global=plan_native_query(connection,parse(connection,"SELECT count(*) AS n FROM cspark_fragment_input_1()"));
    const auto complete=lower_native_aggregate(connection,global,{source},{{1,"n",{},true}},7);
    require(complete.stages.size()==2 && complete.stages[0].tasks.size()==2 && complete.stages[1].tasks.size()==1 &&
        complete.stages[1].native_fragment->partitioning.scope==NativePartitionScope::Single &&
        complete.stages[0].exchanges[0].kind==ExchangeKind::Gather,"single-source global partial aggregation lost Gather");
    for(bool grouping:{false,true}) {
        const auto sql=grouping ?
            "SELECT k AS g,min(unused) AS value FROM cspark_fragment_input_1() GROUP BY k" :
            "SELECT min(unused) AS value FROM cspark_fragment_input_1()";
        auto variable=plan_native_query(connection,parse(connection,sql));
        Schema result{{1,"value",{TypeKind::Varchar},true}};
        if(grouping)result={{1,"g",{},true},{2,"value",{TypeKind::Varchar},true}};
        const auto fallback=lower_native_aggregate(connection,variable,{source},result,7);
        require(fallback.stages.size()==2 && fallback.stages[0].tasks.size()==2 &&
            fallback.stages[0].native_fragment->partitioning.scope==NativePartitionScope::RowLocal &&
            fallback.stages.back().tasks.size()==(grouping?7u:1u) &&
            fallback.stages.back().native_fragment->format_version==2,
            "single-source variable MIN did not retain complete aggregate fallback");
    }
}
void global_order_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());
    register_native_fragment_source(connection,source_b());
    NativeSourceFiles a{{1,"orders@snapshot-11",{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar,0,0},true}}},
        {"/order-a.parquet","/order-b.parquet","/order-c.parquet"}};
    NativeSourceFiles b{{2,"dimension@snapshot-7",{{1,"k",{},true},{2,"label",{TypeKind::Varchar,0,0},true}}},{"/dimension.parquet"}};
    const Schema output{{1,"v",{},true}};
    const std::string from=" FROM cspark_fragment_input_1() x";
    const auto restore_on_receiver=[](const NativeTaskFragment &fragment) {
        d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
        const auto restored=restore_native_task_plan(receiver,fragment);
        require(bool(restored.root),"receiver did not reconstruct native Top-N");
    };
    for(const auto &tail:std::vector<std::string>{" ORDER BY x.k DESC NULLS FIRST,x.v ASC LIMIT 3 OFFSET 2",
        " ORDER BY x.k DESC NULLS FIRST", " LIMIT 3 OFFSET 2", " OFFSET 3"}) {
        auto plan=plan_native_query(connection,parse(connection,"SELECT x.v"+from+tail));
        const auto before=serialize_native_fragment(connection,plan).payload;
        auto lowered=lower_native_order(connection,plan,{a},output,5);
        require(lowered.stages.size()==2 && lowered.stages.front().tasks.size()==3 &&
            lowered.stages.back().tasks.size()==1,"global order source and complete task layout");
        require(lowered.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
            "global order lost complete-domain contract");
        const auto &task=lowered.stages.back().tasks.front();
        require(task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Gather && task.inputs.size()==3,
            "global order must gather every source partition");
        if(tail.find("ORDER BY")!=std::string::npos && tail.find("LIMIT 3")!=std::string::npos) {
            const auto &local=*lowered.stages.front().native_fragment;
            const auto &global=*lowered.stages.back().native_fragment;
            require(local.format_version==5 && global.format_version==5 && local.topn && global.topn &&
                local.topn->role==NativeTopNRole::Local && global.topn->role==NativeTopNRole::Global &&
                local.topn->limit==5 && local.topn->offset==0 && global.topn->limit==3 && global.topn->offset==2 &&
                local.topn->keys==global.topn->keys && local.partitioning.scope==NativePartitionScope::RowLocal,
                "local Top-N must keep limit plus offset and pair the same global order");
            require(lowered.strategy_reason.find("partition-local Top-N candidates 5")!=std::string::npos,
                "local candidate pruning missing from strategy");
            auto terminal=lowered;terminal.result_stage=terminal.stages.front().id;
            fails([&]{validate_plan(terminal);},"");
            auto unmatched=lowered;unmatched.stages.back().native_fragment->topn->keys[0].descending=
                !unmatched.stages.back().native_fragment->topn->keys[0].descending;
            fails([&]{validate_plan(unmatched);},"");
            auto wrong_offset=lowered;wrong_offset.stages.front().native_fragment->topn->offset=1;
            fails([&]{validate_plan(wrong_offset);},"");
            // These remain valid wire values. The receiver must compare each
            // declaration to the actual serialized graph, not trust metadata.
            restore_on_receiver(local);restore_on_receiver(global);
            auto false_limit=local;++false_limit.topn->limit;
            validate_native_task_fragment(false_limit);
            fails([&]{restore_on_receiver(false_limit);},"");
            auto false_global_offset=global;++false_global_offset.topn->offset;
            validate_native_task_fragment(false_global_offset);
            fails([&]{restore_on_receiver(false_global_offset);},"");
            auto false_direction=local;
            false_direction.topn->keys[0].descending=!false_direction.topn->keys[0].descending;
            validate_native_task_fragment(false_direction);
            fails([&]{restore_on_receiver(false_direction);},"");
        } else require(lowered.strategy_reason.find("no partition-local pruning")!=std::string::npos,
            "fallback strategy must describe pruning boundary");
        require(serialize_native_fragment(connection,plan).payload==before,"global split mutated original graph");
        auto missing=lowered;missing.stages.back().tasks[0].inputs.pop_back();
        missing.stages.back().tasks[0].input_ports[0].inputs.pop_back();
        fails([&]{validate_plan(missing);},"incomplete broadcast/gather read");
    }
    auto zero=plan_native_query(connection,parse(connection,"SELECT x.v"+from+" ORDER BY x.k LIMIT 0"));
    require(lower_native_order(connection,zero,{a},output,5).stages.size()==1,"LIMIT 0 should retain source-free result");
    auto unlimited=plan_native_query(connection,parse(connection,"SELECT x.v"+from+" LIMIT NULL OFFSET 0"));
    const auto unlimited_stages=lower_native_order(connection,unlimited,{a},output,5);
    // DuckDB can retain LIMIT NULL as an INT64_MAX limit. Either eliminate the
    // no-op or honor its complete-input contract; optimization is not required.
    require(unlimited_stages.stages.size()==1 || unlimited_stages.stages.size()==2,
        "unexpected unbounded slice stage layout");
    require(unlimited_stages.stages.front().tasks.size()==3,"unbounded slice lost source file coverage");
    if(unlimited_stages.stages.size()==2) {
        const auto &final=unlimited_stages.stages.back();
        require(final.tasks.size()==1 && final.tasks[0].input_ports[0].kind==PartitionReadKind::Gather &&
            final.tasks[0].inputs.size()==3 && final.native_fragment->partitioning.scope==NativePartitionScope::Single,
            "retained unbounded slice must gather the complete source domain");
    }
    auto joined=plan_native_query(connection,parse(connection,"SELECT x.v"+from+
        " JOIN cspark_fragment_input_2() y ON x.k=y.k ORDER BY x.k,y.label LIMIT 4"));
    const auto join_topn=lower_native_order(connection,joined,{a,b},output,5);
    require(join_topn.stages.size()==4 && join_topn.stages[2].native_fragment->topn &&
        join_topn.stages[2].native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        join_topn.stages[2].native_fragment->partitioning.keys.size()==2,
        "local Top-N must preserve the Join input-domain proof");
    auto grouped=plan_native_query(connection,parse(connection,"SELECT x.k,count(*) AS n"+from+
        " GROUP BY x.k HAVING count(*)>0 ORDER BY n DESC,x.k LIMIT 4"));
    const Schema groups{{1,"k",{},true},{2,"n",{},true}};
    const auto group_topn=lower_native_order(connection,grouped,{a},groups,5,true);
    require(group_topn.stages.size()==3 && group_topn.stages[1].native_fragment->topn &&
        group_topn.stages[1].native_fragment->partitioning.scope==NativePartitionScope::HashAggregate &&
        group_topn.stages[1].native_fragment->state_codec,
        "local Top-N must retain complete grouped state finalization");
    restore_on_receiver(*group_topn.stages[1].native_fragment);
    auto missing_state_codec=*group_topn.stages[1].native_fragment;missing_state_codec.state_codec=false;
    validate_native_task_fragment(missing_state_codec);
    fails([&]{restore_on_receiver(missing_state_codec);},"");
    auto one_source=a;one_source.files.resize(1);
    auto ordered=plan_native_query(connection,parse(connection,"SELECT x.v"+from+" ORDER BY x.k LIMIT 3 OFFSET 2"));
    const auto single_task=lower_native_order(connection,ordered,{one_source},output,5);
    require(!single_task.stages.front().native_fragment->topn && !single_task.stages.back().native_fragment->topn &&
        single_task.strategy_reason.find("one upstream Task")!=std::string::npos,"single Task should not use local Top-N pairing");
    auto huge=plan_native_query(connection,parse(connection,"SELECT x.v"+from+
        " ORDER BY x.k LIMIT 9223372036854775807 OFFSET 1"));
    const auto overflow=lower_native_order(connection,huge,{a},output,5);
    require(!overflow.stages.front().native_fragment->topn && !overflow.stages.back().native_fragment->topn,
        "unrepresentable candidate bound must retain global-only slicing");
}

void distributed_composition_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    const NativeTaskSource a{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> sources{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    const Schema output{{1,"k",{},true}};
    auto compile=[&](const std::string &sql) {
        auto graph=plan_native_query(connection,parse(connection,sql));std::vector<NativeSourceFiles> active;
        for(const auto &definition:native_fragment_sources(*graph.root))active.push_back(sources.at(definition.port-1));
        return lower_native_query(connection,graph,active,output,5);
    };
    for(const auto &sql:std::vector<std::string>{"SELECT DISTINCT k FROM cspark_fragment_input_1()",
        "SELECT k FROM cspark_fragment_input_1() UNION SELECT k FROM cspark_fragment_input_2()"}) {
        const auto plan=compile(sql);const auto &final=plan.stages.back();
        require(final.native_fragment->partitioning.scope==NativePartitionScope::HashDistinct &&
            final.native_fragment->format_version==7 && final.tasks.size()==5,"DISTINCT must own complete duplicate-key buckets");
        require(std::all_of(final.tasks.begin(),final.tasks.end(),[](const auto &task){return task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Shuffle;}),
            "DISTINCT must consume keyed Shuffle input");
        require(std::none_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return std::any_of(stage.exchanges.begin(),stage.exchanges.end(),[](const auto &edge){return edge.kind==ExchangeKind::Gather;});}),
            "eligible DISTINCT must not Gather");
        auto missing=plan;missing.stages.back().tasks[0].inputs.pop_back();missing.stages.back().tasks[0].input_ports[0].inputs.pop_back();
        fails([&]{validate_plan(missing);},"coverage");
    }
    const auto all=compile("SELECT k FROM cspark_fragment_input_1() UNION ALL SELECT k FROM cspark_fragment_input_2()");
    require(all.stages.back().tasks.size()==4 && all.stages.back().native_fragment->partitioning.scope==NativePartitionScope::RowLocal,
        "UNION ALL must concatenate parent partitions");
    require(std::all_of(all.stages.back().tasks.begin(),all.stages.back().tasks.end(),[](const auto &task){return task.input_ports[0].kind==PartitionReadKind::Narrow && task.input_ports[0].read_group.has_value();}),
        "UNION ALL branch identity/partition mapping missing");
    const auto shared=compile("WITH q AS MATERIALIZED (SELECT k FROM cspark_fragment_input_1()) SELECT k FROM q UNION ALL SELECT k FROM q");
    size_t source_files=0;std::map<uint32_t,std::set<uint32_t>> consumers;
    for(const auto &stage:shared.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs) {
        source_files+=!input.file.empty();if(input.producer)consumers[input.producer->stage_id].insert(stage.id);
    }
    require(source_files==2 && std::any_of(consumers.begin(),consumers.end(),[](const auto &entry){return entry.second.size()>=2;}),
        "shared CTE producer must execute once and fan out selected partitions");
    const auto fallible=compile("WITH q AS MATERIALIZED (SELECT k,abs(v) AS x FROM cspark_fragment_input_1()) SELECT x AS k FROM q LIMIT 1");
    require(fallible.strategy_reason.find("demand-sensitive")!=std::string::npos,"fallible single-reference CTE lost native demand boundary");
}
void composition_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    const NativeTaskSource a{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> inputs{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    const Schema output{{1,"k",{},true}};
    for(const auto &sql:std::vector<std::string>{
        "SELECT DISTINCT k FROM cspark_fragment_input_1()",
        "SELECT k FROM cspark_fragment_input_1() UNION ALL SELECT k FROM cspark_fragment_input_2()",
        "SELECT k FROM cspark_fragment_input_1() UNION SELECT k FROM cspark_fragment_input_2()",
        "SELECT q.k FROM (SELECT k,CAST(sum(v) AS BIGINT) AS total FROM cspark_fragment_input_1() GROUP BY k ORDER BY k LIMIT 2) q JOIN cspark_fragment_input_2() b ON q.k=b.k",
        "WITH q AS MATERIALIZED (SELECT DISTINCT k FROM cspark_fragment_input_1()) SELECT a.k FROM q a JOIN q b ON a.k=b.k"}) {
        auto graph=plan_native_query(connection,parse(connection,sql));std::vector<NativeSourceFiles> active;
        for(const auto &definition:native_fragment_sources(*graph.root))active.push_back(inputs.at(definition.port-1));
        auto lowered=lower_native_query(connection,graph,active,output,5);validate_plan(lowered);
        require(!lowered.stages.empty(),"composition produced no stages");
        if(sql.find("UNION")!=std::string::npos || sql.find("DISTINCT")!=std::string::npos) {
            if(sql.find("UNION ALL")==std::string::npos || sql.find("DISTINCT")!=std::string::npos)
                require(std::any_of(lowered.stages.begin(),lowered.stages.end(),[](const auto &stage){return stage.native_fragment->composition;}),
                    "composition graph missing new Worker capability");
            auto wire=serialize_native_fragment(connection,graph);require(wire.composition,"composition capability not inferred");
            auto downgraded=wire;downgraded.composition=false;
            auto bindings=[&](){std::vector<NativeFragmentInput> result;
                for(const auto &definition:native_fragment_sources(*graph.root))result.push_back({definition,connection.TableFunction(native_source_function(definition.port))->GetQueryNode()});
                return result;};
            fails([&]{(void)restore_native_fragment(connection,downgraded,bindings());},"composition graph capability mismatch");
            auto partitioned=wire;partitioned.partitioning=NativePartitionContract{NativePartitionScope::RowLocal,{}};
            fails([&]{(void)restore_native_fragment(connection,partitioned,bindings());},"composition requires complete Single domain");
        }
    }
    auto plain=plan_native_query(connection,parse(connection,"SELECT k FROM cspark_fragment_input_1()"));
    auto forged=serialize_native_fragment(connection,plain);forged.composition=true;forged.partitioning=NativePartitionContract{};
    fails([&]{std::vector<NativeFragmentInput> bindings;bindings.push_back({source_a(),connection.TableFunction(native_source_function(1))->GetQueryNode()});
        (void)restore_native_fragment(connection,forged,bindings);},"composition graph capability mismatch");
}
void window_stage_contracts() {
    using namespace cspark;
    d::DBConfig config;
    config.SetDisabledOptimizers({d::OptimizerType::TOP_N_WINDOW_ELIMINATION, d::OptimizerType::WINDOW_SELF_JOIN});
    d::DuckDB database(nullptr, &config);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    const NativeTaskSource a{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> sources{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    const Schema ranked{{1,"k",{},true},{2,"r",{},false}};
    const auto compile=[&](const std::string &sql,const Schema &output) {
        auto graph=plan_native_query(connection,parse(connection,sql));std::vector<NativeSourceFiles> active;
        for(const auto &definition:native_fragment_sources(*graph.root))active.push_back(sources.at(definition.port-1));
        return lower_native_query(connection,graph,active,output,5);
    };
    const auto partitioned=compile("SELECT k,row_number() OVER (PARTITION BY k ORDER BY v NULLS LAST) AS r FROM cspark_fragment_input_1()",ranked);
    require(partitioned.stages.size()==2 && partitioned.stages.back().tasks.size()==5 &&
        partitioned.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow &&
        partitioned.stages.back().native_fragment->window && partitioned.stages.back().native_fragment->format_version==8,
        "partitioned window must preserve a complete key domain in each bucket");
    auto incomplete=partitioned;incomplete.stages.back().tasks[0].inputs.pop_back();incomplete.stages.back().tasks[0].input_ports[0].inputs.pop_back();
    fails([&]{validate_plan(incomplete);},"coverage");
    const auto global=compile("SELECT k,rank() OVER (ORDER BY v NULLS LAST) AS r FROM cspark_fragment_input_1()",ranked);
    require(global.stages.back().tasks.size()==1 && global.stages.back().native_fragment->window &&
        global.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single &&
        global.stages.back().tasks[0].input_ports[0].kind==PartitionReadKind::Gather,"global window requires complete Gather");
    const Schema pair{{1,"k",{},true},{2,"r",{},false},{3,"s",{},false}};
    const auto multiple=compile("SELECT k,row_number() OVER (PARTITION BY k ORDER BY v) AS r,rank() OVER (PARTITION BY v ORDER BY k) AS s FROM cspark_fragment_input_1()",pair);
    require(std::count_if(multiple.stages.begin(),multiple.stages.end(),[](const auto &stage){return stage.native_fragment->window;})==2,
        "incompatible window partitions require separate native boundaries");
    const auto aggregates=compile("SELECT k,CAST(sum(v) OVER (PARTITION BY k ORDER BY v ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS BIGINT) AS r FROM cspark_fragment_input_1()",ranked);
    require(aggregates.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,
        "ROWS aggregate window must retain complete partitions");
    const auto filtered=compile("SELECT k,r FROM (SELECT k,row_number() OVER (PARTITION BY k ORDER BY v) AS r FROM cspark_fragment_input_1()) q WHERE r<=2",ranked);
    require(filtered.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,"window result filter lost original partition domain");
    const auto joined=compile("SELECT a.k,dense_rank() OVER (PARTITION BY a.k ORDER BY b.label) AS r FROM cspark_fragment_input_1() a LEFT JOIN cspark_fragment_input_2() b ON a.k=b.k",ranked);
    require(joined.stages.size()>=4 && joined.stages.back().native_fragment->window,"window after Join lost distributed child");
    const auto cte=compile("WITH q AS MATERIALIZED (SELECT k,row_number() OVER (PARTITION BY k ORDER BY v) AS r FROM cspark_fragment_input_1()) SELECT k,r FROM q UNION ALL SELECT k,r FROM q",ranked);
    require(cte.stages.back().native_fragment->window && cte.stages.back().native_fragment->composition &&
        cte.stages.back().tasks.size()==1,"window CTE must retain unproved transition/demand boundary");
    auto graph=plan_native_query(connection,parse(connection,"SELECT k,row_number() OVER (PARTITION BY k ORDER BY v) AS r FROM cspark_fragment_input_1()"));
    auto wire=serialize_native_fragment(connection,graph);
    const auto bindings=[&](){std::vector<NativeFragmentInput> result;result.push_back({source_a(),connection.TableFunction(native_source_function(1))->GetQueryNode()});return result;};
    auto downgrade=wire;downgrade.window=false;
    fails([&]{(void)restore_native_fragment(connection,downgrade,bindings());},"window graph capability mismatch");
    auto wrong=wire;wrong.partitioning=NativePartitionContract{NativePartitionScope::RowLocal,{}};
    fails([&]{(void)restore_native_fragment(connection,wrong,bindings());},"window domain contract");
    wrong=wire;wrong.partitioning->keys[0].field=1;
    fails([&]{(void)restore_native_fragment(connection,wrong,bindings());},"partition contract mismatch");
    for(const auto &frame:std::vector<std::string>{
        "ORDER BY v", "ORDER BY v RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING EXCLUDE GROUP",
        "ORDER BY v GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES",
        "ORDER BY v ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING EXCLUDE CURRENT ROW"}) {
        const auto extended=compile("SELECT k,count(*) OVER (PARTITION BY k "+frame+") AS r FROM cspark_fragment_input_1()",ranked);
        require(extended.stages.back().native_fragment->format_version==9 && extended.stages.back().native_fragment->window_frames &&
            native_task_protocol(*extended.stages.back().native_fragment)==15 &&
            extended.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,
            "extended frame must retain complete HashWindow domain and Task v15 capability");
    }
    const Schema ratio{{1,"k",{},true},{2,"r",{TypeKind::Double},false}};
    for(const auto &function:std::vector<std::string>{"percent_rank", "cume_dist"}) {
        const auto extended=compile("SELECT k,"+function+"() OVER (ORDER BY v NULLS FIRST) AS r FROM cspark_fragment_input_1()",ratio);
        require(extended.stages.back().native_fragment->format_version==9 && extended.stages.back().native_fragment->window_frames &&
            extended.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
            "relative ranking must require Task v15 and complete global domain");
    }
    auto frames_graph=plan_native_query(connection,parse(connection,"SELECT k,count(*) OVER (PARTITION BY k ORDER BY v GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) AS r FROM cspark_fragment_input_1()"));
    auto frames_wire=serialize_native_fragment(connection,frames_graph);
    require(frames_wire.window_frames,"extended window graph capability not inferred");
    frames_wire.window_frames=false;
    fails([&]{(void)restore_native_fragment(connection,frames_wire,bindings());},"window frames graph capability mismatch");
    auto forged_frames=wire;forged_frames.window_frames=true;
    fails([&]{(void)restore_native_fragment(connection,forged_frames,bindings());},"window frames graph capability mismatch");
    const auto bounded_range=compile("SELECT k,count(*) OVER (PARTITION BY k ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS r FROM cspark_fragment_input_1()",ranked);
    require(bounded_range.stages.back().native_fragment->window_ranges,"bounded RANGE did not advertise its actual graph capability");
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=10;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"a","s1",TableDefinition({},a.schema)}};
    owned.relational->output_schema=ranked;owned.native_root=1;
    NativeQueryBlock block;block.inputs={{1,0,"s1",a.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    const auto k=bind_column(1,"s1",a.schema,"k"),v=bind_column(1,"s1",a.schema,"v");
    NativeQueryWindow call;call.function="row_number";call.partitions={k};call.order={{v,false,false}};block.windows={call};
    const auto reference=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,{},false,0,0,"","__cspark_native_window",1,{}});
    block.projections={{"k",k},{"r",reference}};block.output_schema=ranked;owned.native_blocks={block};
    const TableCatalog fixed{{"a",TableDefinition({"/a1.parquet","/a2.parquet"},a.schema)}};
    const auto built=compile_native_query(decode_native_query(encode_native_query(owned)),fixed,5);
    require(built.stages.back().native_fragment->window && built.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,
        "v10 owned window must bind through native WindowExpression");
    owned.native_query_version=11;
    auto &extended_call=owned.native_blocks[0].windows[0];
    extended_call.function="count_star";extended_call.frame_unit=NativeWindowFrameUnit::Groups;
    extended_call.exclusion=NativeWindowExclusion::Ties;extended_call.start=NativeWindowBoundary::Preceding;extended_call.start_offset=1;
    const auto owned_groups=compile_native_query(decode_native_query(encode_native_query(owned)),fixed,5);
    require(owned_groups.stages.back().native_fragment->format_version==9 && owned_groups.stages.back().native_fragment->window_frames,
        "v11 GROUPS/EXCLUDE must bind through native WindowExpression and advertise capability");
    extended_call.frame_unit=NativeWindowFrameUnit::Range;extended_call.start=NativeWindowBoundary::CurrentRow;extended_call.start_offset=0;
    const auto owned_range=compile_native_query(decode_native_query(encode_native_query(owned)),fixed,5);
    require(owned_range.stages.back().native_fragment->format_version==9,"v11 peer RANGE frame lost capability");
}
void window_value_contracts() {
    using namespace cspark;
    d::DBConfig config;config.SetDisabledOptimizers({d::OptimizerType::TOP_N_WINDOW_ELIMINATION,d::OptimizerType::WINDOW_SELF_JOIN});
    d::DuckDB database(nullptr,&config);d::Connection connection(database);setup(connection);
    register_native_fragment_source(connection,source_a());
    const NativeTaskSource source{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> files{{source,{"/window-a.parquet","/window-b.parquet"}}};
    const std::string frame=" OVER (PARTITION BY k ORDER BY v NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)";
    struct Case {std::string expression;DataType type;};
    std::vector<Case> cases;
    for(const auto &call:std::vector<std::string>{"lag(v)","lag(v,2)","lag(v,1,-9)","lead(v)","lead(v,2)","lead(v,1,-9)",
        "first_value(v)","last_value(v)","nth_value(v,2)","nth_value(v,NULL)","count(*) FILTER (WHERE v>10)"})cases.push_back({call+frame,{}});
    cases.push_back({"CAST(ntile(3)"+frame+" AS INTEGER)",{TypeKind::Integer}});
    cases.push_back({"CAST(ntile(NULL)"+frame+" AS INTEGER)",{TypeKind::Integer}});
    cases.push_back({"CAST(sum(v) FILTER (WHERE v>10)"+frame+" AS BIGINT)",{}});
    cases.push_back({"bool_and(v>10) FILTER (WHERE k IS NOT NULL)"+frame,{TypeKind::Boolean}});
    for(const auto &call:std::vector<std::string>{"stddev_samp(v::DOUBLE)","stddev_pop(v::DOUBLE)","var_samp(v::DOUBLE)",
        "var_pop(v::DOUBLE)","covar_samp(v::DOUBLE,k::DOUBLE)","covar_pop(v::DOUBLE,k::DOUBLE)","corr(v::DOUBLE,k::DOUBLE)",
        "regr_avgx(v::DOUBLE,k::DOUBLE)","regr_avgy(v::DOUBLE,k::DOUBLE)"})
        cases.push_back({"round("+call+" FILTER (WHERE v>0) OVER (),10)",{TypeKind::Double}});
    for(const auto &item:cases) {
        auto graph=plan_native_query(connection,parse(connection,"SELECT k,"+item.expression+" AS r FROM cspark_fragment_input_1()"));
        auto wire=serialize_native_fragment(connection,graph);
        require(wire.window && wire.window_values,"new window graph failed to advertise values capability");
        auto actual=run(connection,wire,bind_inputs(connection));
        auto expected=connection.Query("SELECT k,"+item.expression+" AS r FROM a");
        require(!expected->HasError(),expected->GetError().c_str());auto reference=collect(*expected);
        std::sort(actual.begin(),actual.end());std::sort(reference.begin(),reference.end());
        require(actual==reference,"native value/FILTER/statistical window changed after codec: "+item.expression);
        require(run(connection,wire,bind_inputs(connection,false,"SELECT k,v,unused FROM a WHERE false")).empty(),
            "empty window input unexpectedly produced rows: "+item.expression);
        const Schema output{{1,"k",{},true},{2,"r",item.type,true}};
        const auto compiled=lower_native_query(connection,graph,files,output,5);validate_plan(compiled);
        const auto &final=*compiled.stages.back().native_fragment;
        require(final.format_version==12 && final.window_values && native_task_protocol(final)==19,
            "new window lost Task19 capability");
        if(item.expression.find("PARTITION BY")!=std::string::npos)
            require(final.partitioning.scope==NativePartitionScope::HashWindow,"value/FILTER window lost complete partition domain");
        else require(final.partitioning.scope==NativePartitionScope::Single,"global statistics window lost complete domain");
        auto downgrade=wire;downgrade.window_values=false;
        fails([&]{(void)restore_native_fragment(connection,downgrade,bind_inputs(connection));},"window values graph capability mismatch");
        const auto detached=decode_native_task_fragment(encode_native_task_fragment(final));
        d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
        auto restored=restore_native_task_plan(receiver,detached);
        require(serialize_native_fragment(receiver,restored).window_values,"independent receiver lost window values graph");
    }
    auto old_graph=plan_native_query(connection,parse(connection,"SELECT row_number() OVER (PARTITION BY k ORDER BY v) AS r FROM cspark_fragment_input_1()"));
    auto old_wire=serialize_native_fragment(connection,old_graph);require(!old_wire.window_values,"legacy window unnecessarily upgraded");
    old_wire.window_values=true;
    fails([&]{(void)restore_native_fragment(connection,old_wire,bind_inputs(connection));},"window values graph capability mismatch");
    auto invalid_filter=plan_native_query(connection,parse(connection,"SELECT count(*) FILTER (WHERE v>0) OVER (PARTITION BY k) FROM cspark_fragment_input_1()"));
    bool changed_filter=false;
    std::function<void(d::LogicalOperator &)> forge_filter=[&](auto &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(auto &item:op.expressions) {
            item->template Cast<d::BoundWindowExpression>().FilterMutable()=d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1));
            changed_filter=true;
        }
        for(auto &child:op.children)forge_filter(*child);
    };forge_filter(*invalid_filter.root);
    require(changed_filter,"FILTER rejection fixture lost its window");
    fails([&]{(void)serialize_native_fragment(connection,invalid_filter);},"native window FILTER type");
    for(const auto &call:std::vector<std::string>{"count(DISTINCT v)","first_value(v IGNORE NULLS)"})
        fails([&]{(void)plan_native_query(connection,parse(connection,"SELECT "+call+frame+" FROM cspark_fragment_input_1()"));},"unsupported native window modifiers");

    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=15;owned.native_root=1;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"window-source","s1",TableDefinition({},source.schema)}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    const auto k=bind_column(1,"s1",source.schema,"k"),v=bind_column(1,"s1",source.schema,"v");
    NativeQueryWindow call;call.function="ntile";call.type={TypeKind::Integer};call.arguments={integer_expression(3)};call.partitions={k};call.order={{v,false,false}};
    block.windows={call};block.output_schema={{1,"k",{},true},{2,"r",{TypeKind::Integer},true}};
    BoundExpression value{ExpressionKind::Scalar,{TypeKind::Integer},true};value.name="__cspark_native_window";value.integer=1;
    block.projections={{"k",k},{"r",std::make_shared<const BoundExpression>(value)}};
    owned.native_blocks={block};owned.relational->output_schema=block.output_schema;
    for(bool filter:{false,true}) {
        if(filter) {
            auto &window=owned.native_blocks[0].windows[0];window.function="count_star";window.type={};window.arguments.clear();window.filter=comparison_expression(">",v,integer_expression(10));
            auto reference=value;reference.type={};owned.native_blocks[0].projections[1].expression=std::make_shared<const BoundExpression>(reference);
            owned.native_blocks[0].output_schema[1].type={};owned.relational->output_schema=owned.native_blocks[0].output_schema;
        }
        const auto encoded=encode_native_query(owned);const auto decoded=decode_native_query(encoded);
        require(encode_native_query(decoded)==encoded,"v15 window FILTER codec changed owned values");
        const auto compiled=compile_native_query(decoded,{{"window-source",TableDefinition({"/w1.parquet","/w2.parquet"},source.schema)}},5);
        require(compiled.stages.back().native_fragment->window_values && compiled.stages.back().native_fragment->format_version==12,
            "owned value/FILTER window did not bind native nodes");
    }
}

void window_range_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);setup(connection);
    register_native_fragment_source(connection,source_a());
    const NativeTaskSource source{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> files{{source,{"/range-a.parquet","/range-b.parquet"}}};
    struct Case {std::string order,offset;bool descending=false,exclude_ties=false;};
    const std::vector<Case> cases{
        {"v","1"},{"v","0"},{"v","CAST(NULL AS BIGINT)"},{"v","1",true},
        {"v::DECIMAL(18,3)","0.125"},{"v::DOUBLE","0.5"},
        {"v::DECIMAL(12,3)","CAST(0.125 AS DECIMAL(3,3))",false,true},
        {"DATE '2024-01-01'+CAST(k AS INTEGER)","INTERVAL '1 day'"},
        {"TIMESTAMP '2024-01-01'+k*INTERVAL '1 hour'","INTERVAL '30 minutes'"},
        {"TIME '00:30:00'+k*INTERVAL '1 hour'","INTERVAL '2 hours'"},
        {"CAST(TIMESTAMP '2024-01-01'+k*INTERVAL '1 hour' AS TIMESTAMPTZ)","INTERVAL '30 minutes'"}};
    for(const auto &item:cases) {
        const auto call="count(*) OVER (PARTITION BY k ORDER BY "+item.order+(item.descending?" DESC":" ASC")+
            " NULLS FIRST RANGE BETWEEN "+item.offset+" PRECEDING AND "+item.offset+" FOLLOWING"+(item.exclude_ties?" EXCLUDE TIES":"")+")";
        auto graph=plan_native_query(connection,parse(connection,"SELECT k,"+call+" AS n FROM cspark_fragment_input_1()"));
        auto wire=serialize_native_fragment(connection,graph);
        require(wire.window_ranges && wire.window_frames,"typed RANGE capability not derived from bound graph");
        auto actual=run(connection,wire,bind_inputs(connection));
        auto expected=connection.Query("SELECT k,"+call+" AS n FROM a");require(!expected->HasError(),expected->GetError().c_str());
        auto reference=collect(*expected);std::sort(actual.begin(),actual.end());std::sort(reference.begin(),reference.end());
        require(actual==reference,"native RANGE values changed after restore: "+item.order+" / "+item.offset);
        require(run(connection,wire,bind_inputs(connection,false,"SELECT k,v,unused FROM a WHERE false")).empty(),"empty RANGE input produced rows");
        const auto compiled=lower_native_query(connection,graph,files,{{1,"k",{},true},{2,"n",{},false}},5);
        require(compiled.stages.back().native_fragment->format_version==13 &&
            native_task_protocol(*compiled.stages.back().native_fragment)==20 &&
            compiled.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,
            "typed RANGE lost Task20 or complete HashWindow domain");
        for(const auto &stage:compiled.stages) {
            auto fragment=decode_native_task_fragment(encode_native_task_fragment(*stage.native_fragment));
            d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
            auto restored=restore_native_task_plan(receiver,fragment);
            require(serialize_native_fragment(receiver,restored).window_ranges==fragment.window_ranges,"RANGE metadata changed on independent receiver");
        }
        auto downgrade=wire;downgrade.window_ranges=false;
        fails([&]{(void)restore_native_fragment(connection,downgrade,bind_inputs(connection));},"window ranges graph capability mismatch");
    }
    auto wrong_origin=plan_native_query(connection,parse(connection,"SELECT count(*) OVER (ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM cspark_fragment_input_1()"));
    bool changed=false;std::function<void(d::LogicalOperator &)> forge_origin=[&](auto &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(auto &expression:op.expressions) {
            auto &window=expression->template Cast<d::BoundWindowExpression>();
            if(window.SQLRangeStartBoundaryMutable()) {window.SQLRangeStartBoundaryMutable()->direction=d::OrderType::DESCENDING;changed=true;}
        }
        for(auto &child:op.children)forge_origin(*child);
    };forge_origin(*wrong_origin.root);require(changed,"RANGE origin fixture was optimized away");
    fails([&]{(void)serialize_native_fragment(connection,wrong_origin);},"native RANGE boundary direction");
    auto wrong_order=plan_native_query(connection,parse(connection,"SELECT count(*) OVER (ORDER BY v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM cspark_fragment_input_1()"));
    bool changed_order=false;std::function<void(d::LogicalOperator &)> forge_order=[&](auto &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_WINDOW)for(auto &expression:op.expressions) {
            auto &window=expression->template Cast<d::BoundWindowExpression>();window.SQLRangeStartBoundaryMutable().reset();
            auto *endpoint=window.StartExprMutable().get();
            while(d::BoundCastExpression::IsCast(*endpoint))endpoint=d::BoundCastExpression::ChildMutable(endpoint->template Cast<d::BoundFunctionExpression>()).get();
            auto &call=endpoint->template Cast<d::BoundFunctionExpression>();
            call.GetChildrenMutable()[0]=d::make_uniq<d::BoundColumnRefExpression>(call.GetChildren()[0]->GetReturnType(),
                d::ColumnBinding(d::TableIndex(99999),d::ProjectionIndex(0)));changed_order=true;
        }
        for(auto &child:op.children)forge_order(*child);
    };forge_order(*wrong_order.root);require(changed_order,"RANGE identity fixture was optimized away");
    fails([&]{(void)serialize_native_fragment(connection,wrong_order);},"native RANGE endpoint order identity mismatch");
    auto negative=plan_native_query(connection,parse(connection,"SELECT count(*) OVER (ORDER BY v RANGE BETWEEN -1 PRECEDING AND CURRENT ROW) FROM cspark_fragment_input_1()"));
    auto negative_wire=serialize_native_fragment(connection,negative);
    fails([&]{(void)run(connection,negative_wire,bind_inputs(connection));},"Invalid RANGE PRECEDING value");
    require(run(connection,negative_wire,bind_inputs(connection,false,"SELECT k,v,unused FROM a WHERE false")).empty(),
        "negative RANGE offset was evaluated over an empty native input");
    auto plain=plan_native_query(connection,parse(connection,"SELECT count(*) OVER (ORDER BY v) FROM cspark_fragment_input_1()"));
    auto forged=serialize_native_fragment(connection,plain);forged.window_ranges=true;
    fails([&]{(void)restore_native_fragment(connection,forged,bind_inputs(connection));},"window ranges graph capability mismatch");

    const auto numeric=[](const std::string &text) {
        BoundExpression lexeme{ExpressionKind::TextLiteral,{TypeKind::Varchar},false};lexeme.name=text;
        BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},text.empty()};
        value.name="__cspark_native_range_numeric";value.children={std::make_shared<const BoundExpression>(lexeme)};
        return std::make_shared<const BoundExpression>(value);
    };
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=17;owned.native_root=1;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"range-source","s1",TableDefinition({},source.schema)}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    const auto k=bind_column(1,"s1",source.schema,"k"),v=bind_column(1,"s1",source.schema,"v");
    NativeQueryWindow call;call.function="count_star";call.partitions={k};call.order={{cast_expression(v,{TypeKind::Decimal,18,3}),false,true}};
    call.frame_unit=NativeWindowFrameUnit::Range;call.start=NativeWindowBoundary::Preceding;call.end=NativeWindowBoundary::Following;
    call.start_expression=numeric("0.125");call.end_expression=numeric("0");block.windows={call};
    BoundExpression value{ExpressionKind::Scalar,{},false};value.name="__cspark_native_window";value.integer=1;
    block.projections={{"k",k},{"n",std::make_shared<const BoundExpression>(value)}};block.output_schema={{1,"k",{},true},{2,"n",{},false}};
    owned.native_blocks={block};owned.relational->output_schema=block.output_schema;
    const TableCatalog fixed{{"range-source",TableDefinition({"/r1.parquet","/r2.parquet"},source.schema)}};
    for(const auto &offset:std::vector<std::string>{"0.125","0.00000000000000000000000000000000000001",""}) {
        auto input=owned;input.native_blocks[0].windows[0].start_expression=numeric(offset);
        const auto encoded=encode_native_query(input);const auto decoded=decode_native_query(encoded);
        require(encode_native_query(decoded)==encoded,"typed RANGE numeric metadata codec changed lexeme");
        const auto compiled=compile_native_query(decoded,fixed,5);
        require(compiled.stages.back().native_fragment->window_ranges && compiled.stages.back().native_fragment->format_version==13,
            "owned exact NUMERIC/NULL RANGE did not bind native endpoint");
    }
    auto temporal=owned;auto temporal_source=source.schema;temporal_source[0].type={TypeKind::Date};
    temporal.relational->relations[0].definition=TableDefinition({},temporal_source);
    auto &temporal_block=temporal.native_blocks[0];temporal_block.inputs[0].schema=temporal_source;
    const auto day=bind_column(1,"s1",temporal_source,"k");temporal_block.projections[0].expression=day;
    temporal_block.output_schema[0].type={TypeKind::Date};temporal.relational->output_schema=temporal_block.output_schema;
    auto &temporal_call=temporal_block.windows[0];temporal_call.partitions={day};temporal_call.order={{day,false,true}};
    temporal_call.start_expression.reset();temporal_call.end_expression.reset();
    LocalCalendarOffset literal;literal.days=1;LocalCalendarOffset null;null.operation=1;
    LocalCalendarOffset scaled;scaled.operation=5;scaled.arguments={literal};scaled.factor=cast_expression(integer_expression(2),{TypeKind::Double});
    for(const auto &calendar:std::vector<LocalCalendarOffset>{literal,null,scaled}) {
        temporal_call.start_calendar=calendar;temporal_call.end_calendar=literal;
        const auto encoded=encode_native_query(temporal);const auto decoded=decode_native_query(encoded);
        require(encode_native_query(decoded)==encoded,"calendar RANGE metadata codec changed tree");
        const auto compiled=compile_native_query(decoded,{{"range-source",TableDefinition({"/calendar.parquet"},temporal_source)}},5);
        require(compiled.stages.back().native_fragment->window_ranges,"owned calendar RANGE did not bind native interval expression");
    }
}

void native_typed_value_contracts() {
    using namespace cspark;
    // Values mirror the frontend's finite ISO / UTC / per-byte BLOB mapping.
    const std::vector<std::pair<DataType,std::string>> values{
        {{TypeKind::BigInt}, "-9223372036854775808"},
        {{TypeKind::Decimal,18,5}, "12.34000"},
        {{TypeKind::Boolean}, "true"},
        {{TypeKind::Varchar}, "quotes ' and Unicode 中文"},
        {{TypeKind::Date}, "2024-02-29"},
        {{TypeKind::Integer}, "-2147483648"},
        {{TypeKind::Double}, "1.23456789012345"},
        {{TypeKind::SmallInt}, "-32768"},
        {{TypeKind::Float}, "1.234567"},
        {{TypeKind::Uuid}, "00112233-4455-6677-8899-aabbccddeeff"},
        {{TypeKind::Blob}, "\\x00\\x27\\x5c\\xff"},
        {{TypeKind::Timestamp}, "2024-02-29 23:59:59.123456"},
        {{TypeKind::Time}, "24:00:00.000000"},
        {{TypeKind::TimestampTz}, "2024-02-29 23:59:59.123456+00"}
    };
    const Schema input{{1,"k",{},false}};
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=9;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"typed-source","s1",TableDefinition({},input)}};
    owned.native_root=1;
    NativeQueryBlock block;block.inputs={{1,0,"s1",input}};
    block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.projections={{"k",bind_column(1,"s1",input,"k")}};block.output_schema=input;
    std::string oracle="SELECT 7::BIGINT AS k";
    for(size_t i=0;i<values.size();++i) {
        const auto &type=values[i].first;const auto &text=values[i].second;
        const auto literal=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text});
        auto expression=cast_expression(literal,type);
        // Decimal literals additionally test preservation of the declared scale.
        if(type.kind==TypeKind::Decimal)expression=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::DecimalLiteral,type,false,0,0,{},text});
        const auto name="v"+std::to_string(i),null_name="n"+std::to_string(i);
        block.projections.push_back({name,expression});
        block.output_schema.push_back({static_cast<uint32_t>(2*i+2),name,type,false});
        block.projections.push_back({null_name,cast_expression(null_expression({TypeKind::Varchar}),type)});
        block.output_schema.push_back({static_cast<uint32_t>(2*i+3),null_name,type,true});
        const auto native_type=native_source_definition({1,"type",{{1,"v",type,true}}}).types[0];
        oracle+=",CAST("+d::Value(text).ToSQLString()+" AS "+native_type.ToString()+") AS "+name;
        oracle+=",CAST(NULL AS "+native_type.ToString()+") AS "+null_name;
    }
    owned.relational->output_schema=block.output_schema;owned.native_blocks={block};
    const auto wire=encode_native_query(owned);
    require(encode_native_query(decode_native_query(wire))==wire,"typed values changed owned v9 encoding");
    // compile_native_query destroys its complete planning database before return.
    const auto compiled=compile_native_query(decode_native_query(wire),
        {{"typed-source",TableDefinition({"/typed-source.parquet"},input)}},5);
    require(compiled.stages.size()==1,"typed literal projection added execution boundaries");
    const auto task=decode_native_task_fragment(encode_native_task_fragment(*compiled.stages[0].native_fragment));
    require(task.output_schema==block.output_schema,"typed native output lost declared precision or type");
    d::DuckDB database(nullptr);d::Connection receiver(database);
    auto restored=restore_native_task_plan(receiver,task);
    require(restored.types.size()==block.output_schema.size(),"typed native restore result width");
    for(size_t i=0;i<restored.types.size();++i)
        require(restored.types[i]==native_source_definition({1,"signature",{{1,"v",block.output_schema[i].type,true}}}).types[0],
            "typed native restore changed a result type");
    auto fragment=serialize_native_fragment(receiver,restored);
    const auto expected=receiver.Query(oracle);
    const auto expected_rows=collect(*expected);
    std::vector<NativeFragmentInput> bindings;
    bindings.push_back({native_source_definition(task.sources[0]),query(receiver,"SELECT 7::BIGINT AS k")});
    require(run(receiver,fragment,bindings)==expected_rows,"typed literals/NULL changed across planning instance destruction");
}

void native_scalar_value_contracts() {
    using namespace cspark;
    const Schema source{{1,"k",{},true}};
    const auto k=bind_column(1,"s1",source,"k");
    const auto text=[](const std::string &value) {return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},value});};
    const auto call=[](const std::string &name,DataType type,std::vector<Expression> arguments) {
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,type,true,0,0,{},name,0,std::move(arguments)});
    };
    const auto binary=[&](ExpressionKind kind) {return std::make_shared<const BoundExpression>(BoundExpression{
        kind,{},true,0,0,{}, {},0,{k,integer_expression(2)}});};
    const DataType boolean{TypeKind::Boolean},varchar{TypeKind::Varchar},integer{TypeKind::Integer};
    std::vector<std::pair<Expression,std::string>> cases{
        {binary(ExpressionKind::Multiply),"k*2"},{binary(ExpressionKind::Divide),"k//2"},
        {call("lower",varchar,{text("AbC 中文")}),"lower('AbC 中文')"},
        {call("upper",varchar,{text("AbC 中文")}),"upper('AbC 中文')"},
        {call("in",boolean,{k,integer_expression(7),null_expression()}),"k IN (7,NULL)"},
        {call("not_in",boolean,{k,integer_expression(7),null_expression()}),"k NOT IN (7,NULL)"},
        {call("distinct_from",boolean,{k,null_expression()}),"k IS DISTINCT FROM NULL"},
        {call("null_if",{},{k,integer_expression(7)}),"nullif(k,7)"},
        {call("length",integer,{text("a中")}),"length('a中')"},
        {call("octet_length",integer,{text("a中")}),"strlen('a中')"},
        {call("substring",varchar,{text("abcdef"),integer_expression(2),integer_expression(3)}),"substring('abcdef',2,3)"},
        {call("like",boolean,{text("a_b"),text("a_%")}),"'a_b' LIKE 'a_%' ESCAPE '\\'"},
        {call("not_like",boolean,{text("a_b"),text("a_%")}),"'a_b' NOT LIKE 'a_%' ESCAPE '\\'"},
        {call("concat_ws",varchar,{text(",")}),"concat_ws(',',NULL::VARCHAR)"},
        {call("concat",varchar,{text("a"),null_expression(varchar),text("b")}),"concat('a',NULL,'b')"},
        {call("greatest",{},{k,integer_expression(4)}),"greatest(k,4)"},
        {call("least",{},{k,integer_expression(4)}),"least(k,4)"},
        {call("mod",{},{k,integer_expression(2)}),"k%2"},
        {call("lpad",varchar,{text("x"),cast_expression(integer_expression(3),integer)}),"lpad('x',3,' ')"},
        {call("replace",varchar,{text("abca"),text("a"),text("z")}),"replace('abca','a','z')"},
        {call("round_even",{TypeKind::Double},{cast_expression(text("2.5"),{TypeKind::Double})}),"round_even(2.5::DOUBLE,0)"},
        {call("date_extract",integer,{text("year"),cast_expression(text("2024-02-29"),{TypeKind::Date})}),"date_part('year',DATE '2024-02-29')"}
    };
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=9;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"scalar-source","s1",TableDefinition({},source)}};owned.native_root=1;
    NativeQueryBlock block;block.inputs={{1,0,"s1",source}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.projections={{"k",k}};block.output_schema=source;std::string oracle="SELECT k";
    for(size_t i=0;i<cases.size();++i) {
        const auto name="f"+std::to_string(i);const auto expression=cases[i].first;
        block.projections.push_back({name,expression});block.output_schema.push_back({static_cast<uint32_t>(i+2),name,expression->type,true});
        oracle+=",CAST(("+cases[i].second+") AS "+native_source_definition({1,"type",{{1,"v",expression->type,true}}}).types[0].ToString()+")";
    }
    oracle+=" FROM (VALUES (7::BIGINT),(-3::BIGINT),(NULL::BIGINT)) t(k)";
    owned.relational->output_schema=block.output_schema;owned.native_blocks={block};
    auto decoded=decode_native_query(encode_native_query(owned));
    const auto compiled=compile_native_query(decoded,{{"scalar-source",TableDefinition({"/scalar.parquet"},source)}},5);
    d::DuckDB database(nullptr);d::Connection receiver(database);
    auto restored=restore_native_task_plan(receiver,*compiled.stages[0].native_fragment);
    const auto graph=serialize_native_fragment(receiver,restored);const auto expected=receiver.Query(oracle);
    require(!expected->HasError(),expected->GetError().c_str());
    std::vector<NativeFragmentInput> bindings;
    bindings.push_back({native_source_definition(compiled.stages[0].native_fragment->sources[0]),
        query(receiver,"SELECT * FROM (VALUES (7::BIGINT),(-3::BIGINT),(NULL::BIGINT)) t(k)")});
    require(run(receiver,graph,std::move(bindings))==collect(*expected),
        "native scalar values changed through owned codec and independent planner restore");
    for(const auto &name:std::vector<std::string>{"__cspark_partition_hash","__cspark_deferred_error","not_a_public_function"}) {
        auto bad=owned;auto value=call(name,{}, {k});bad.native_blocks[0].projections[1].expression=value;
        bad.native_blocks[0].output_schema[1].type=value->type;bad.relational->output_schema=bad.native_blocks[0].output_schema;
        fails([&]{validate_native_query(bad);},name=="not_a_public_function"?"unsupported scalar function":"private scalar");
    }
}

void native_aggregate_expression_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);setup(connection);
    register_native_fragment_source(connection,source_a());
    const NativeTaskSource source{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> files{{source,{"/aggregate-a.parquet","/aggregate-b.parquet"}}};
    const Schema real{{1,"value",{TypeKind::Double},true}},integer{{1,"value",{},true}},boolean{{1,"value",{TypeKind::Boolean},true}};
    struct Case {std::string call;Schema schema;};
    const std::vector<Case> cases{
        {"count(DISTINCT v) FILTER (WHERE v>10)",integer},
        {"CAST(sum(DISTINCT v) FILTER (WHERE v>10) AS DOUBLE)",real},
        {"avg(DISTINCT v) FILTER (WHERE k IS NOT NULL)",real},
        {"CAST(min(v) FILTER (WHERE v>10) AS BIGINT)",integer},
        {"CAST(max(DISTINCT v) FILTER (WHERE k IS NOT NULL) AS BIGINT)",integer},
        {"stddev_samp(v::DOUBLE)",real},{"stddev_pop(DISTINCT v::DOUBLE)",real},
        {"var_samp(v::DOUBLE) FILTER (WHERE k IS NOT NULL)",real},{"var_pop(DISTINCT v::DOUBLE)",real},
        {"covar_samp(v::DOUBLE,k::DOUBLE)",real},{"covar_pop(DISTINCT v::DOUBLE,k::DOUBLE)",real},
        {"corr(v::DOUBLE,k::DOUBLE) FILTER (WHERE k IS NOT NULL)",real},
        {"regr_avgx(v::DOUBLE,k::DOUBLE)",real},{"regr_avgy(v::DOUBLE,k::DOUBLE)",real},
        {"bool_and(v>10) FILTER (WHERE k IS NOT NULL)",boolean},{"bool_or(DISTINCT v>10)",boolean}
    };
    for(const auto &item:cases) {
        const auto tail=" FROM cspark_fragment_input_1()";
        auto graph=plan_native_query(connection,parse(connection,"SELECT "+item.call+" AS value"+tail));
        const auto wire=serialize_native_fragment(connection,graph);
        auto expected=connection.Query("SELECT "+item.call+" AS value FROM a");
        require(!expected->HasError(),expected->GetError().c_str());
        const auto actual=run(connection,wire,bind_inputs(connection));const auto reference=collect(*expected);
        bool equal=actual==reference;
        // DISTINCT hash iteration can change Welford's floating accumulation
        // order between independent native plans. Preserve exact shape/NULLs;
        // allow only a few rounding units for the approximate DOUBLE result.
        if(!equal && item.schema==real && actual.size()==1 && reference.size()==1 &&
            actual[0].size()==1 && reference[0].size()==1 && actual[0][0]!="<NULL>" && reference[0][0]!="<NULL>") {
            const auto observed=std::stod(actual[0][0]),wanted=std::stod(reference[0][0]);
            equal=std::isfinite(observed) && std::isfinite(wanted) &&
                std::abs(observed-wanted)<=8*std::numeric_limits<double>::epsilon()*std::max(1.0,std::abs(wanted));
        }
        require(equal,
            "native aggregate changed after codec: "+item.call+" actual="+
            (actual.empty()?"<no rows>":actual[0][0])+" expected="+(reference.empty()?"<no rows>":reference[0][0]));
        const auto complete=lower_native_query(connection,graph,files,item.schema,5);
        require(complete.stages.back().tasks.size()==1 && complete.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
            "global advanced aggregate lost complete input domain");
        require(std::none_of(complete.stages.begin(),complete.stages.end(),[](const auto &stage){return stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate;}),
            "advanced aggregate used unproved partial state");
        auto empty=plan_native_query(connection,parse(connection,"SELECT "+item.call+" AS value"+tail+" WHERE false"));
        auto empty_reference=connection.Query("SELECT "+item.call+" AS value FROM a WHERE false");
        auto empty_bindings=native_fragment_sources(*empty.root).empty()?std::vector<NativeFragmentInput>{}:
            bind_inputs(connection,false,"SELECT k,v,unused FROM a WHERE false");
        require(run(connection,serialize_native_fragment(connection,empty),empty_bindings)==collect(*empty_reference),"empty advanced aggregate cardinality or NULL changed");
    }
    const auto k=bind_column(1,"s1",source.schema,"k"),v=bind_column(1,"s1",source.schema,"v");
    const auto positive=comparison_expression(">",v,integer_expression(0));
    const auto vd=cast_expression(v,{TypeKind::Double}),kd=cast_expression(k,{TypeKind::Double});
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=13;owned.native_root=1;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"aggregate-source","s1",TableDefinition({},source.schema)}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.aggregation=true;block.groups={k};
    block.aggregates={{"count",{}, {v},true,positive},{"stddev_pop",{TypeKind::Double},{vd},false,{}},
        {"covar_pop",{TypeKind::Double},{vd,kd},false,{}},{"bool_and",{TypeKind::Boolean},{positive},false,null_test_expression(v,true)}};
    block.output_schema={{1,"k",{},true},{2,"n",{},true},{3,"spread",{TypeKind::Double},true},
        {4,"cov",{TypeKind::Double},true},{5,"all_positive",{TypeKind::Boolean},true}};
    block.projections={{"k",k}};
    for(size_t index=0;index<block.aggregates.size();++index) {
        BoundExpression reference{ExpressionKind::Scalar,block.aggregates[index].type,true};
        reference.name="__cspark_native_aggregate";reference.integer=static_cast<int64_t>(index+1);
        block.projections.push_back({block.output_schema[index+1].name,std::make_shared<const BoundExpression>(std::move(reference))});
    }
    owned.relational->output_schema=block.output_schema;owned.native_blocks={block};
    const auto encoded=encode_native_query(owned);const auto decoded=decode_native_query(encoded);
    require(encode_native_query(decoded)==encoded,"aggregate descriptor codec changed owned values");
    const auto compiled=compile_native_query(decoded,{{"aggregate-source",TableDefinition({"/aggregate-a.parquet","/aggregate-b.parquet"},source.schema)}},5);
    validate_plan(compiled);
    const auto &final=*compiled.stages.back().native_fragment;
    // The pinned optimizer separates DISTINCT and regular aggregate branches,
    // shares their input through a CTE, then joins the complete grouped results.
    require(final.partitioning.scope==NativePartitionScope::HashJoin && compiled.stages.back().tasks.size()==5,
        "mixed aggregate branch results lost their proved Hash Join domain: "+describe_plan(compiled));
    const auto grouped_stages=std::count_if(compiled.stages.begin(),compiled.stages.end(),[](const auto &stage){
        return stage.native_fragment->partitioning.scope==NativePartitionScope::HashAggregate;
    });
    require(grouped_stages>=2,"mixed aggregate rewrite lost its complete grouped branches");
    require(std::none_of(compiled.stages.begin(),compiled.stages.end(),[](const auto &stage){return stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate;}),
        "filtered/statistical fixture unexpectedly used partial state");
    // This unit checks the actual compiled DAG and every portable fragment;
    // the network/PG mixed cases execute the complete multi-branch DAG. Never
    // replay just its final Join against an invented two-stage aggregate input.
    for(const auto &stage:compiled.stages) {
        const auto fragment=decode_native_task_fragment(encode_native_task_fragment(*stage.native_fragment));
        d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
        auto restored=restore_native_task_plan(receiver,fragment);
        const auto expected_output=native_source_definition({1,"output",fragment.output_schema});
        require(std::vector<d::LogicalType>(restored.root->types.begin(),restored.root->types.end())==expected_output.types,
            "compiled aggregate fragment changed output types after independent restore");
        require(restored.names.size()==fragment.output_schema.size(),"compiled aggregate fragment changed output width");
        for(size_t index=0;index<fragment.output_schema.size();++index)
            require(restored.names[index].GetIdentifierName()==fragment.output_schema[index].name,
                "compiled aggregate fragment changed output field identity");
        const auto actual_inputs=native_fragment_sources(*restored.root);
        require(actual_inputs.size()==fragment.sources.size(),"compiled aggregate fragment changed source count");
        for(const auto &source_contract:fragment.sources) {
            const auto actual=std::find_if(actual_inputs.begin(),actual_inputs.end(),[&](const auto &input){return input.port==source_contract.port;});
            const auto expected=native_source_definition(source_contract);
            require(actual!=actual_inputs.end() && actual->identity==expected.identity && actual->names==expected.names && actual->types==expected.types,
                "compiled aggregate fragment changed source identity/schema after independent restore");
        }
        const auto restored_wire=serialize_native_fragment(receiver,restored);
        require(restored_wire.types==expected_output.types,"aggregate fragment codec changed restored output signature");
    }
}

void count_compatibility_contracts() {
    using namespace cspark;
    const Schema source{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}};
    const auto k=bind_column(1,"s1",source,"k"),v=bind_column(1,"s1",source,"v");
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=16;owned.native_root=1;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"count-source","s1",TableDefinition({},source)}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.aggregation=true;block.groups={k};block.output_schema={{1,"k",{},true},{2,"n",{},false}};
    BoundExpression aggregate{ExpressionKind::Scalar,{},false};aggregate.name="__cspark_native_aggregate";aggregate.integer=1;
    block.projections={{"k",k},{"n",std::make_shared<const BoundExpression>(aggregate)}};
    owned.native_blocks={block};owned.relational->output_schema=block.output_schema;
    const TableCatalog fixed{{"count-source",TableDefinition({"/count-a.parquet","/count-b.parquet"},source)}};
    for(const auto &name:std::vector<std::string>{"count","regr_count"})for(bool distinct:{false,true}) {
        auto input=owned;auto &query=input.native_blocks[0];
        auto args=std::vector<Expression>{v,k};
        if(name=="regr_count")for(auto &arg:args)arg=cast_expression(arg,{TypeKind::Double});
        query.aggregates={{name,{},args,distinct,comparison_expression(">",v,integer_expression(20))}};
        const auto encoded=encode_native_query(input);const auto decoded=decode_native_query(encoded);
        require(encode_native_query(decoded)==encoded,"COUNT compatibility descriptor codec changed values");
        const auto compiled=compile_native_query(decoded,fixed,5);validate_plan(compiled);
        for(const auto &stage:compiled.stages) {
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(*stage.native_fragment));
            d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
            auto restored=restore_native_task_plan(receiver,fragment);
            const auto expected=native_source_definition({1,"result",fragment.output_schema});
            require(std::vector<d::LogicalType>(restored.root->types.begin(),restored.root->types.end())==expected.types,
                "COUNT compatibility exposed STRUCT or changed BIGINT result");
        }
        if(distinct)continue; // Window DISTINCT remains outside this capability.
        auto window=input;auto &window_block=window.native_blocks[0];
        window_block.aggregation=false;window_block.groups.clear();window_block.aggregates.clear();
        NativeQueryWindow call;call.function=name;call.arguments=args;call.filter=comparison_expression(">",v,integer_expression(20));call.partitions={k};
        window_block.windows={call};auto reference=aggregate;reference.name="__cspark_native_window";
        window_block.projections[1].expression=std::make_shared<const BoundExpression>(reference);
        const auto window_plan=compile_native_query(decode_native_query(encode_native_query(window)),fixed,5);
        require(window_plan.stages.back().native_fragment->window_values &&
            window_plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashWindow,
            "COUNT compatibility window lost its FILTER or complete partition");
    }
    auto wide=owned;wide.native_blocks[0].aggregates={{"count",{},std::vector<Expression>(100,v),true,{}}};
    validate_plan(compile_native_query(decode_native_query(encode_native_query(wide)),fixed,5));

    // Exercise the actual Join cut with a private STRUCT below the final
    // public projection. Neither side may be moved before both are preflighted.
    d::DuckDB database(nullptr);d::Connection connection(database);setup(connection);execute(connection,"PRAGMA disable_optimizer");
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    const NativeTaskSource a{1,source_a().identity,source};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> files{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    for(const auto &join:std::vector<std::string>{"JOIN","LEFT JOIN"}) {
        const auto body="SELECT q.s.a AS n FROM (SELECT k,struct_pack(a:=v,b:=k) AS s FROM cspark_fragment_input_1()) q "+join+
            " cspark_fragment_input_2() b ON q.k=b.k";
        auto graph=plan_native_query(connection,parse(connection,body));
        const auto compiled=lower_native_query(connection,graph,files,{{1,"n",{},true}},5);validate_plan(compiled);
        require(compiled.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
            compiled.stages.back().tasks.size()==1 && std::all_of(compiled.stages.back().tasks[0].input_ports.begin(),
                compiled.stages.back().tasks[0].input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Gather;}),
            "private STRUCT Join input did not retain native contract with complete Gather domain");
        auto restored=restore_native_task_plan(connection,*compiled.stages.back().native_fragment);
        auto actual=run(connection,serialize_native_fragment(connection,restored),bind_inputs(connection,true));
        auto expected=connection.Query("SELECT a.v AS n FROM a "+join+" b ON a.k=b.k");
        require(!expected->HasError(),expected->GetError().c_str());auto reference=collect(*expected);
        std::sort(actual.begin(),actual.end());std::sort(reference.begin(),reference.end());
        require(actual==reference,"complete STRUCT Join fallback changed NULL or duplicate semantics");
    }
}

void grouping_sets_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);setup(connection);
    register_native_fragment_source(connection,source_a());
    // Exercise native bitmap semantics independently of frontend normalization:
    // a real NULL key has bit zero, while an omitted key has bit one.
    const std::vector<std::string> clauses{
        "GROUP BY k,v", "GROUP BY GROUPING SETS ((k,v),(k),(v),())",
        "GROUP BY ROLLUP(k,v)", "GROUP BY CUBE(k,v)",
        "WHERE false GROUP BY GROUPING SETS ((),())"};
    for(const auto &clause:clauses) {
        const bool empty=clause.find("WHERE false")!=std::string::npos;
        const auto projection=empty?"count(*) AS n":
            "k,v,count(*) AS n,CAST(grouping(k,v) AS INTEGER) AS mask";
        auto graph=plan_native_query(connection,parse(connection,"SELECT "+std::string(projection)+" FROM cspark_fragment_input_1() "+clause));
        auto bindings=native_fragment_sources(*graph.root).empty()?std::vector<NativeFragmentInput>{}:bind_inputs(connection);
        auto actual=run(connection,serialize_native_fragment(connection,graph),bindings);
        auto expected=connection.Query("SELECT "+std::string(projection)+" FROM a "+clause);
        require(!expected->HasError(),expected->GetError().c_str());
        auto reference=collect(*expected);std::sort(actual.begin(),actual.end());std::sort(reference.begin(),reference.end());
        require(actual==reference,"grouping sets bitmap, NULL or duplicate empty set changed after native restore");
        if(empty)require(actual==Rows({{"0"},{"0"}}),"duplicate empty grouping sets lost zero-input aggregate rows");
    }
    // Grouping-analytics rewrites can retain HUGEINT SUM values below the
    // public BIGINT cast. The complete region must stay native at that cut.
    const std::string mixed_projection="k,CAST(grouping(k) AS INTEGER) AS mask,count(DISTINCT v) FILTER (WHERE v>10) AS n,"
        "CAST(sum(DISTINCT v) FILTER (WHERE v>10) AS BIGINT) AS total,stddev_pop(v::DOUBLE) AS spread";
    const std::string mixed_tail=" GROUP BY ROLLUP(k) HAVING count(*)>0 ORDER BY mask,k NULLS LAST LIMIT 3";
    auto mixed=plan_native_query(connection,parse(connection,"SELECT "+mixed_projection+" FROM cspark_fragment_input_1()"+mixed_tail));
    const Schema mixed_output{{1,"k",{},true},{2,"mask",{TypeKind::Integer},false},{3,"n",{},false},
        {4,"total",{},true},{5,"spread",{TypeKind::Double},true}};
    const NativeTaskSource mixed_source{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const auto mixed_plan=lower_native_query(connection,mixed,{{mixed_source,{"/mixed-a.parquet","/mixed-b.parquet"}}},mixed_output,5);
    validate_plan(mixed_plan);
    auto mixed_expected=connection.Query("SELECT "+mixed_projection+" FROM a"+mixed_tail);
    require(!mixed_expected->HasError(),mixed_expected->GetError().c_str());
    require(run(connection,serialize_native_fragment(connection,mixed),bind_inputs(connection))==collect(*mixed_expected),
        "grouping DISTINCT/FILTER SUM changed native wider intermediate semantics");
    for(const auto &stage:mixed_plan.stages) {
        d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
        auto restored=restore_native_task_plan(receiver,*stage.native_fragment);
        const auto expected=native_source_definition({1,"result",stage.native_fragment->output_schema});
        require(std::vector<d::LogicalType>(restored.root->types.begin(),restored.root->types.end())==expected.types,
            "grouping wider intermediate leaked through an Exchange signature");
    }
    const Schema source{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}};
    const auto k=bind_column(1,"s1",source,"k"),v=bind_column(1,"s1",source,"v");
    BoundExpression grouping{ExpressionKind::Scalar,{TypeKind::Integer},false};
    grouping.name="__cspark_native_grouping";grouping.children={k,v};
    NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=14;owned.native_root=1;
    owned.relational=LogicalPlan{};owned.relational->relations={{1,"grouping-source","s1",TableDefinition({},source)}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
    block.aggregation=true;block.groups={k,v};block.grouping_sets={{0,1},{0},{1},{},{}};
    block.output_schema={{1,"k",{},true},{2,"v",{},true},{3,"mask",{TypeKind::Integer},false}};
    block.projections={{"k",k},{"v",v},{"mask",std::make_shared<const BoundExpression>(grouping)}};
    owned.native_blocks={block};owned.relational->output_schema=block.output_schema;
    for(bool explicit_sets:{true,false}) {
        auto input=owned;if(!explicit_sets)input.native_blocks[0].grouping_sets.clear();
        const auto encoded=encode_native_query(input);const auto decoded=decode_native_query(encoded);
        require(encode_native_query(decoded)==encoded,"grouping set codec lost ordering or duplicate empty sets");
        const auto compiled=compile_native_query(decoded,{{"grouping-source",TableDefinition({"/g1.parquet","/g2.parquet"},source)}},5);
        validate_plan(compiled);
        require(std::none_of(compiled.stages.begin(),compiled.stages.end(),[](const auto &stage){
            return stage.native_fragment->partitioning.scope==NativePartitionScope::PartialAggregate;
        }),"GROUPING function unexpectedly used partial aggregate state");
        for(const auto &stage:compiled.stages) {
            d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(*stage.native_fragment));
            auto restored=restore_native_task_plan(receiver,fragment);
            const auto signature=native_source_definition({1,"result",fragment.output_schema});
            require(std::vector<d::LogicalType>(restored.root->types.begin(),restored.root->types.end())==signature.types,
                "owned grouping sets changed output type after independent restore");
        }
    }
}

void set_operation_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);setup(connection);
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    const NativeTaskSource a{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> sources{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    const Schema output{{1,"k",{},true}};
    const std::vector<std::pair<std::string,NativeQueryKind>> modes{
        {"INTERSECT",NativeQueryKind::IntersectDistinct},{"INTERSECT ALL",NativeQueryKind::IntersectAll},
        {"EXCEPT",NativeQueryKind::ExceptDistinct},{"EXCEPT ALL",NativeQueryKind::ExceptAll}};
    for(const auto &mode:modes) {
        const auto sql="SELECT k FROM cspark_fragment_input_1() "+mode.first+" SELECT k FROM cspark_fragment_input_2() ORDER BY k NULLS FIRST";
        auto graph=plan_native_query(connection,parse(connection,sql));
        const auto before=serialize_native_fragment(connection,graph).payload;
        const auto complete=lower_native_query(connection,graph,sources,output,5);
        const auto &final=complete.stages.back();
        require(final.tasks.size()==1 && final.native_fragment->format_version==11 && final.native_fragment->set_operations &&
            native_task_protocol(*final.native_fragment)==18 && final.native_fragment->composition &&
            final.native_fragment->partitioning.scope==NativePartitionScope::Single,"set operation missing complete Task18 domain");
        require(final.tasks[0].input_ports.size()==2 &&
            std::all_of(final.tasks[0].input_ports.begin(),final.tasks[0].input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Gather;}),
            "set operation did not retain complete branches");
        size_t files=0;for(const auto &stage:complete.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)files+=!input.file.empty();
        require(files==4 && serialize_native_fragment(connection,graph).payload==before,"set lowering changed fixed source domain or caller graph");
        auto shared_sources=sources;
        for(auto &source:shared_sources) {
            for(const auto &file:source.files)source.object_uris.push_back("file://"+file.string());
            source.files.clear();
        }
        shared_sources[0].object_uris.push_back(shared_sources[0].object_uris[0]);
        const auto direct=lower_native_query(connection,graph,shared_sources,output,5);
        require(direct.stages.size()==1 && direct.stages[0].tasks.size()==1 && direct.stages[0].exchanges.empty(),
            "complete shared-source region introduced scan-and-copy producers");
        const auto &direct_task=direct.stages[0].tasks[0];
        require(direct_task.inputs.size()==5 && direct_task.input_ports.size()==2 &&
            direct_task.input_ports[0].inputs.size()==3 && direct_task.input_ports[1].inputs.size()==2 &&
            std::all_of(direct_task.input_ports.begin(),direct_task.input_ports.end(),[](const auto &port){return port.kind==PartitionReadKind::Source;}),
            "shared complete input lost repeated files or source port identity");
        const auto restored_direct=decode_plan(encode_plan(direct,"shared-complete"),"shared-complete");
        require(restored_direct.stages[0].tasks[0].inputs[0].uri==restored_direct.stages[0].tasks[0].inputs[2].uri,
            "shared source wire roundtrip deduplicated repeated file input");
        auto missing=complete;missing.stages.back().tasks[0].inputs.pop_back();missing.stages.back().tasks[0].input_ports.back().inputs.pop_back();
        fails([&]{validate_plan(missing);},"incomplete broadcast/gather read");
        auto wire=serialize_native_fragment(connection,graph);
        auto actual=run(connection,wire,bind_inputs(connection,true));
        auto expected=connection.Query("SELECT k FROM a "+mode.first+" SELECT k FROM b ORDER BY k NULLS FIRST");
        require(actual==collect(*expected),"set bag/NULL semantics changed after native restore");
        auto downgrade=wire;downgrade.set_operations=false;
        fails([&]{(void)restore_native_fragment(connection,downgrade,bind_inputs(connection,true));},"set operation graph capability mismatch");
        auto hash=wire;hash.partitioning=NativePartitionContract{NativePartitionScope::HashDistinct,{{1,0}}};
        fails([&]{(void)restore_native_fragment(connection,hash,bind_inputs(connection,true));},"set operations require complete Single");

        NativeQuery owned;owned.format_version=3;owned.native_query=true;owned.native_query_version=12;owned.native_root=3;
        owned.relational=LogicalPlan{};owned.relational->relations={{1,"a","s1",TableDefinition({},a.schema)},{2,"b","s2",TableDefinition({},b.schema)}};
        owned.relational->output_schema=output;
        for(const auto &input:std::vector<NativeTaskSource>{a,b}) {
            NativeQueryBlock leaf;leaf.inputs={{input.port,0,"s1",input.schema}};leaf.joins={{1,0,0,NativeJoinKind::Inner,{}}};leaf.join_root=1;
            leaf.projections={{"k",bind_column(1,"s1",input.schema,"k")}};leaf.output_schema=output;owned.native_blocks.push_back(leaf);
        }
        NativeQueryBlock root;root.kind=mode.second;root.left=1;root.right=2;root.output_schema=output;owned.native_blocks.push_back(root);
        const auto compiled=compile_native_query(decode_native_query(encode_native_query(owned)),
            {{"a",TableDefinition({"/a.parquet"},a.schema)},{"b",TableDefinition({"/b.parquet"},b.schema)}},5);
        require(compiled.stages.back().native_fragment->set_operations && compiled.stages.back().native_fragment->format_version==11,
            "owned v12 set kind lost native set operation");
        // The owned compiler uses its catalog relation identities (a/b), not
        // this test's orders@snapshot/dimension@snapshot proxy identities.
        // Rebuild in a genuinely independent receiver with the task contracts.
        d::DuckDB receiver_database(nullptr);d::Connection receiver(receiver_database);setup(receiver);
        const auto &task_fragment=*compiled.stages.back().native_fragment;
        auto detached=restore_native_task_plan(receiver,task_fragment);
        auto detached_wire=serialize_native_fragment(receiver,detached);
        std::vector<NativeFragmentInput> detached_inputs;
        for(const auto &source:task_fragment.sources)detached_inputs.push_back({native_source_definition(source),
            query(receiver,source.port==1?"SELECT k,v,unused FROM a":"SELECT k,label FROM b")});
        auto detached_rows=run(receiver,detached_wire,detached_inputs);
        auto detached_expected=receiver.Query("SELECT k FROM a "+mode.first+" SELECT k FROM b");
        auto reference=collect(*detached_expected);std::sort(detached_rows.begin(),detached_rows.end());std::sort(reference.begin(),reference.end());
        require(detached_rows==reference,"owned set type/ALL choice changed after planner destruction");
    }
    auto plain=plan_native_query(connection,parse(connection,"SELECT k FROM cspark_fragment_input_1()"));
    auto forged=serialize_native_fragment(connection,plain);forged.set_operations=true;
    fails([&]{(void)restore_native_fragment(connection,forged,bind_inputs(connection));},"set operation graph capability mismatch");
}

void complete_join_stage_contracts() {
    using namespace cspark;
    d::DuckDB database(nullptr);d::Connection connection(database);
    register_native_fragment_source(connection,source_a());register_native_fragment_source(connection,source_b());
    setup(connection);execute(connection,"INSERT INTO b VALUES (7,'x'),(8,'x')");
    const NativeTaskSource a{1,source_a().identity,{{1,"k",{},true},{2,"v",{},true},{3,"unused",{TypeKind::Varchar},true}}};
    const NativeTaskSource b{2,source_b().identity,{{1,"k",{},true},{2,"label",{TypeKind::Varchar},true}}};
    const std::vector<NativeSourceFiles> sources{{a,{"/a1.parquet","/a2.parquet"}},{b,{"/b1.parquet","/b2.parquet"}}};
    const Schema output{{1,"ak",{},true},{2,"bk",{},true}};
    {
        auto objects=sources;
        for(auto &source:objects) {
            for(size_t i=0;i<source.files.size();++i)
                source.object_uris.push_back("s3://fixed-bucket/source-"+std::to_string(source.source.port)+"-"+std::to_string(i)+".parquet");
            source.files.clear();
        }
        for(const auto &condition:std::vector<std::string>{"a.k=b.k","a.k<b.k"}) {
            auto graph=plan_native_query(connection,parse(connection,"SELECT a.k AS ak,b.k AS bk FROM cspark_fragment_input_1() a FULL JOIN cspark_fragment_input_2() b ON "+condition));
            const auto plan=lower_native_query(connection,graph,objects,output,5);
            size_t count=0;
            for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
                if(!input.uri.empty()){++count;require(input.file.empty() && !input.empty,"object source became local/empty");}
            require(count==4,"native fixed object domain omitted or duplicated");
        }
        auto mixed=objects;mixed[0].files={"/unrelated.parquet"};
        auto graph=plan_native_query(connection,parse(connection,"SELECT a.k AS ak,b.k AS bk FROM cspark_fragment_input_1() a JOIN cspark_fragment_input_2() b ON a.k=b.k"));
        fails([&]{lower_native_query(connection,graph,mixed,output,5);},"mixed native file/object source");
    }
    for(const auto &kind:std::vector<std::string>{"JOIN","LEFT JOIN","RIGHT JOIN","FULL JOIN"}) {
        for(const auto &condition:std::vector<std::string>{"a.k<b.k","a.k+1=b.k","a.unused=b.label"}) {
            auto graph=plan_native_query(connection,parse(connection,"SELECT a.k AS ak,b.k AS bk FROM cspark_fragment_input_1() a "+kind+" cspark_fragment_input_2() b ON "+condition));
            const auto before=serialize_native_fragment(connection,graph).payload;
            const auto complete=lower_native_query(connection,graph,sources,output,5);
            const auto detail=" kind="+kind+" condition="+condition+" reason="+complete.strategy_reason;
            if(condition=="a.unused=b.label"){
                const auto &fragment=*complete.stages.back().native_fragment;
                require(complete.stages.back().tasks.size()==5 && fragment.partitioning.scope==NativePartitionScope::HashJoin && fragment.join_keys && fragment.format_version==17 && native_task_protocol(fragment)==26,"proved direct VARCHAR Join lost Task26 Hash contract"+detail);
                auto wire=serialize_native_fragment(connection,graph);auto actual=run(connection,wire,bind_inputs(connection,true));auto expected=collect(*connection.Query("SELECT a.k,b.k FROM a "+kind+" b ON "+condition));std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
                require(actual==expected,"direct VARCHAR Join changed duplicate/NULL bag"+detail);
                auto old=wire;old.join_keys=false;old.partitioning=NativePartitionContract{};auto legacy=run(connection,old,bind_inputs(connection,true));std::sort(legacy.begin(),legacy.end());require(legacy==expected,"old saved Single VARCHAR Join meaning changed"+detail);
                require(serialize_native_fragment(connection,graph).payload==before,"wide-key lowering changed caller graph"+detail);
                size_t files=0;for(const auto &stage:complete.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)files+=!input.file.empty();require(files==4,"wide-key Join changed fixed source coverage"+detail);
                continue;
            }
            require(complete.stages.back().tasks.size()==1 && complete.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
                "unproved Join key domain was partitioned"+detail);
            require(complete.stages.back().tasks[0].input_ports.size()==2 &&
                std::all_of(complete.stages.back().tasks[0].input_ports.begin(),complete.stages.back().tasks[0].input_ports.end(),[](const auto &input){return input.kind==PartitionReadKind::Gather;}),
                "complete Join must read both complete gathered sources");
            size_t files=0;for(const auto &stage:complete.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)files+=!input.file.empty();
            require(files==4,"complete Join duplicated or omitted fixed source files");
            require(serialize_native_fragment(connection,graph).payload==before,"complete lowering changed caller graph");
            auto missing=complete;missing.stages.back().tasks[0].inputs.pop_back();missing.stages.back().tasks[0].input_ports.back().inputs.pop_back();
            fails([&]{validate_plan(missing);},"incomplete broadcast/gather read");
        }
    }
    for(const auto &condition:std::vector<std::string>{"FALSE","NULL::BOOLEAN","a.k=b.k OR a.v>b.k"}) {
        auto graph=plan_native_query(connection,parse(connection,"SELECT a.k AS ak,b.k AS bk FROM cspark_fragment_input_1() a FULL JOIN cspark_fragment_input_2() b ON "+condition));
        auto wire=serialize_native_fragment(connection,graph);
        require(wire.any_join,"arbitrary FULL Join must advertise its actual graph capability");
        const auto complete=lower_native_query(connection,graph,sources,output,5);
        require(complete.stages.back().native_fragment->any_join && complete.stages.back().native_fragment->format_version==10 &&
            native_task_protocol(*complete.stages.back().native_fragment)==16 && complete.stages.back().tasks.size()==1,
            "arbitrary FULL Join missing complete Task16 domain");
        const auto bindings=[&]() {
            std::vector<NativeFragmentInput> result;
            result.push_back({source_a(),connection.TableFunction(native_source_function(1))->GetQueryNode()});
            result.push_back({source_b(),connection.TableFunction(native_source_function(2))->GetQueryNode()});return result;
        };
        auto downgraded=wire;downgraded.any_join=false;
        fails([&]{(void)restore_native_fragment(connection,downgraded,bindings());},"arbitrary Join graph capability mismatch");
        auto partitioned=wire;partitioned.partitioning=NativePartitionContract{NativePartitionScope::HashJoin,{{1,0},{2,0}}};
        fails([&]{(void)restore_native_fragment(connection,partitioned,bindings());},"arbitrary Join requires complete Single");
    }
    auto plain=plan_native_query(connection,parse(connection,"SELECT k FROM cspark_fragment_input_1()"));
    auto forged=serialize_native_fragment(connection,plain);forged.any_join=true;
    fails([&]{std::vector<NativeFragmentInput> bindings;bindings.push_back({source_a(),connection.TableFunction(native_source_function(1))->GetQueryNode()});
        (void)restore_native_fragment(connection,forged,bindings);},"arbitrary Join graph capability mismatch");
}

void native_query_compile_contracts() {
    using namespace cspark;
    const Schema fields{{1,"k",{},true}};
    LogicalPlan select;
    select.relations={{1,"left","l",TableDefinition({},fields)},{2,"right","r",TableDefinition({},fields)}};
    const auto left=bind_column(1,"l",fields,"k"),right=bind_column(2,"r",fields,"k");
    select.join_condition=comparison_expression("=",left,right);
    select.projections={{"k",left}};select.output_schema=fields;
    NativeQuery query;query.format_version=3;query.native_query=true;query.native_query_version=2;query.relational=select;
    // Compilation inspects fixed contracts, never opens these execution inputs.
    TableCatalog fixed{{"left",TableDefinition({"/native-left.parquet"},fields)},
        {"right",TableDefinition({"/native-right.parquet"},fields)}};
    const auto diagnostic=[&](const NativeQuery &value,const TableCatalog &sources,uint32_t buckets,
        const std::string &phase,const std::string &code) {
        try {(void)compile_native_query(value,sources,buckets);}
        catch(const NativeQueryPlanningError &error) {
            require(error.phase==phase && error.code==code && !error.reason.empty(),"native planning diagnostic contract");
            require(std::string(error.what()).find("["+phase+"/"+code+"]")!=std::string::npos,
                "native planning diagnostic lost phase/code");
            return;
        }
        throw std::runtime_error("expected native planning diagnostic "+code);
    };
    const auto plan=compile_native_query(query,fixed,5);
    require(plan.stages.size()==3 && describe_plan(plan).find("native two-sided Hash Exchange")!=std::string::npos,
        "native query compiler failed to describe chosen stages");
    auto tree=query; tree.native_query_version=8; tree.relational->join_condition={};
    tree.relational->relations={{11,"third","t",TableDefinition({},fields)},
        {7,"left","l",TableDefinition({},fields)},{2,"right","r",TableDefinition({},fields)}};
    const auto sparse_left=bind_column(7,"l",fields,"k"),sparse_right=bind_column(2,"r",fields,"k"),
        sparse_third=bind_column(11,"t",fields,"k");
    tree.relational->projections={{"k",sparse_left}};
    tree.native_joins={{7,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},
        {0,1,2,NativeJoinKind::Inner,comparison_expression("=",sparse_left,sparse_right)},
        {11,0,0,NativeJoinKind::Inner,{}},
        {0,3,4,NativeJoinKind::Inner,comparison_expression("=",sparse_right,sparse_third)}};
    tree.native_join_root=5;
    auto tree_sources=fixed;tree_sources.emplace("third",TableDefinition({"/native-third.parquet"},fields));
    const auto sparse_plan=compile_native_query(decode_native_query(encode_native_query(tree)),tree_sources,5);
    require(sparse_plan.stages.size()==5,"sparse reordered relation IDs must retain Join source identity");
    auto single=query;single.native_query_version=4;
    single.relational->relations.resize(1);single.relational->join_condition={};
    const auto single_plan=compile_native_query(single,fixed,5);
    require(single_plan.stages.size()==1 && single_plan.stages[0].tasks.size()==1 &&
        single_plan.stages[0].native_fragment->partitioning.scope==NativePartitionScope::RowLocal,
        "single-source Query builder did not create a source-local plan");
    auto ordered=single;ordered.native_query_version=5;
    ordered.native_order={{integer_expression(0),false,false},{left,true,true}};
    ordered.native_has_slice=true;ordered.native_limit=2;ordered.native_offset=1;
    const auto ordered_plan=compile_native_query(ordered,fixed,5);
    require(ordered_plan.stages.size()==2 && ordered_plan.stages.back().tasks.size()==1,
        "ordered Query builder treated bound constant as a positional reference");
    auto outer=query;outer.native_query_version=6;outer.native_join_kind=NativeJoinKind::Left;
    const auto outer_plan=compile_native_query(outer,fixed,5);
    require(outer_plan.stages.size()==3,"LEFT Query builder did not retain two-sided Hash execution");
    outer.relational->join_condition=boolean_expression(ExpressionKind::And,{outer.relational->join_condition,comparison_expression("=",integer_expression(1),integer_expression(0))});
    auto multi=fixed;multi.at("left").files={"/native-left-1.parquet","/native-left-2.parquet","/native-left-3.parquet"};
    const auto null_extended=compile_native_query(outer,multi,5);
    require(null_extended.stages.size()==1 && null_extended.stages[0].tasks.size()==1 &&
        null_extended.stages[0].tasks[0].inputs.size()==3 &&
        null_extended.strategy_reason.find("complete-source single Task")!=std::string::npos,
        "optimized LEFT NULL extension must retain the complete source file domain");
    for(const auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto complete=query;complete.native_query_version=7;complete.native_join_kind=kind;
        require(compile_native_query(complete,fixed,5).stages.size()==3,"RIGHT/FULL builder must retain complete two-sided Hash layout");
        complete.relational->join_condition=boolean_expression(ExpressionKind::And,{complete.relational->join_condition,
            comparison_expression("=",integer_expression(1),integer_expression(0))});
        if(kind==NativeJoinKind::Right) {
            auto right_files=fixed;right_files.at("right").files={"/right-1.parquet","/right-2.parquet","/right-3.parquet"};
            const auto eliminated=compile_native_query(complete,right_files,5);
            require(eliminated.stages.size()==1 && eliminated.stages[0].tasks.size()==1 &&
                eliminated.stages[0].tasks[0].inputs.size()==3 && eliminated.stages[0].native_fragment->sources[0].port==2,
                "RIGHT eliminated-side fallback must read all preserved right files in one Task");
        } else require(compile_native_query(complete,fixed,5).stages.size()==3,"FULL equality plus false must preserve both unmatched domains");
    }
    auto invalid=query;invalid.native_query=false;
    diagnostic(invalid,fixed,5,"query_validation","invalid_native_query");
    diagnostic(query,fixed,0,"query_validation","invalid_buckets");
    diagnostic(query,{},5,"source_binding","unresolved_source");
    auto changed=fixed;changed.at("left").schema[0].name="changed";
    diagnostic(query,changed,5,"source_binding","stale_source_signature");
    changed=fixed;changed.at("left").files.clear();changed.at("left").object_uris={"s3://bucket/key"};
    const auto object_plan=compile_native_query(query,changed,5);
    size_t fixed_objects=0;
    for(const auto &stage:object_plan.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
        if(input.uri=="s3://bucket/key")++fixed_objects;
    require(fixed_objects==1,"native Query did not preserve exact object source");
    require(describe_plan(object_plan).find("required_task_protocol 17")!=std::string::npos,"object explain omitted required Task17");
    changed.at("left").files={"/mixed-file.parquet"};
    diagnostic(query,changed,5,"source_binding","unsupported_source");
    auto snapshot_query=query;
    const SourceSnapshot snapshot{"table-left",1,"metadata-left",1};
    snapshot_query.relational->relations[0].definition.snapshot=snapshot;
    changed=fixed;changed.at("left").snapshot=snapshot;changed.at("left").snapshot->snapshot_id=2;
    diagnostic(snapshot_query,changed,5,"source_binding","stale_source_snapshot");
    auto range=query;range.relational->join_condition=comparison_expression("<",left,right);
    const auto complete_range=compile_native_query(range,fixed,5);
    require(complete_range.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,
        "owned non-equality Join requires native complete domain");
    // The transaction wrapper rethrows generic DuckDB Exception while retaining
    // its ErrorData category. It must not become a cspark capability diagnostic.
    auto ungrouped=query;ungrouped.native_query_version=3;ungrouped.native_aggregation=true;
    ungrouped.native_having=comparison_expression(">",left,integer_expression(0));
    bool binder_failed=false;
    try {(void)compile_native_query(ungrouped,fixed,5);}
    catch(const NativeQueryPlanningError &) {throw std::runtime_error("Binder failure was reclassified as capability");}
    catch(const std::exception &error) {binder_failed=d::ErrorData(error).Type()==d::ExceptionType::BINDER;}
    require(binder_failed,"expected original native Binder error category");
}
}

void optimizer_contract(){
    cspark::NativeOptimizerOptions options;duckdb::DBConfig config;
    cspark::apply_native_optimizer_options(config,options,false);
    require(config.IsOptimizerDisabled(duckdb::OptimizerType::WINDOW_SELF_JOIN) &&
        config.IsOptimizerDisabled(duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION) &&
        !config.IsOptimizerDisabled(duckdb::OptimizerType::JOIN_ORDER),"empty native options changed fixed defaults/protection");
    const std::vector<std::pair<std::string,duckdb::OptimizerType>> rules{
        {"filter-pushdown",duckdb::OptimizerType::FILTER_PUSHDOWN},{"unused-columns",duckdb::OptimizerType::UNUSED_COLUMNS},
        {"join-order",duckdb::OptimizerType::JOIN_ORDER},{"build-side-probe-side",duckdb::OptimizerType::BUILD_SIDE_PROBE_SIDE},
        {"top-n",duckdb::OptimizerType::TOP_N}};
    for(const auto &[name,type]:rules){
        cspark::set_native_optimizer_rule(options,name,false);cspark::apply_native_optimizer_options(config,options,false);
        require(config.IsOptimizerDisabled(type),"native optimizer off did not reach fixed kernel: "+name);
        cspark::set_native_optimizer_rule(options,name,true);cspark::apply_native_optimizer_options(config,options,false);
        require(!config.IsOptimizerDisabled(type),"native optimizer on did not restore stage: "+name);
    }
    cspark::apply_native_optimizer_options(config,options,true);
    require(config.IsOptimizerDisabled(duckdb::OptimizerType::JOIN_ORDER) &&
        config.IsOptimizerDisabled(duckdb::OptimizerType::BUILD_SIDE_PROBE_SIDE),"explicit on bypassed right-build protection");
    require(cspark::describe_native_optimizer_options(options,true).find("mandatory right-build protection")!=std::string::npos,
        "effective native optimizer protection was hidden");
    bool rejected=false;try{cspark::set_native_optimizer_rule(options,"collapse-project",false);}catch(const std::invalid_argument &){rejected=true;}
    require(rejected,"legacy rule was falsely mapped to a native optimizer stage");
}

void owned_range_contracts() {
    using namespace cspark;
    TableDefinition source;source.schema={{1,"k",{},true},{2,"v",{TypeKind::Varchar},true}};source.files={"/missing/range-a.parquet","/missing/range-b.parquet"};const TableCatalog fixed{{"events",source}};
    auto query=test::scan_query_fixture("events",source);const auto k=test::query_column(query,1,"k"),v=test::query_column(query,1,"v");
    test::query_outputs(query,{{"label",v},{"original_key",k}});query.native_blocks[0].order={{k,true,true},{v,false,false}};
    const auto plan=compile_native_query(query,fixed,3);
    require(plan.stages.size()==4 && plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::RangeSort && plan.stages.back().tasks.size()==3,"terminal RangeSort did not preserve four-stage ordered layout");
    size_t roles=0;for(const auto &stage:plan.stages)if(stage.native_fragment->range){++roles;require(native_task_protocol(*stage.native_fragment)==28,"Range graph bypassed Task28 gate");duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);require(bool(restore_native_task_plan(receiver,*stage.native_fragment).root),"fresh Range fragment restore failed");}
    require(roles==3 && plan.stages.back().native_fragment->output_schema.size()==2 && plan.stages.back().native_fragment->output_schema[0].name=="label","range roles or public projection changed");
    auto forged=*plan.stages.back().native_fragment;forged.range->keys[0].descending=!forged.range->keys[0].descending;bool rejected=false;try{duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);(void)restore_native_task_plan(receiver,forged);}catch(const std::exception &){rejected=true;}require(rejected,"Range metadata forged actual order flags");
    const auto &route=*plan.stages[2].native_fragment;duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);
    receiver.context->RunFunctionInTransaction([&]{auto genuine=native_range_bucket_function(duckdb::LogicalType::BIGINT);duckdb::ScalarFunction fake(genuine.GetName(),{duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BOOLEAN,duckdb::LogicalType::BOOLEAN},duckdb::LogicalType::BIGINT,[](duckdb::DataChunk &,duckdb::ExpressionState &,duckdb::Vector &){});duckdb::CreateScalarFunctionInfo info(std::move(fake));duckdb::Catalog::GetSystemCatalog(*receiver.context).CreateFunction(*receiver.context,info);});
    rejected=false;try{(void)restore_native_task_plan(receiver,route);}catch(const std::exception &){rejected=true;}require(rejected,"same private function name impersonated registered Range factory");
    auto single=fixed;single["events"].files.resize(1);
    auto ordered=query;test::query_outputs(ordered,{{"k",k}});ordered.native_blocks[0].order={{k,false,false}};
    const auto complete=compile_native_query(ordered,single,3);
    for(const auto &stage:complete.stages)require(!stage.native_fragment->range,"single complete parent acquired unnecessary Range stages");
    auto nested=query;nested.native_blocks[0].has_slice=true;nested.native_blocks[0].limit=5;
    NativeQueryBlock consumer;consumer.inputs={{0,1,"n",nested.native_blocks[0].output_schema}};consumer.joins={{1,0,0,NativeJoinKind::Inner,{}}};consumer.join_root=1;
    const auto key=bind_column(1,"n",consumer.inputs[0].schema,"original_key");consumer.projections={{"original_key",key}};consumer.output_schema={{1,"original_key",key->type,key->nullable}};consumer.filter=comparison_expression(">",key,integer_expression(0));nested.native_blocks.push_back(consumer);nested.native_root=2;nested.relational->output_schema=consumer.output_schema;
    const auto filtered=compile_native_query(nested,fixed,3);for(const auto &stage:filtered.stages)require(!stage.native_fragment->range,"derived ORDER unexpectedly acquired terminal Range contract");
}

void owned_join_key_contracts() {
    using namespace cspark;
    for(const auto &type:std::vector<DataType>{{TypeKind::Varchar},{TypeKind::Decimal,12,3},{TypeKind::Double},{TypeKind::Float},{TypeKind::Boolean},{TypeKind::Date},{TypeKind::Time},{TypeKind::Timestamp},{TypeKind::TimestampTz},{TypeKind::Uuid},{TypeKind::Blob}}){
        TableDefinition source({"/missing/left-a.parquet","/missing/left-b.parquet"},{{1,"k",type,true}});
        auto right=source;right.files={"/missing/right-a.parquet","/missing/right-b.parquet"};const TableCatalog fixed{{"a",source},{"b",right}};
        auto query=test::join_query_fixture(fixed,"a","b");NativePlanningOptions shuffle;shuffle.join_strategy=JoinStrategy::Shuffle;
        const auto plan=compile_native_query(query,fixed,3,shuffle);const auto &fragment=*plan.stages.back().native_fragment;
        require(fragment.partitioning.scope==NativePartitionScope::HashJoin && fragment.join_keys && fragment.format_version==17,"direct same-type broad Join key lost actual Task26 proof");
    }
}

int main() {
    try {
        optimizer_contract();
        owned_range_contracts();
        owned_join_key_contracts();
        roundtrip_contracts();
        intermediate_batches_contract();
        rejection_contracts();
        values_runtime_contracts();
        streaming_generator_contracts();
        aggregate_state_contracts();
        distribution_contracts();
        join_key_capability_contracts();
        automatic_stage_contracts();
        multi_join_stage_contracts();
        single_source_stage_contracts();
        native_query_compile_contracts();
        native_aggregate_expression_contracts();
        count_compatibility_contracts();
        grouping_sets_contracts();
        set_operation_stage_contracts();
        complete_join_stage_contracts();
        native_typed_value_contracts();
        native_scalar_value_contracts();
        window_stage_contracts();
        window_value_contracts();
        window_range_contracts();
        composition_stage_contracts();
        distributed_composition_contracts();
        global_order_stage_contracts();
        std::cout << "PASS native planning, cross-instance fragments, input remapping and rejection contracts\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
