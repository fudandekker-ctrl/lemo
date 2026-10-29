#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <algorithm>
#include <functional>
#include <iostream>

namespace {
using namespace cspark;
void check(bool value,const std::string &reason){if(!value)throw std::runtime_error(reason);}
void rejected(const std::string &sql,const TableCatalog &fixed={}) {
    try{(void)compile_native_sql(sql,fixed,3);}catch(const NativeQueryPlanningError &error){check(error.phase=="sql_admission","unsafe SQL reached binding: "+std::string(error.what()));return;}
    throw std::runtime_error("unsafe SQL was admitted: "+sql);
}
std::vector<std::string> execute(const std::string &sql) {
    const auto plan=compile_native_sql(sql,{},3);
    check(plan.stages.size()==1 && plan.stages[0].native_fragment,"source-free raw SQL did not produce a complete native Task");
    const auto wire=encode_plan(plan,"raw-query");const auto restored=decode_plan(wire,"raw-query");
    duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
    auto root=restore_native_task(receiver,*restored.stages[0].native_fragment,{});
    auto result=receiver.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)));check(!result->HasError(),result->GetError());
    std::vector<std::string> rows;while(auto chunk=result->Fetch())for(duckdb::idx_t row=0;row<chunk->size();++row){std::string text;for(duckdb::idx_t col=0;col<chunk->ColumnCount();++col){if(col)text+='|';const auto value=chunk->GetValue(col,row);text+=value.IsNull()?"NULL":value.ToString();}rows.push_back(std::move(text));}
    std::sort(rows.begin(),rows.end());return rows;
}
void contracts() {
    check(execute("SELECT 3/2 AS fraction")==std::vector<std::string>{"1.5"},"native raw arithmetic changed");
    check(execute("SELECT CAST(sum(n) AS DECIMAL(38,0)) AS total FROM (VALUES (1::BIGINT),(2::BIGINT)) v(n)")==std::vector<std::string>{"3"},"opaque intermediate did not survive to its explicit public CAST");
    check(execute("WITH c AS (SELECT n FROM (VALUES (1::BIGINT),(2::BIGINT)) v(n)) SELECT n,(SELECT max(n) FROM c) AS biggest FROM c")==std::vector<std::string>({"1|2","2|2"}),"CTE/scalar raw native pipeline changed");
    check(execute("SELECT n,n=ANY(SELECT m FROM (VALUES (1::BIGINT),(NULL::BIGINT)) r(m) WHERE m=n) AS marker FROM (VALUES (1::BIGINT),(2::BIGINT)) l(n)")==std::vector<std::string>({"1|true","2|false"}),"correlated raw SQL did not use native subqueries");
    check(execute("SELECT n,lag(n) OVER (ORDER BY n) AS previous FROM (VALUES (1::BIGINT),(2::BIGINT)) v(n)")==std::vector<std::string>({"1|NULL","2|1"}),"raw window computation changed");
    for(const auto &sql:std::vector<std::string>{
        "SELECT 1;SELECT 2","COPY (SELECT 1) TO '/tmp/not-authorized.parquet'","ATTACH '/tmp/not-authorized.db' AS stolen",
        "SELECT * FROM '/tmp/not-authorized.parquet'","SELECT * FROM read_parquet('/tmp/not-authorized.parquet')",
        "SELECT * FROM cspark_fragment_input_1()","SELECT * FROM duckdb_tables()","SELECT * FROM missing",
        "WITH hidden AS (SELECT * FROM read_csv('/tmp/not-authorized.csv')) SELECT 1",
        "SELECT CASE WHEN TRUE THEN 1 ELSE (SELECT count(*) FROM glob('/tmp/*')) END AS v",
        "SELECT sum(1) FILTER (WHERE EXISTS(SELECT * FROM read_parquet('/tmp/not-authorized.parquet'))) AS v",
        "SELECT 1 ORDER BY (SELECT count(*) FROM read_parquet('/tmp/not-authorized.parquet'))",
        "SELECT $1 AS v","SELECT current_setting('home_directory') AS v","WITH c AS (SELECT * FROM c) SELECT * FROM c"
    })rejected(sql);
    bool opaque=false;try{(void)compile_native_sql("SELECT sum(n) AS total FROM (VALUES (1::BIGINT)) v(n)",{},2);}catch(const NativeQueryPlanningError &error){opaque=error.phase=="public_output" && std::string(error.what()).find("HUGEINT")!=std::string::npos;}
    check(opaque,"opaque final HUGEINT did not require an explicit public boundary");
    Schema schema{{9,"k",{},true}};TableDefinition source;source.schema=schema;source.files={"/missing/native-raw-fixed-source.parquet"};source.snapshot=SourceSnapshot{"raw-fixed",7,"file:///missing/metadata.json",11};
    const auto fixed=TableCatalog{{"events",source}};const auto plan=compile_native_sql("SELECT k FROM events",fixed,3);
    check(plan.snapshots.size()==1 && plan.snapshots[0].table_id=="raw-fixed" && stage_output_schema(plan.stages.back(),0)[0].type==schema[0].type,"fixed source identity or result type changed");
    bool input=false;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &binding:task.inputs)input|=binding.file==source.files[0];check(input,"fixed proxy dropped its immutable file binding");
    auto objects=fixed;objects["events"].object_uris={"file:///missing/native-raw-fixed-source.parquet"};objects["events"].files.clear();objects.emplace("rhs",source);
    const auto outer=compile_native_sql("SELECT e.k FROM events e LEFT JOIN rhs r ON FALSE",objects,3);
    size_t uris=0;for(const auto &stage:outer.stages)for(const auto &task:stage.tasks)for(const auto &binding:task.inputs)if(!binding.uri.empty()){check(!binding.empty && binding.uri==objects.at("events").object_uris[0],"outer native fallback changed immutable object identity");++uris;}
    check(uris==1,"outer native fallback dropped its fixed object input");
    rejected("SELECT * FROM main.events",fixed);
    auto ambiguous=fixed;ambiguous.emplace("EVENTS",source);rejected("SELECT * FROM events",ambiguous);
}
}
int main(){try{contracts();std::cout<<"PASS raw native SQL admission, fixed binding and Task execution\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
