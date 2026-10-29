#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/optimizer.hpp"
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
std::vector<std::string> execute(const std::string &sql,const NativePlanningOptions &options = {}) {
    const auto plan=compile_native_sql(sql,{},3,options);
    check(plan.stages.size()==1 && plan.stages[0].native_fragment,"source-free raw SQL did not produce a complete native Task");
    const auto wire=encode_plan(plan,"raw-query");const auto restored=decode_plan(wire,"raw-query");
    duckdb::DuckDB database(nullptr);duckdb::Connection receiver(database);
    auto root=restore_native_task(receiver,*restored.stages[0].native_fragment,{});
    auto result=receiver.Query(duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)));check(!result->HasError(),result->GetError());
    std::vector<std::string> rows;while(auto chunk=result->Fetch())for(duckdb::idx_t row=0;row<chunk->size();++row){std::string text;for(duckdb::idx_t col=0;col<chunk->ColumnCount();++col){if(col)text+='|';const auto value=chunk->GetValue(col,row);text+=value.IsNull()?"NULL":value.ToString();}rows.push_back(std::move(text));}
    std::sort(rows.begin(),rows.end());return rows;
}
void optimizer_options() {
    const std::string sql="SELECT n FROM (VALUES (3::BIGINT),(1),(2)) t(n) ORDER BY n LIMIT 2";
    for(bool enabled:{false,true}) {
        NativePlanningOptions options;set_native_optimizer_rule(options.optimizer,"top-n",enabled);
        const auto plan=compile_native_sql(sql,{},3,options);
        duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
        auto restored=restore_native_task_plan(connection,*plan.stages.back().native_fragment);
        bool top_n=false;
        std::function<void(duckdb::LogicalOperator &)> visit=[&](auto &node){
            top_n=top_n || node.type==duckdb::LogicalOperatorType::LOGICAL_TOP_N;
            for(auto &child:node.children)visit(*child);
        };visit(*restored.root);
        check(top_n==enabled,"raw compiler ignored native TopN optimizer setting");
        check(execute(sql,options)==std::vector<std::string>({"1","2"}),"TopN setting changed raw query result");
        check(plan.strategy_reason.find(enabled?"top-n=on":"top-n=off")!=std::string::npos,"raw compiler lost effective optimizer diagnostics");
    }
}
void join_strategies() {
    TableDefinition source;source.schema={{1,"k",{},true}};source.files={"/missing/probe-a.parquet","/missing/probe-b.parquet"};
    auto build=source;build.files={"/missing/build-a.parquet","/missing/build-b.parquet"};TableCatalog fixed{{"probe",source},{"build",build}};
    NativePlanningOptions broadcast;broadcast.join_strategy=JoinStrategy::BroadcastRight;
    for(const auto &kind:std::vector<std::string>{"JOIN","LEFT JOIN","SEMI JOIN","ANTI JOIN"}){
        const auto plan=compile_native_sql("SELECT p.k FROM probe p "+kind+" build b ON p.k=b.k",fixed,3,broadcast);const auto &stage=plan.stages.back();
        check(stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin && stage.native_fragment->join_keys && stage.native_fragment->format_version==17,"explicit right broadcast lost its capability/proof");
        check(stage.tasks.size()==2,"Broadcast duplicated or collapsed probe task coverage");
        for(const auto &task:stage.tasks){size_t narrow=0,whole=0;for(const auto &port:task.input_ports){if(port.kind==PartitionReadKind::Narrow){check(!port.exchange && port.inputs.size()==1,"probe does not own one parent block");++narrow;}if(port.kind==PartitionReadKind::Broadcast){check(port.inputs.size()==2,"build relation incomplete");++whole;}}check(narrow==1 && whole==1,"Broadcast read roles changed");}
    }
    for(const auto &predicate:std::vector<std::string>{"EXISTS","NOT EXISTS"}){
        const auto plan=compile_native_sql("SELECT p.k FROM probe p WHERE "+predicate+"(SELECT 1 FROM build b WHERE b.k=p.k)",fixed,3,broadcast);
        const bool applied=std::any_of(plan.stages.begin(),plan.stages.end(),[](const auto &stage){return stage.native_fragment && stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin;});
        check(applied || plan.strategy_reason.find("unsatisfied")!=std::string::npos,"SubLink Join candidate was neither planned nor explicitly closed");
    }
    NativePlanningOptions shuffle;shuffle.join_strategy=JoinStrategy::Shuffle;
    const auto hashed=compile_native_sql("SELECT p.k FROM probe p JOIN build b ON p.k=b.k",fixed,3,shuffle);for(const auto &stage:hashed.stages)for(const auto &edge:stage.exchanges)check(edge.kind!=ExchangeKind::Broadcast,"forced Shuffle selected Broadcast");
    const auto full=compile_native_sql("SELECT p.k FROM probe p FULL JOIN build b ON p.k=b.k",fixed,3,broadcast);check(full.strategy_reason.find("unsatisfied")!=std::string::npos,"illegal build-side fallback hid the unsatisfied request");
    bool no_join=false;try{(void)compile_native_sql("SELECT k FROM probe",fixed,3,broadcast);}catch(const std::invalid_argument &){no_join=true;}check(no_join,"BroadcastRight without Join was silently ignored");
    for(const auto &type:std::vector<DataType>{{TypeKind::Varchar},{TypeKind::Decimal,12,3},{TypeKind::Double},{TypeKind::Float},{TypeKind::Boolean},{TypeKind::Date},{TypeKind::Time},{TypeKind::Timestamp},{TypeKind::TimestampTz},{TypeKind::Uuid},{TypeKind::Blob}}){
        auto typed=fixed;typed["probe"].schema[0].type=type;typed["build"].schema[0].type=type;
        const auto plan=compile_native_sql("SELECT p.k FROM probe p JOIN build b ON p.k=b.k",typed,3,shuffle);
        const auto &fragment=*plan.stages.back().native_fragment;check(fragment.partitioning.scope==NativePartitionScope::HashJoin && fragment.join_keys && fragment.format_version==17,"direct same-type broad Join key was not gated on new capability");
    }
    auto mixed=fixed;mixed["build"].schema[0].type={TypeKind::Double};const auto complete=compile_native_sql("SELECT p.k FROM probe p JOIN build b ON p.k=b.k",mixed,3,shuffle);check(complete.stages.back().tasks.size()==1,"computed/mixed key was eagerly materialized before its native Join");
}
void scan_partitions() {
    TableDefinition source;source.schema={{1,"k",{},true}};
    source.files={"/missing/native-partition-a.parquet","/missing/native-partition-a.parquet","/missing/native-partition-b.parquet"};
    const TableCatalog fixed{{"events",source},{"rhs",source}};
    NativePlanningOptions grouped;grouped.source_partitioner=[](const TableDefinition &value){NativeScanPartitionPlan plan;plan.reason="injected groups";std::vector<PlanInput> group;for(const auto &file:value.files){PlanInput input;input.file=file;group.push_back(input);}plan.groups.push_back(std::move(group));return plan;};
    const auto count_sources=[](const ExecutionPlan &plan){size_t count=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)for(const auto &port:task.input_ports)if(port.kind==PartitionReadKind::Source){check(port.inputs.size()==3,"native scan lost grouped inputs or duplicate file");++count;}return count;};
    check(count_sources(compile_native_sql("SELECT k FROM events",fixed,3,grouped))==1,"scan callback did not group row-local tasks");
    check(count_sources(compile_native_sql("SELECT CAST(sum(k) AS BIGINT) FROM events",fixed,3,grouped))==1,"partial aggregate dropped scan groups");
    check(count_sources(compile_native_sql("SELECT e.k FROM events e JOIN rhs r ON e.k=r.k",fixed,3,grouped))==2,"join producers dropped scan groups");
    check(count_sources(compile_native_sql("SELECT e.k FROM events e LEFT JOIN rhs r ON FALSE",fixed,3,grouped))==1,"complete outer fallback dropped grouped source coverage");
    auto invalid=[&](NativeScanPartitionPlan replacement,const TableDefinition &definition=TableDefinition{}){NativePlanningOptions options;options.source_partitioner=[replacement](const auto &){return replacement;};bool failed=false;try{(void)compile_native_sql("SELECT k FROM events",{{"events",definition.files.empty()?source:definition}},3,options);}catch(const std::invalid_argument &){failed=true;}check(failed,"invalid native scan coverage accepted");};
    NativeScanPartitionPlan missing;PlanInput a;a.file=source.files[0];PlanInput b;b.file=source.files[2];missing.groups={{a,b}};invalid(missing);
    auto excess=missing;excess.groups={{a,a,a,b}};invalid(excess);
    auto foreign=missing;foreign.groups[0][0].file="/missing/foreign.parquet";invalid(foreign);
    TableDefinition ranged=source;ranged.files.resize(1);TableStatistics stats;stats.rows=12;ranged.file_statistics[ranged.files[0].string()]=stats;ranged.file_row_groups[ranged.files[0].string()]={{0,4,10},{4,8,10}};
    NativeScanPartitionPlan split;auto first=a;first.range=ParquetReadRange{0,4};auto second=a;second.range=ParquetReadRange{4,12};split.groups={{first},{second}};
    NativePlanningOptions ranges;ranges.source_partitioner=[split](const auto &){return split;};const auto planned=compile_native_sql("SELECT k FROM events",{{"events",ranged}},3,ranges);
    size_t range_count=0;for(const auto &stage:planned.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)range_count+=bool(input.range);check(range_count==2,"native row-group range plan not consumed");
    auto repeated=ranged;repeated.files.push_back(repeated.files[0]);auto repeated_split=split;repeated_split.groups.push_back(split.groups[0]);repeated_split.groups.push_back(split.groups[1]);NativePlanningOptions repeated_options;repeated_options.source_partitioner=[repeated_split](const auto &){return repeated_split;};const auto repeated_plan=compile_native_sql("SELECT k FROM events",{{"events",repeated}},3,repeated_options);check(repeated_plan.stages[0].tasks.size()==4,"duplicate fixed range multiplicity was deduplicated");
    auto gap=split;gap.groups.pop_back();invalid(gap,ranged);
    auto overlap=split;overlap.groups[1][0].range=ParquetReadRange{0,12};invalid(overlap,ranged);
    auto unaligned=split;unaligned.groups[0][0].range=ParquetReadRange{0,5};invalid(unaligned,ranged);
    auto unknown=ranged;unknown.file_statistics.clear();invalid(split,unknown);
    TableDefinition empty;empty.schema=source.schema;empty.empty_source=true;NativePlanningOptions empty_options;empty_options.source_partitioner=[](const auto &){NativeScanPartitionPlan p;PlanInput input;input.empty=true;p.groups={{input}};return p;};
    const auto empty_plan=compile_native_sql("SELECT k FROM events",{{"events",empty}},3,empty_options);check(empty_plan.stages[0].tasks[0].inputs[0].empty,"typed empty scan callback changed");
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
int main(){try{contracts();scan_partitions();optimizer_options();join_strategies();std::cout<<"PASS raw native SQL admission, fixed binding and Task execution\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
