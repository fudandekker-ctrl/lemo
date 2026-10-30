#include "raw_query_fixture.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/optimizer.hpp"
#include "cspark/native_planning/range.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/main/client_context.hpp>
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
void terminal_range() {
    TableDefinition source;source.schema={{1,"k",{},true},{2,"v",{TypeKind::Varchar},true}};source.files={"/missing/range-a.parquet","/missing/range-b.parquet"};const TableCatalog fixed{{"events",source}};
    const auto plan=compile_native_sql("SELECT v AS label,k AS original_key FROM events ORDER BY k DESC NULLS FIRST,v ASC NULLS LAST",fixed,3);
    check(plan.stages.size()==4 && plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::RangeSort && plan.stages.back().tasks.size()==3,"terminal RangeSort did not preserve four-stage ordered layout");
    size_t roles=0;for(const auto &stage:plan.stages)if(stage.native_fragment->range){++roles;check(native_task_protocol(*stage.native_fragment)==28,"Range graph bypassed Task28 gate");duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);check(bool(restore_native_task_plan(receiver,*stage.native_fragment).root),"fresh Range fragment restore failed");}
    check(roles==3 && plan.stages.back().native_fragment->output_schema.size()==2 && plan.stages.back().native_fragment->output_schema[0].name=="label","range roles or public projection changed");
    auto forged=*plan.stages.back().native_fragment;forged.range->keys[0].descending=!forged.range->keys[0].descending;bool rejected=false;try{duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);(void)restore_native_task_plan(receiver,forged);}catch(const std::exception &){rejected=true;}check(rejected,"Range metadata forged actual order flags");
    const auto &route=*plan.stages[2].native_fragment;duckdb::DuckDB db(nullptr);duckdb::Connection receiver(db);
    receiver.context->RunFunctionInTransaction([&]{auto genuine=native_range_bucket_function(duckdb::LogicalType::BIGINT);duckdb::ScalarFunction fake(genuine.GetName(),{duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT,duckdb::LogicalType::BOOLEAN,duckdb::LogicalType::BOOLEAN},duckdb::LogicalType::BIGINT,[](duckdb::DataChunk &,duckdb::ExpressionState &,duckdb::Vector &){});duckdb::CreateScalarFunctionInfo info(std::move(fake));duckdb::Catalog::GetSystemCatalog(*receiver.context).CreateFunction(*receiver.context,info);});
    rejected=false;try{(void)restore_native_task_plan(receiver,route);}catch(const std::exception &){rejected=true;}check(rejected,"same private function name impersonated registered Range factory");
    auto single=fixed;single["events"].files.resize(1);
    const auto complete=compile_native_sql("SELECT k FROM events ORDER BY k",single,3);
    for(const auto &stage:complete.stages)check(!stage.native_fragment->range,"single complete parent acquired unnecessary Range stages");
    const auto nested=compile_native_sql("SELECT * FROM (SELECT * FROM events ORDER BY k LIMIT 5) q WHERE k>0",fixed,3);for(const auto &stage:nested.stages)check(!stage.native_fragment->range,"derived ORDER unexpectedly acquired terminal Range contract");
}
void terminal_topn() {
    TableDefinition source;source.schema={{1,"k",{},true}};
    source.files={"/missing/native-topn-a.parquet","/missing/native-topn-b.parquet"};
    const TableCatalog fixed{{"a",source},{"b",source}};
    const std::string joined="SELECT a.k FROM a JOIN b ON a.k=b.k";
    const auto terminal=compile_native_sql(joined+" ORDER BY 1 DESC LIMIT 5 OFFSET 2",fixed,3);
    check(terminal.strategy_reason.find("partition-local Top-N candidates 7")!=std::string::npos && terminal.stages.back().native_fragment->topn && terminal.stages.back().native_fragment->topn->role==NativeTopNRole::Global,"terminal composition TopN lost local/global candidate contract");
    bool local=false;for(const auto &stage:terminal.stages)if(stage.native_fragment->topn && stage.native_fragment->topn->role==NativeTopNRole::Local){local=true;check(stage.native_fragment->topn->limit==7 && native_task_protocol(*stage.native_fragment)==11,"terminal local candidates changed limit plus offset or capability");}check(local,"terminal TopN lost partition-local candidates");
    const auto nested=compile_native_sql("SELECT k FROM ("+joined+" ORDER BY 1 DESC LIMIT 5 OFFSET 2) n WHERE k>0",fixed,3);
    for(const auto &stage:nested.stages)check(!stage.native_fragment->topn,"derived TopN consumed by Filter retained terminal candidate metadata");
    NativePlanningOptions disabled;set_native_optimizer_rule(disabled.optimizer,"top-n",false);
    const auto unoptimized=compile_native_sql(joined+" ORDER BY 1 DESC LIMIT 5 OFFSET 2",fixed,3,disabled);
    for(const auto &stage:unoptimized.stages)check(!stage.native_fragment->topn,"TopN-off introduced local candidates");
}
void auto_join_selection() {
    TableDefinition small;small.files={"/missing/native-auto-small.parquet"};small.schema={{1,"k",{},true},{2,"payload",{TypeKind::Varchar},true}};TableStatistics a;a.rows=5;a.data_bytes=100;small.statistics=a;
    TableDefinition large;large.files={"/missing/native-auto-large-a.parquet","/missing/native-auto-large-b.parquet"};large.schema={{1,"k",{},true},{2,"weight",{TypeKind::Double},true}};TableStatistics b;b.rows=500;b.data_bytes=10000;large.statistics=b;
    const TableCatalog fixed{{"a",small},{"b",large}};const std::string sql="SELECT a.k AS ak,a.payload,b.k AS bk,b.weight FROM a JOIN b ON a.k=b.k WHERE a.k>0";
    size_t called=0;NativePlanningOptions options;options.join_selector=[&](const NativeJoinFacts &facts)->std::optional<NativeJoinDecision>{++called;check(!facts.sides[0].statistics || facts.sides[0].statistics->rows==5,"fixed kernel flipped the small-left fixture before Auto normalizer");check(facts.buckets==3 && facts.sides[0].port && facts.sides[1].port,"Auto lost actual fixed-source facts");for(const auto &side:facts.sides)if(side.statistics)check(side.statistics->rows==5 || side.statistics->rows==500,"Auto guessed predicate selectivity");for(const auto &side:facts.sides)if(side.build_allowed && side.statistics && side.statistics->rows_known && side.statistics->rows==5)return NativeJoinDecision{side.port,"small fixture"};return {};};
    set_native_optimizer_rule(options.optimizer,"join-order",false);set_native_optimizer_rule(options.optimizer,"build-side-probe-side",false);
    const auto selected=compile_native_sql(sql,fixed,3,options);check(called==1 && selected.stages.back().native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin,"per-Join Auto selector was not applied");check(native_task_protocol(*selected.stages.back().native_fragment)==26,"Auto normalization bypassed Task26 capability");duckdb::DuckDB receiver_database(nullptr);duckdb::Connection receiver(receiver_database);check(bool(restore_native_task_plan(receiver,*selected.stages.back().native_fragment).root),"Auto normalized fragment failed strict actual-right restore");
    const auto &output=selected.stages.back().native_fragment->output_schema;check(output.size()==4 && output[0].name=="ak" && output[1].name=="payload" && output[1].type.kind==TypeKind::Varchar && output[2].name=="bk" && output[3].name=="weight" && output[3].type.kind==TypeKind::Double,"Auto normalization reordered original output fields");
    const auto &consumer=selected.stages.back().tasks[0];for(const auto &port:consumer.input_ports)if(port.kind==PartitionReadKind::Broadcast){const auto parent=consumer.inputs[port.inputs[0]].producer->stage_id;bool seen=false;for(const auto &stage:selected.stages)if(stage.id==parent)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(!input.file.empty()){check(input.file==small.files[0],"Auto broadcast wrong original fixed source after normalization");seen=true;}check(seen,"Auto lost selected source inputs");}
    // Fixed DuckDB2 constant_comparison_join.test uses JOIN BY for explicit
    // RIGHT_SEMI. Disable kernel flipping so our actual-right normalizer runs.
    auto right_semi_options=options;bool right_semi_seen=false;
    right_semi_options.join_selector=[&](const NativeJoinFacts &facts)->std::optional<NativeJoinDecision>{
        check(facts.sides[0].build_allowed && !facts.sides[1].build_allowed && facts.sides[0].statistics && facts.sides[0].statistics->rows==5,"RIGHT_SEMI fixture did not reach the actual-left-only build branch");
        right_semi_seen=true;return NativeJoinDecision{facts.sides[0].port,"explicit RIGHT_SEMI left build"};
    };
    const auto right_semi=compile_native_sql("SELECT b.k AS preserved_key,b.weight FROM a JOIN BY (TYPE RIGHT_SEMI) b ON a.k=b.k",fixed,3,right_semi_options);
    const auto &semi_stage=right_semi.stages.back();const auto &semi_fragment=*semi_stage.native_fragment;
    check(right_semi_seen && semi_fragment.partitioning.scope==NativePartitionScope::BroadcastJoin && native_task_protocol(semi_fragment)==26,"RIGHT_SEMI normalization lost Broadcast/Task26 proof");
    check(semi_fragment.output_schema.size()==2 && semi_fragment.output_schema[0].name=="preserved_key" && semi_fragment.output_schema[1].name=="weight" && semi_fragment.output_schema[1].type.kind==TypeKind::Double,"RIGHT_SEMI normalization lost original preserved-right output");
    duckdb::DuckDB semi_database(nullptr);duckdb::Connection semi_receiver(semi_database);check(bool(restore_native_task_plan(semi_receiver,semi_fragment).root),"RIGHT_SEMI normalized graph failed strict restore");
    bool semi_build=false,semi_probe=false;
    for(const auto &port:semi_stage.tasks[0].input_ports){const bool build=port.kind==PartitionReadKind::Broadcast;check(build || port.kind==PartitionReadKind::Narrow,"RIGHT_SEMI unexpected consumer read role");for(const auto index:port.inputs){const auto parent=semi_stage.tasks[0].inputs[index].producer->stage_id;for(const auto &stage:right_semi.stages)if(stage.id==parent)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(!input.file.empty()){if(build){check(input.file==small.files[0],"RIGHT_SEMI build is not original left");semi_build=true;}else{check(std::find(large.files.begin(),large.files.end(),input.file)!=large.files.end(),"RIGHT_SEMI probe is not original right");semi_probe=true;}}}}
    check(semi_build && semi_probe,"RIGHT_SEMI source role evidence missing");
    called=0;auto shuffled=options;shuffled.join_strategy=JoinStrategy::Shuffle;const auto hash=compile_native_sql(sql,fixed,3,shuffled);check(!called && hash.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoin,"explicit Shuffle called Auto policy");
    auto unknown=fixed;unknown["a"].statistics.reset();unknown["b"].statistics.reset();called=0;const auto conservative=compile_native_sql(sql,unknown,3,options);check(called==1 && conservative.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoin,"unknown fixed statistics were guessed");
    auto independent=options;auto branch_sources=fixed;branch_sources.emplace("c",small);branch_sources.emplace("d",large);
    independent.join_selector=[](const NativeJoinFacts &facts)->std::optional<NativeJoinDecision>{if(facts.sides[0].port!=1 || facts.sides[1].port!=2)return {};for(const auto &side:facts.sides)if(side.build_allowed && side.statistics && side.statistics->rows==5)return NativeJoinDecision{side.port,"selected source pair"};return {};};
    const auto branches=compile_native_sql("SELECT a.k FROM a JOIN b ON a.k=b.k UNION ALL SELECT c.k FROM c JOIN d ON c.k=d.k",branch_sources,3,independent);size_t broadcasts=0,hashes=0;for(const auto &stage:branches.stages){broadcasts+=stage.native_fragment->partitioning.scope==NativePartitionScope::BroadcastJoin;hashes+=stage.native_fragment->partitioning.scope==NativePartitionScope::HashJoin;}check(broadcasts==1 && hashes==1,"Auto decision leaked into an independently unselected Join");
    auto none=options;none.join_selector=[](const NativeJoinFacts &)->std::optional<NativeJoinDecision>{return {};};
    const std::string grouped_sql="SELECT a.k,count(*) FROM a JOIN b ON a.k=b.k GROUP BY a.k";
    auto baseline=none;baseline.join_selector={};const auto original_grouped=compile_native_sql(grouped_sql,fixed,3,baseline);const auto no_choice_grouped=compile_native_sql(grouped_sql,fixed,3,none);
    check(original_grouped.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoinAggregate && no_choice_grouped.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoinAggregate && original_grouped.stages.size()==no_choice_grouped.stages.size(),"Auto NoChoice disabled existing HashJoinAggregate fusion");
    auto invalid=options;invalid.join_selector=[](const auto &)->std::optional<NativeJoinDecision>{return NativeJoinDecision{128,"foreign"};};bool failed=false;try{(void)compile_native_sql(sql,fixed,3,invalid);}catch(const std::invalid_argument &){failed=true;}check(failed,"foreign Auto build port was accepted");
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
    auto mixed=fixed;mixed["build"].schema[0].type={TypeKind::Double};const auto widened=compile_native_sql("SELECT p.k FROM probe p JOIN build b ON p.k=b.k",mixed,3,shuffle);check(widened.stages.back().native_fragment->partitioning.scope==NativePartitionScope::HashJoin && native_task_protocol(*widened.stages.back().native_fragment)==26,"safe bound widening did not retain same-type direct Hash proof");
}
void computed_join_keys() {
    TableDefinition left;left.schema={{1,"text_key",{TypeKind::Varchar},true},{2,"left_value",{},true}};left.files={"/missing/computed-left.parquet"};
    auto right=left;right.schema[1]={2,"right_value",{TypeKind::Double},true};right.files={"/missing/computed-right.parquet"};
    const TableCatalog fixed{{"a",left},{"b",right}};
    NativePlanningOptions options;options.join_strategy=JoinStrategy::Shuffle;
    set_native_optimizer_rule(options.optimizer,"join-order",false);set_native_optimizer_rule(options.optimizer,"build-side-probe-side",false);
    for(const std::string comparison:{"=","IS NOT DISTINCT FROM"}){
        const auto plan=compile_native_sql("SELECT a.left_value AS original_left,b.right_value AS original_right FROM a JOIN b ON lower(a.text_key) "+comparison+" lower(b.text_key)",fixed,3,options);
        const auto &fragment=*plan.stages.back().native_fragment;
        check(fragment.partitioning.scope==NativePartitionScope::HashJoin && fragment.join_keys && native_task_protocol(fragment)==26,"safe computed VARCHAR key did not become a proved direct Hash key");
        check(fragment.output_schema.size()==2 && fragment.output_schema[0].name=="original_left" && fragment.output_schema[0].type.kind==TypeKind::BigInt && fragment.output_schema[1].name=="original_right" && fragment.output_schema[1].type.kind==TypeKind::Double,"hidden Join keys changed public aliases/types/width");
        for(const auto &source:fragment.sources)check(source.schema.size()==3,"computed-key producer omitted original fields or hidden key");
        duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);check(bool(restore_native_task_plan(connection,fragment).root),"computed direct-key graph failed strict restore");
    }
    const auto fallible_cast=compile_native_sql("SELECT a.left_value,b.right_value FROM a JOIN b ON CAST(a.text_key AS BIGINT)=CAST(b.text_key AS BIGINT)",fixed,3,options);
    check(fallible_cast.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single,"fallible text cast was materialized before its Join domain");
    auto integers=fixed;integers["a"].schema[0].type={};integers["b"].schema[0].type={};
    for(const std::string predicate:{"abs(a.text_key)=abs(b.text_key)"}){
        const auto plan=compile_native_sql("SELECT a.left_value,b.right_value FROM a JOIN b ON "+predicate,integers,3,options);
        check(plan.stages.back().native_fragment->partitioning.scope==NativePartitionScope::Single && plan.stages.back().tasks.size()==1,"fallible computed Join key was moved before its original domain");
    }
    // Raw admission already excludes random(). Preserve that earlier boundary;
    // this fixture must not claim it reached a complete-domain Join Task.
    rejected("SELECT a.left_value,b.right_value FROM a JOIN b ON random()+a.text_key=random()+b.text_key",integers);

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
int main(){try{contracts();scan_partitions();optimizer_options();terminal_range();terminal_topn();auto_join_selection();join_strategies();computed_join_keys();std::cout<<"PASS raw native SQL admission, fixed binding and Task execution\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
