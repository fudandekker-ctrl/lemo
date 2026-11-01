#include "../registered_cluster_fixture.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/local_plan.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/executor/output_writer.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "../native_query_fixture.hpp"
#include "../native_task_fragment_fixture.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "../../src/worker/staging_cleanup.hpp"
#include <chrono>
#include <thread>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <set>
#include <future>
#include <atomic>
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
cspark::Expression column(uint32_t input, const cspark::ColumnField &field) {
    return std::make_shared<const cspark::BoundExpression>(cspark::BoundExpression{
        cspark::ExpressionKind::Column, field.type, field.nullable, input, field.id, {}, field.name, 0, {}});
}
void write_native_query_fixture(cspark::NativeQuery query,const std::string &name,
    const cspark::TableDefinition &fixed,const std::filesystem::path &source,
    const cspark::Schema &output_schema,const std::filesystem::path &output) {
    using namespace cspark;
    query.native_blocks.at(query.native_root-1).output_schema=output_schema;
    const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
        test::fixed_task_fragment(query,{{name,fixed}})));
    require(fragment.sources.size()==1,"native query fixture lost its single scan dependency");
    NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
    const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
        return restore_native_task(connection,fragment,{input});
    }};
    DuckDBExecutor executor(output.string()+".spill");
    ParquetOutputWriter writer(executor,output_schema,{output});
    executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
}
cspark::Expression native_window_reference(const cspark::DataType &type,uint32_t slot,bool nullable) {
    cspark::BoundExpression value{cspark::ExpressionKind::Scalar,type,nullable};value.name="__cspark_native_window";value.integer=slot;
    return std::make_shared<const cspark::BoundExpression>(value);
}
void normal_shuffle_digest_contract(cspark::DuckDBExecutor &executor,const std::filesystem::path &directory) {
    using namespace cspark;
    const auto selected=directory/"shuffle-selected.parquet",corrupt=directory/"shuffle-same-size.parquet";
    executor.query("COPY (SELECT 1::BIGINT k) TO "+sql_string(selected.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    executor.query("COPY (SELECT 2::BIGINT k) TO "+sql_string(corrupt.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    const auto proof=fingerprint_local_file(selected),changed=fingerprint_local_file(corrupt);
    require(proof.bytes==changed.bytes && proof.sha256!=changed.sha256,"same-length Shuffle corruption fixture invalid");
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-producer");
    producer.publish("selected-block",corrupt);producer.start();
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-consumer");worker.start();
    const Schema schema{{1,"k",{},true}};
    const TableDefinition source({selected},schema);
    const auto bound=test::scan_query_fixture("digest_input",source);
    RemoteTask task;task.spec.identity={"normal-shuffle-digest",1,0,0};task.spec.operation=TaskOperation::LocalPlan;
    task.spec.native_fragment=test::fixed_task_fragment(bound,{{"digest_input",source}});
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    task.spec.inputs={{"/network/input.parquet",proof.bytes}};task.spec.output_directory="/network/output";
    task.files={{producer.endpoint(),"selected-block",proof.bytes,{},{},InputOrigin::ExchangeOutput}};
    task.input_sha256={{0,proof.sha256}};
    const auto saved=decode_remote_task(encode_remote_task(task));
    require(saved.input_sha256==task.input_sha256 && saved.broadcast_inputs.empty(),"ordinary Exchange proof lost in checkpoint");
    NetworkClient client(worker.endpoint(),1000);client.submit(worker.incarnation(),task);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(;;) {
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        if(terminal_task_status(status.state)) {
            require(status.state=="fetch_failed" && status.failed_input==0 && !status.result &&
                status.detail.find("digest differs from selected output")!=std::string::npos,
                "ordinary Shuffle accepted same-length corrupt data or lost FetchFailed identity");break;
        }
        require(std::chrono::steady_clock::now()<deadline,"Shuffle digest failure did not finish");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    auto missing=task;missing.spec.identity.attempt_id=1;missing.input_sha256.clear();bool rejected=false;
    try {client.submit(worker.incarnation(),missing);}catch(const std::exception &){rejected=true;}
    require(rejected,"typed Exchange submission accepted a missing digest");
    while(!client.close_query(worker.incarnation(),task.spec.identity.query_id)) {
        require(std::chrono::steady_clock::now()<deadline,"failed Shuffle input cleanup did not drain");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
void multi_file_input_contract(const std::filesystem::path &directory) {
    using namespace cspark;
    // Native source registrations are immutable for this connection. Keep this
    // contract group isolated while reusing its connection across failures.
    DuckDBExecutor executor((directory/"fan-in-spill").string());
    const Schema schema{{1,"k",{},false},{2,"s",{TypeKind::Varchar},true}};
    const auto source=directory/"fan-in.parquet",empty=directory/"fan-in-empty.parquet";
    executor.query("COPY (SELECT i::BIGINT k,CASE WHEN i%5=0 THEN NULL ELSE 'value-'||i END s FROM range(16) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
    executor.query("COPY (SELECT * FROM read_parquet("+sql_string(source.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
    const TableDefinition fixed({source},schema);
    const auto bound=test::scan_query_fixture("fan_in",fixed);
    auto fragment=test::fixed_task_fragment(bound,{{"fan_in",fixed}});
    const auto bind_input=[](NativeTaskFragment fragment,NativeFileInput input) {
        return DuckDBPlan{[fragment=std::move(fragment),input=std::move(input)](duckdb::Connection &connection) {
            return restore_native_task(connection,fragment,{input});
        }};
    };
    for(bool ranged:{false,true}) {
        NativeFileInput binding;binding.port=fragment.sources.at(0).port;std::string selections;
        for(unsigned i=0;i<65;++i) {
            const bool present=i%9!=0;
            binding.locations.push_back((present?source:empty).string());
            std::optional<ParquetReadRange> range;
            if(ranged && i%4)range=i%7?ParquetReadRange{i%8,i%8+3}:ParquetReadRange{20,23};
            if(ranged)binding.ranges.push_back(range);
            if(i)selections+=',';
            selections+="("+std::to_string(present)+","+(range?std::to_string(range->begin):"NULL::BIGINT")+","+
                (range?std::to_string(range->end):"NULL::BIGINT")+")";
        }
        const auto output=directory/(ranged?"fan-in-ranges.parquet":"fan-in-whole.parquet");
        if (!ranged) {
            duckdb::DuckDB database(nullptr);
            duckdb::Connection connection(database);
            for (bool explicit_whole_ranges : {false, true}) {
                auto whole=binding;
                if (explicit_whole_ranges) whole.ranges.resize(whole.locations.size());
                auto root=restore_native_task(connection,fragment,{whole});
                size_t scans=0,unions=0;
                std::function<void(const duckdb::LogicalOperator &)> inspect=[&](const auto &op) {
                    scans+=op.type==duckdb::LogicalOperatorType::LOGICAL_GET;
                    unions+=op.type==duckdb::LogicalOperatorType::LOGICAL_UNION;
                    for (const auto &child:op.children) inspect(*child);
                };
                inspect(*root);
                require(scans==1 && unions==0,"whole-file collection expanded into per-file execution branches");
            }
        }
        {ParquetOutputWriter writer(executor,schema,{output});
            executor.query(bind_input(fragment,binding),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
            writer.finish();}
        const auto expected="SELECT s.* FROM read_parquet("+sql_string(source.string())+") s CROSS JOIN (VALUES "+selections+
            ") r(present,lo,hi) WHERE present=1 AND (lo IS NULL OR (k>=lo AND k<hi))";
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(executor.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "multi-file input lost duplicates, NULLs, empty files or range coverage");
        for(unsigned mismatch=0;mismatch<3;++mismatch) {
            const auto bad=directory/("fan-in-bad-"+std::to_string(mismatch)+".parquet");
            if(!std::filesystem::exists(bad)) {
                const std::string projection=mismatch==0?"k::INTEGER k,s":mismatch==1?"k renamed,s":"k";
                executor.query("COPY (SELECT "+projection+" FROM read_parquet("+sql_string(source.string())+")) TO "+sql_string(bad.string())+" (FORMAT PARQUET)");
            }
            auto invalid=binding;invalid.locations.back()=bad.string();bool rejected=false;
            try {executor.query(bind_input(fragment,invalid));}catch(const std::exception &){rejected=true;}
            require(rejected,"multi-file input silently cast or hid a later file's schema mismatch");
        }
        auto missing=binding;missing.locations.back()=(directory/"missing-input.parquet").string();
        uint64_t delivered=0;bool rejected=false;
        try {executor.query(bind_input(fragment,missing),[&](duckdb_data_chunk chunk){delivered+=duckdb_data_chunk_get_size(chunk);return true;});}
        catch(const std::exception &){rejected=true;}
        require(rejected && !delivered,"missing later file delivered a partial result");
    }
    // Real columns with virtual-column names remain ordinary whole-file data.
    const Schema auxiliary{{1,"file_row_number",{},false},{2,"filename",{TypeKind::Varchar},true}};
    const auto collision=directory/"auxiliary-names.parquet";
    executor.query("COPY (SELECT 42::BIGINT file_row_number,NULL::VARCHAR filename) TO "+sql_string(collision.string())+" (FORMAT PARQUET)");
    const TableDefinition named_source({collision},auxiliary);
    auto named_query=test::scan_query_fixture("fan_in_auxiliary",named_source);
    named_query.relational->relations[0].id=2;
    named_query.native_blocks[0].inputs[0].source=2;
    fragment=test::fixed_task_fragment(named_query,{{"fan_in_auxiliary",named_source}});
    NativeFileInput named{fragment.sources.at(0).port,{collision.string(),collision.string()}};
    require(executor.query(bind_input(fragment,named)).rows==2,"whole-file scan hid an auxiliary-name source column");
    named.ranges={ParquetReadRange{0,1},std::nullopt};bool rejected=false;
    try {executor.query(bind_input(fragment,named));}catch(const std::exception &){rejected=true;}
    require(rejected,"range ordinal collision silently hid a physical column");
    require(executor.query("SELECT 42").rows==1,"multi-file input failure damaged the connection");
    std::cout<<"PASS multi-file input: odd fan-in, duplicate/NULL/empty bags, mixed ranges and late schema rejection\n";
}
void regression_pair_contract(cspark::DuckDBExecutor &executor,const std::filesystem::path &directory) {
    using namespace cspark;
    const Schema fields{{1,"id",{},false},{2,"x",{TypeKind::Double},true},{3,"y",{TypeKind::Double},true}};
    const auto source=directory/"regression-pair-input.parquet";
    executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%7=0 THEN NULL ELSE i%3 END::DOUBLE x,CASE WHEN i%5=0 THEN NULL ELSE i%4 END::DOUBLE y FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
    const auto zero=cast_expression(integer_expression(0),{TypeKind::Double});
    auto arguments=[&](Expression x,Expression y){
        auto padding=[&](Expression e){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{TypeKind::Double},false,0,0,{},{},0,{e,zero}});};
        return std::vector<Expression>{scalar_expression("__cspark_regr_pair",{x,y}),padding(x),padding(y)};
    };
    LocalPlan plan;plan.version=61;plan.inputs={{0,fields}};LocalPlanNode input;input.id=1;input.schema=fields;
    LocalPlanNode count;count.id=2;count.kind=LocalNodeKind::Aggregate;
    count.children={1};count.schema={{4,"n",{},false},{5,"distinct_pairs",{},false}};
    const auto pair=arguments(column(0,fields[1]),column(0,fields[2]));
    count.aggregates={{LocalAggregateKind::Count,{},false,pair},{LocalAggregateKind::Count,{},true,pair}};
    plan.nodes={input,count};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
    const auto output=directory/"regression-pair-output.parquet";
    {ParquetOutputWriter writer(executor,count.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
    const auto expected="SELECT COUNT(CASE WHEN x IS NOT NULL AND y IS NOT NULL THEN 1 END) n,COUNT(DISTINCT CASE WHEN x IS NOT NULL AND y IS NOT NULL THEN row(x,y) END) distinct_pairs FROM read_parquet("+sql_string(source.string())+")";
    const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
    require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"regression pair guard changed NULL/distinct domains");
    const auto fail=cast_expression(scalar_expression("mod",{column(0,fields[0]),integer_expression(0)}),{TypeKind::Double});
    for(bool distinct:{false,true}){
        plan.nodes[1].schema={{4,"n",{},false}};
        plan.nodes[1].aggregates={{LocalAggregateKind::Count,{},distinct,arguments(null_expression({TypeKind::Double}),fail)}};
        uint64_t delivered=0;bool rejected=false;
        try{executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){delivered+=duckdb_data_chunk_get_size(chunk);return true;});}
        catch(const std::exception &error){rejected=std::string(error.what()).find("division by zero")!=std::string::npos;}
        require(rejected && delivered==0,"NULL pair suppressed required argument error");
    }
    // Legacy multi-COUNT keeps its existing NULL short circuit. New REGR_COUNT
    // metadata carries the guard explicitly instead of changing that contract.
    plan.nodes[1].aggregates={{LocalAggregateKind::Count,{},false,{null_expression({TypeKind::Double}),fail}}};
    {ParquetOutputWriter writer(executor,plan.nodes[1].schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
    require(executor.query(actual+" WHERE n<>0").rows==0,"generic COUNT short circuit changed");
    auto &window=plan.nodes[1];window.kind=LocalNodeKind::WindowRows;window.schema=fields;window.schema.push_back({4,"n",{},false});window.sort_keys={{column(0,fields[0]),false,false}};
    window.aggregates={{LocalAggregateKind::Count,{},false,arguments(null_expression({TypeKind::Double}),fail)}};
    window.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Preceding,1,2};
    {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
    require(executor.query(actual).rows==6000 && executor.query(actual+" WHERE n<>0").rows==0,"empty frame evaluated regression pair guard");
    window.aggregates={{LocalAggregateKind::Count,{},false,{null_expression({TypeKind::Double}),fail}}};
    window.rows_frame=LocalRowsFrame{LocalWindowBoundary::CurrentRow,LocalWindowBoundary::CurrentRow,0,0};
    {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
    require(executor.query(actual).rows==6000 && executor.query(actual+" WHERE n<>0").rows==0,"generic window COUNT lost NULL short circuit");

}
void lazy_aggregate_contract(cspark::DuckDBExecutor &executor,const std::filesystem::path &directory) {
    using namespace cspark;
    const Schema fields{{1,"id",{},false},{2,"k",{},false},{3,"text_value",{TypeKind::Varchar},true}};
    const auto source=directory/"lazy-aggregate-input.parquet";
    executor.query("COPY (SELECT i::BIGINT id,(i//3)::BIGINT k,CASE WHEN i%7=0 THEN NULL ELSE repeat('wide-你好-',20)||i END text_value FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
    {
        const Schema fields{{1,"id",{TypeKind::Integer},false},{2,"instant",{TypeKind::TimestampTz},true}};
        const auto source=directory/"instant-range.parquet",output=directory/"instant-range-result.parquet";
        executor.query("COPY (SELECT i::INTEGER id,CASE WHEN i%11=0 THEN NULL WHEN i%13=0 THEN TIMESTAMPTZ 'infinity' WHEN i%17=0 THEN TIMESTAMPTZ '-infinity' ELSE (CASE WHEN i%2=0 THEN TIMESTAMPTZ '2024-11-03 01:30:00-04' ELSE TIMESTAMPTZ '2024-11-03 01:30:00-05' END)+(i%9)*INTERVAL '1 microsecond' END instant FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({source},fields);auto query=test::scan_query_fixture("instant_range",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"instant"),false,true}};window.exclusion=NativeWindowExclusion::Ties;
        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
        window.start_calendar=CalendarOffset{0,0,1,0};window.end_calendar=window.start_calendar;
        auto &block=query.native_blocks.front();block.windows={window};block.projections.push_back({"n",native_window_reference({},1,false)});
        auto output_schema=fields;output_schema.push_back({3,"n",{},false});
        write_native_query_fixture(query,"instant_range",fixed,source,output_schema,output);
        const auto table="read_parquet("+sql_string(source.string())+")",actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT a.*,1+(SELECT COUNT(*) FROM "+table+" b WHERE isfinite(a.instant) AND isfinite(b.instant) AND a.instant<>b.instant AND abs(epoch_us(a.instant)-epoch_us(b.instant))<=1) n FROM "+table+" a";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"TIMESTAMPTZ instant offsets preserve fold instants, NULL/infinity/peers across chunks");
    }
    {
        LocalPlan plan;plan.version=63;LocalPlanNode series;series.id=1;series.kind=LocalNodeKind::IntegerSeries;
        series.schema={{1,"value",{TypeKind::Integer},false},{2,"ordinality",{},false}};
        for(int64_t n:{-3000,3000,1})series.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},n,{}}));
        plan.nodes={series};plan.outputs={{0,1,true}};plan=decode_local_plan(encode_local_plan(plan));
        const auto output=directory/"integer-series.parquet";
        NativeQuery query;query.native_query_version=22;query.native_root=1;query.relational=LogicalPlan{};
        NativeQueryInput generated;generated.kind=NativeQueryInputKind::IntegerSeries;generated.alias="series";generated.schema=series.schema;
        generated.generator=NativeQueryGenerator{{TypeKind::Integer},series.expressions[0],series.expressions[1],series.expressions[2],true};
        NativeQueryBlock block;block.inputs={generated};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=series.schema;
        for(const auto &field:series.schema)block.projections.push_back({field.name,bind_column(1,"series",series.schema,field.name)});
        query.native_blocks={block};
        const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{})));
        require(fragment.sources.empty(),"integer series acquired an external source");
        const DuckDBPlan native{[fragment](duckdb::Connection &connection){return restore_native_task(connection,fragment,{});}};
        DuckDBExecutor series_executor(output.string()+".spill");
        {ParquetOutputWriter writer(series_executor,series.schema,{output});series_executor.query(native,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        require(executor.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE value<>ordinality-3001 OR ordinality<1 OR ordinality>6001").rows==0,"integer series value/ordinal identity across chunks");
        require(executor.query("SELECT * FROM read_parquet("+sql_string(output.string())+")").rows==6001,"integer series complete cross-chunk count");
        series.expressions[2]=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},0,{}});plan.nodes={series};
        uint64_t delivered=0;bool failed=false;try{executor.query(bind_local_output(plan,{},0),[&](duckdb_data_chunk chunk){delivered+=duckdb_data_chunk_get_size(chunk);return true;});}
        catch(const std::exception &error){failed=std::string(error.what()).find("interval cannot be 0")!=std::string::npos;}
        require(failed && !delivered,"zero-step series error delivered rows or was lost");
        LocalPlanNode limit;limit.id=2;limit.kind=LocalNodeKind::Limit;limit.children={1};limit.schema=series.schema;limit.limit=0;
        plan.nodes.push_back(limit);plan.outputs[0].node=2;require(executor.query(bind_local_output(plan,{},0),[](duckdb_data_chunk){return true;}).rows==0,"LIMIT 0 initialized failing integer series");
        plan.nodes={series};plan.outputs[0].node=1;plan.nodes[0].expressions[0]=null_expression({TypeKind::Integer});
        require(executor.query(bind_local_output(plan,{},0),[](duckdb_data_chunk){return true;}).rows==0,"NULL integer series argument initialized zero step");
    }
    for(unsigned unit=0;unit<3;++unit){
        LocalPlan plan;plan.version=55;plan.inputs={{0,fields}};LocalPlanNode input;input.id=1;input.schema=fields;
        LocalPlanNode window;window.id=2;window.kind=unit==2?LocalNodeKind::WindowRange:LocalNodeKind::WindowRows;window.children={1};window.schema=fields;
        const auto key=column(0,fields[unit==0?0:1]);window.sort_keys={{key,false,false}};
        const auto argument=scalar_expression("mod",{integer_expression(10000),key});
        const auto length=case_expression({comparison_expression("=",key,integer_expression(0)),integer_expression(-1),integer_expression(4)});
        const auto text=scalar_expression("substring",{column(0,fields[2]),integer_expression(1),length});
        window.aggregates={{LocalAggregateKind::Sum,argument},{LocalAggregateKind::Count,argument},{LocalAggregateKind::Min,text},{LocalAggregateKind::Max,text}};
        window.schema.push_back({4,"total",{TypeKind::Decimal,38,0},true});window.schema.push_back({5,"n",{},false});
        window.schema.push_back({6,"first_text",{TypeKind::Varchar},true});window.schema.push_back({7,"last_text",{TypeKind::Varchar},true});
        if(unit==2)window.range_frame=LocalRangeFrame{LocalWindowBoundary::Following,LocalWindowBoundary::Following,integer_expression(1),integer_expression(2)};
        else window.rows_frame=LocalRowsFrame{LocalWindowBoundary::Following,LocalWindowBoundary::Following,1,2,unit==1};
        plan.nodes={input,window};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
        const auto output=directory/"lazy-aggregate-output.parquet";
        {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto name=unit==0?"id":"k";const auto frame=unit==0?"ROWS":unit==1?"GROUPS":"RANGE";
        const std::string safe="CASE WHEN "+std::string(name)+"=0 THEN NULL ELSE 10000%"+name+" END";
        const auto expected="SELECT *,SUM("+safe+") OVER w AS total,COUNT("+safe+") OVER w AS n,MIN(SUBSTRING(text_value,1,4)) OVER w AS first_text,MAX(SUBSTRING(text_value,1,4)) OVER w AS last_text FROM read_parquet("+sql_string(source.string())+") WINDOW w AS (ORDER BY "+name+" "+frame+" BETWEEN 1 FOLLOWING AND 2 FOLLOWING)";
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"lazy aggregate selected frame/chunk/result lifetime mismatch");
        auto &empty=plan.nodes.back();const auto fail=scalar_expression("mod",{column(0,fields[0]),integer_expression(0)});
        empty.aggregates={{LocalAggregateKind::Sum,fail},{LocalAggregateKind::Count,fail},{LocalAggregateKind::Min,text},{LocalAggregateKind::Max,text}};
        empty.window_exclusion=LocalWindowExclusion::Ties;
        if(unit==2)empty.range_frame=LocalRangeFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Preceding,integer_expression(1),integer_expression(2)};
        else empty.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Preceding,1,2,unit==1};
        {ParquetOutputWriter writer(executor,empty.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        require(executor.query(actual+" WHERE total IS NOT NULL OR n<>0 OR first_text IS NOT NULL OR last_text IS NOT NULL").rows==0,"empty frame evaluated fallible aggregate argument");
        require(executor.query(actual).rows==6000,"empty lazy aggregate cardinality");
    }
    {
        LocalPlan plan;plan.version=69;plan.inputs={{0,fields}};LocalPlanNode input;input.id=1;input.schema=fields;
        LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;window.children={1};window.schema=fields;window.schema.push_back({4,"previous",{},true});window.sort_keys={{column(0,fields[0]),false,false}};
        auto value=[&](int64_t failure){return case_expression({comparison_expression("=",column(0,fields[0]),integer_expression(failure)),scalar_expression("mod",{column(0,fields[0]),integer_expression(0)}),column(0,fields[0])});};
        auto offset=*integer_expression(1);offset.type={TypeKind::Integer};
        window.window_offsets={{false,value(5500),std::make_shared<const BoundExpression>(offset),null_expression()}};
        LocalPlanNode filter;filter.id=3;filter.kind=LocalNodeKind::Filter;filter.children={2};filter.schema=window.schema;filter.predicate=comparison_expression(">=",column(0,window.schema.back()),integer_expression(4000));
        LocalPlanNode sort;sort.id=4;sort.kind=LocalNodeKind::Sort;sort.children={3};sort.schema=window.schema;sort.sort_keys=window.sort_keys;
        LocalPlanNode limit;limit.id=5;limit.kind=LocalNodeKind::Limit;limit.children={4};limit.schema=window.schema;limit.limit=100;limit.offset=50;
        plan.nodes={input,window,filter,sort,limit};plan.outputs={{0,5,true}};plan=decode_local_plan(encode_local_plan(plan));
        uint64_t rows=0;executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){auto &data=*reinterpret_cast<duckdb::DataChunk *>(chunk);
            for(duckdb::idx_t i=0;i<data.size();++i){require(data.GetValue(0,i).GetValue<int64_t>()==int64_t(4051+rows),"window output filter changed sorted prefix/offset/chunks");++rows;}return true;});
        require(rows==100,"window output filter lost demanded rows");
        plan.version=68;bool old_rejected=false;
        try{executor.query(bind_local_output(plan,{{0,{source}}},0));}catch(const std::exception &error){old_rejected=std::string(error.what()).find("v69")!=std::string::npos;}
        require(old_rejected,"old LocalPlan version admitted output-dependent window demand");plan.version=69;
        plan.nodes[1].window_offsets[0].value=value(4100);bool failed=false;
        try{executor.query(bind_local_output(plan,{{0,{source}}},0));}catch(const std::exception &error){failed=std::string(error.what()).find("zero")!=std::string::npos;}
        require(failed,"window output filter hid an error inside the scanned prefix");
    }
    // One demanded output still needs the full partition. Its argument batch
    // spans three native vectors; row LIMIT must not truncate frame input.
    const TableDefinition fixed({source},fields);auto query=test::scan_query_fixture("full_partition",fixed);
    auto &block=query.native_blocks.front();block.has_slice=true;block.limit=1;
    const auto argument=scalar_expression("mod",{integer_expression(10000),arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"id"),integer_expression(1))});
    NativeQueryWindow total;total.function="sum";total.type={TypeKind::Decimal,38,0};
    total.arguments={cast_expression(argument,total.type)};total.end=NativeWindowBoundary::UnboundedFollowing;
    auto count=total;count.function="count";count.type={};count.arguments={argument};
    block.windows={total,count};block.projections.push_back({"total",native_window_reference(total.type,1,true)});
    block.projections.push_back({"n",native_window_reference({},2,false)});
    auto output_schema=fields;output_schema.push_back({4,"total",total.type,true});output_schema.push_back({5,"n",{},false});
    const auto output=directory/"lazy-aggregate-full-partition.parquet";
    write_native_query_fixture(query,"full_partition",fixed,source,output_schema,output);
    const auto expected="SELECT SUM(10000%(id+1)) AS total,COUNT(*) AS n FROM read_parquet("+sql_string(source.string())+")";
    const auto actual="SELECT total,n FROM read_parquet("+sql_string(output.string())+")";
    require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"lazy aggregate complete input/vector batch mismatch");

}
void writer_contract(cspark::DuckDBExecutor &executor, const std::filesystem::path &directory,
    cspark::PartitionWriteMode mode = cspark::PartitionWriteMode::Immediate) {
    using namespace cspark;
    const Schema schema{{1,"k",{},true}, {2,"s",{TypeKind::Varchar},true},
        {3,"d",{TypeKind::Date},true}, {4,"n",{TypeKind::Decimal,38,2},true},
        {5,"b",{TypeKind::Boolean},true}, {6,"i",{TypeKind::Integer},true},{7,"small",{TypeKind::SmallInt},true},{8,"f",{TypeKind::Float},true},{9,"uuid",{TypeKind::Uuid},true},{10,"blob",{TypeKind::Blob},true},{11,"ts",{TypeKind::Timestamp},true},{12,"tm",{TypeKind::Time},true},{13,"tz",{TypeKind::TimestampTz},true},{14,"i8",{TypeKind::TinyInt},true},{15,"u8",{TypeKind::UTinyInt},true},{16,"u16",{TypeKind::USmallInt},true},{17,"u32",{TypeKind::UInteger},true},{18,"u64",{TypeKind::UBigInt},true},{19,"dbl",{TypeKind::Double},true}};
    const std::string source = "SELECT CASE WHEN i%11=0 THEN NULL ELSE i-3000 END::BIGINT k, "
        "CASE WHEN i%13=0 THEN NULL ELSE repeat('wide-value-',20)||i END s, "
        "(DATE '2024-02-29'+(i%31)::INTEGER) d, "
        "CASE WHEN i%17=0 THEN NULL ELSE (i-3000)::DECIMAL(38,2) END n, "
        "(i%2=0) b, i::INTEGER i, CASE WHEN i%19=0 THEN NULL ELSE i-3000 END::SMALLINT small, CASE WHEN i%23=0 THEN NULL ELSE (i-3000)/8 END::FLOAT f, CASE WHEN i%29=0 THEN NULL ELSE md5(i::VARCHAR)::UUID END uuid, CASE WHEN i%31=0 THEN NULL ELSE from_hex(lpad(hex(i),8,'0')) END blob, CASE WHEN i%37=0 THEN NULL ELSE make_timestamp((i-3000)::BIGINT) END ts, CASE WHEN i%41=0 THEN NULL ELSE '00:00:00'::TIME + i::BIGINT * INTERVAL '1 microsecond' END tm, CASE WHEN i%43=0 THEN NULL ELSE to_timestamp((i-3000)/8.0) END tz, CASE WHEN i%47=0 THEN NULL ELSE (i%256-128)::TINYINT END i8, CASE WHEN i%53=0 THEN NULL ELSE (i%256)::UTINYINT END u8, CASE WHEN i%59=0 THEN NULL ELSE (65535-i)::USMALLINT END u16, CASE WHEN i%61=0 THEN NULL ELSE (4294967295-i)::UINTEGER END u32, CASE WHEN i%67=0 THEN NULL ELSE (18446744073709551615::UBIGINT-i::UBIGINT)::UBIGINT END u64, CASE WHEN i%71=0 THEN NULL ELSE (i-3000)/8.0 END::DOUBLE dbl FROM range(6000) t(i)";
    for (size_t layout=0;layout<=schema.size();++layout) {
        const size_t count=layout==0?1:7;
        const size_t key=layout==0?0:layout-1;
        std::vector<std::filesystem::path> paths;
        for (size_t bucket=0;bucket<count;++bucket)
            paths.push_back(directory/("writer-"+std::to_string(layout)+"-"+std::to_string(bucket)+".parquet"));
        ParquetOutputWriter writer(executor,schema,paths,count==1?std::nullopt:std::optional<size_t>(key),false,false,mode);
        executor.query(source,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
        const auto outputs=writer.finish();
        uint64_t total=0;
        for (size_t bucket=0;bucket<count;++bucket) {
            const auto actual="SELECT * FROM read_parquet("+sql_string(paths[bucket].string())+")";
            const auto expected="SELECT * FROM ("+source+") source"+
                (count==1?std::string():" WHERE hash("+sql_identifier(schema[key].name)+")%"+std::to_string(count)+"="+std::to_string(bucket));
            const auto difference="SELECT * FROM (("+actual+") EXCEPT ALL ("+expected+")) "
                "UNION ALL SELECT * FROM (("+expected+") EXCEPT ALL ("+actual+"))";
            require(executor.query(difference).rows==0,"writer values/hash differ from DuckDB SQL");
            require(executor.query(actual).rows==outputs[bucket].rows &&
                std::filesystem::file_size(paths[bucket])==outputs[bucket].bytes,"writer statistics differ");
            total+=outputs[bucket].rows;
        }
        require(total==6000,"writer lost or duplicated rows across batches");
    }
    if (mode == PartitionWriteMode::Buffered) return; // Dedicated partitioned_output_types entry.
    // All main types retain native offset/frame execution and legacy wire coverage.
    const auto window_source=directory/"typed-window-input.parquet";
    executor.query("COPY ("+source+") TO "+sql_string(window_source.string())+" (FORMAT PARQUET)");
    {
        LocalPlan plan;plan.version=54;plan.inputs={{0,schema}};
        LocalPlanNode input;input.schema=schema;
        auto number=[](int64_t value){return cast_expression(integer_expression(value),{TypeKind::Integer});};
        auto id=column(0,schema[5]);
        auto bucket=case_expression({comparison_expression("<",id,number(2)),null_expression({TypeKind::Integer}),
            comparison_expression("=",id,number(2)),number(4),scalar_expression("mod",{id,number(0)})});
        LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRows;window.children={0};window.schema=schema;
        window.sort_keys={{id,false,false}};
        window.rows_frame=LocalRowsFrame{LocalWindowBoundary::Following,LocalWindowBoundary::Following,2,1};
        window.window_exclusion=LocalWindowExclusion::CurrentRow;
        window.window_values={{LocalValueWindowKind::Ntile,bucket,{}}};window.schema.push_back({100,"ntile",{TypeKind::Integer},true});
        plan.nodes={input,window};plan.outputs={{0,1,true}};plan=decode_local_plan(encode_local_plan(plan));
        const auto output=directory/"ntile-lazy.parquet";
        {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{window_source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT *,CASE WHEN i<2 THEN NULL ELSE ((i-2)//1500+1)::INTEGER END ntile FROM read_parquet("+sql_string(window_source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"NTILE prefix/total/lazy argument/chunks/frame independence");
    }
    {
        const Schema fields{{1,"id",{TypeKind::Integer},false},{2,"key",{TypeKind::Timestamp},true}};
        const auto source=directory/"calendar-range-chunks.parquet",output=directory/"calendar-range-chunks-result.parquet";
        executor.query("COPY (SELECT i::INTEGER id,CASE WHEN i%11=0 THEN NULL WHEN i%17=0 THEN 'infinity'::TIMESTAMP WHEN i%19=0 THEN '-infinity'::TIMESTAMP ELSE TIMESTAMP '2024-02-29 12:00:00.123456'+(i%7)*INTERVAL '1 day' END AS key FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({source},fields);auto query=test::scan_query_fixture("calendar_zero",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"key"),false,true}};window.exclusion=NativeWindowExclusion::Ties;
        window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;
        window.start_calendar=CalendarOffset{};window.end_calendar=CalendarOffset{};
        auto &block=query.native_blocks.front();block.windows={window};
        block.projections.push_back({"count",native_window_reference({},1,false)});
        auto output_schema=fields;output_schema.push_back({3,"count",{},false});
        write_native_query_fixture(query,"calendar_zero",fixed,source,output_schema,output);
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")",expected="SELECT *,1::BIGINT count FROM read_parquet("+sql_string(source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"calendar zero/NULL/infinite peers/EXCLUDE TIES across chunks");
    }
    for(bool huge:{false,true}){
        const Schema fields{{1,"id",{TypeKind::Integer},false},{2,"tm",{TypeKind::Time},true}};
        const auto source=directory/(std::string("time-range-")+(huge?"huge":"zero")+".parquet"),output=directory/(std::string("time-range-result-")+(huge?"huge":"zero")+".parquet");
        executor.query("COPY (SELECT i::INTEGER id,CASE WHEN i%11=0 THEN NULL WHEN i%13=0 THEN TIME '24:00:00' ELSE CAST(TIMESTAMP '1970-01-01'+(i%7)*INTERVAL '1 microsecond' AS TIME) END tm FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        LocalPlan plan;plan.version=60;plan.inputs={{0,fields}};LocalPlanNode input;input.schema=fields;
        LocalPlanNode window;window.id=1;window.kind=LocalNodeKind::WindowRange;window.children={0};window.schema=fields;window.sort_keys={{column(0,fields[1]),false,true}};
        window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({3,"n",{},false});window.window_values={{LocalValueWindowKind::Last,column(0,fields[1]),{}}};window.schema.push_back({4,"v",{TypeKind::Time},true});
        window.window_exclusion=huge?LocalWindowExclusion::NoOthers:LocalWindowExclusion::Ties;LocalRangeFrame frame;frame.start=LocalWindowBoundary::Preceding;frame.end=LocalWindowBoundary::Following;
        frame.start_calendar=CalendarOffset{-2,-10,huge?INT64_MAX:0,0};frame.end_calendar=frame.start_calendar;window.range_frame=frame;
        plan.nodes={input,window};plan.outputs={{0,1,true}};plan=decode_local_plan(encode_local_plan(plan));
        {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{source.string()},false}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto table="read_parquet("+sql_string(source.string())+")",actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected=huge?"SELECT *,CASE WHEN tm IS NULL THEN (SELECT COUNT(*) FROM "+table+" WHERE tm IS NULL) ELSE (SELECT COUNT(*) FROM "+table+" WHERE tm IS NOT NULL) END n,CASE WHEN tm IS NULL THEN NULL::TIME ELSE TIME '24:00:00' END v FROM "+table:"SELECT *,1::BIGINT n,tm AS v FROM "+table;
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"TIME RANGE month/day ignored, no wrap, exact huge offset, 24:00/NULL/peers across chunks");
    }
    for(unsigned unit=0;unit<3;++unit){
        const Schema fields{{1,"id",{TypeKind::Integer},false},{2,"key",{TypeKind::Integer},true},{3,"m",{},true}};
        const auto source=directory/("empty-count-"+std::to_string(unit)+".parquet"),output=directory/("empty-count-result-"+std::to_string(unit)+".parquet");
        executor.query("COPY (SELECT i::INTEGER id,CASE WHEN i%11=0 THEN NULL ELSE i%17 END::INTEGER AS \"key\",CASE WHEN i%13=0 THEN NULL ELSE i END::BIGINT m FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({source},fields);auto query=test::scan_query_fixture("empty_count",fixed);
        auto &block=query.native_blocks.front();auto output_schema=fields;
        const std::vector<std::string> names{"n","nm","n1"};
        for(size_t index=0;index<names.size();++index) {
            NativeQueryWindow window;window.function=index==0?"count_star":"count";window.type={};
            if(index)window.arguments={index==1?test::query_column(query,1,"m"):integer_expression(1)};
            window.frame_unit=unit==2?NativeWindowFrameUnit::Range:unit==1?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
            window.order={{test::query_column(query,1,"key"),false,true}};window.exclusion=NativeWindowExclusion::Ties;
            window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Preceding;
            if(unit==2){window.start_expression=integer_expression(1);window.end_expression=integer_expression(30);}
            else {window.start_offset=1;window.end_offset=30;}
            block.windows.push_back(std::move(window));block.projections.push_back({names[index],native_window_reference({},index+1,false)});
            output_schema.push_back({static_cast<uint32_t>(4+index),names[index],{},false});
        }
        write_native_query_fixture(query,"empty_count",fixed,source,output_schema,output);
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const std::string expected="SELECT *,"+std::string(unit==2?"CASE WHEN \"key\" IS NULL THEN 1 ELSE 0 END::BIGINT n,CASE WHEN \"key\" IS NULL AND m IS NOT NULL THEN 1 ELSE 0 END::BIGINT nm,CASE WHEN \"key\" IS NULL THEN 1 ELSE 0 END::BIGINT n1":"0::BIGINT n,0::BIGINT nm,0::BIGINT n1")+" FROM read_parquet("+sql_string(source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"crossed ROWS/GROUPS/RANGE count/NULL/peers/EXCLUDE TIES across chunks");
    }
    for(auto kind:{TypeKind::Integer,TypeKind::Float,TypeKind::Double}){
        const Schema fields{{1,"id",{TypeKind::Integer},false},{2,"key",{kind},true}};
        const auto input_path=directory/("range-peer-input-"+std::to_string(unsigned(kind))+".parquet");
        const auto output=directory/("range-peer-output-"+std::to_string(unsigned(kind))+".parquet");
        const std::string values=kind==TypeKind::Integer?"CASE WHEN i%11=0 THEN NULL ELSE i%7 END::INTEGER":"CASE WHEN i%11=0 THEN NULL WHEN i%7=0 THEN 'NaN' WHEN i%5=0 THEN 'Infinity' WHEN i%3=0 THEN '-Infinity' ELSE '1e30' END::"+std::string(kind==TypeKind::Float?"FLOAT":"DOUBLE");
        executor.query("COPY (SELECT i::INTEGER id,"+values+" AS \"key\" FROM range(6000) t(i)) TO "+sql_string(input_path.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({input_path},fields);auto query=test::scan_query_fixture("range_peer",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"key"),false,true}};
        window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;
        window.start_expression=integer_expression(kind==TypeKind::Integer?0:1);window.end_expression=window.start_expression;
        auto &block=query.native_blocks.front();block.windows={window};
        block.projections.push_back({"count",native_window_reference({},1,false)});
        auto output_schema=fields;output_schema.push_back({3,"count",{},false});
        write_native_query_fixture(query,"range_peer",fixed,input_path,output_schema,output);
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT *,COUNT(*) OVER(PARTITION BY \"key\") count FROM read_parquet("+sql_string(input_path.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"RANGE same-bound peer/NaN/infinity/rounding/chunk mismatch");
    }
    // Explicit compatibility checks are evaluated on OFFSET's skipped rows.
    // A native projection/limit swap must not silently discard their errors.
    for (const auto &name : {"__cspark_scalar_value", "__cspark_deferred_error", "__cspark_slice_bounds"}) {
        LocalPlan plan; plan.version = 68;
        LocalPlanNode values; values.id = 0; values.kind = LocalNodeKind::Values;
        values.schema = {{1, "row_id", {}, false}};
        values.expressions = {integer_expression(0), integer_expression(1)};
        auto first = comparison_expression("=", column(0, values.schema[0]), integer_expression(0));
        auto state = case_expression({first, integer_expression(2), integer_expression(1)});
        Expression guard;
        if (std::string(name) == "__cspark_scalar_value")
            guard = scalar_expression(name, {null_expression(), state});
        else if (std::string(name) == "__cspark_deferred_error")
            guard = scalar_expression(name, {null_expression(), case_expression({first, integer_expression(1), integer_expression(0)})});
        else
            guard = scalar_expression(name, {null_expression(), integer_expression(1), case_expression({first, integer_expression(-1), integer_expression(0)})});
        LocalPlanNode project; project.id = 1; project.kind = LocalNodeKind::Project;
        project.children = {0}; project.schema = {{2, "value", {}, true}}; project.expressions = {guard};
        LocalPlanNode limit; limit.id = 2; limit.kind = LocalNodeKind::Limit;
        limit.children = {1}; limit.schema = project.schema; limit.limit = 1; limit.offset = 1;
        plan.nodes = {values, project, limit}; plan.outputs = {{0, 2, true}};
        bool failed = false;
        try { executor.query(bind_local_output(plan, {}, 0)); }
        catch (const std::exception &error) {
            const auto message = std::string(error.what());
            failed = message.find(std::string(name) == "__cspark_slice_bounds" ? "OFFSET must not be negative" : "scalar subquery returned more than one row") != std::string::npos;
        }
        require(failed, "OFFSET discarded an explicit compatibility error check");
        plan.nodes[2].limit = 0;
        require(executor.query(bind_local_output(plan, {}, 0)).rows == 0, "LIMIT zero evaluated compatibility check");
    }
    for(const auto &field:schema){
        LocalPlan plan;plan.version=58;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
        LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema={{100,"value",field.type,true}};
        project.expressions={scalar_expression("__cspark_scalar_value",{column(0,field),integer_expression(1)})};plan.nodes={input,project};plan.outputs={{0,1,true}};
        const auto output=directory/("scalar-copy-"+field.name+".parquet");
        {ParquetOutputWriter writer(executor,project.schema,{output});executor.query(bind_local_output(decode_local_plan(encode_local_plan(plan)),{{0,{window_source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT "+sql_identifier(field.name)+" FROM read_parquet("+sql_string(window_source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"deferred scalar changed typed value/NULL/chunk");
        plan.nodes[1].expressions={scalar_expression("__cspark_scalar_value",{column(0,field),integer_expression(0)})};
        {ParquetOutputWriter writer(executor,project.schema,{output});executor.query(bind_local_output(plan,{{0,{window_source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        require(executor.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE value IS NOT NULL").rows==0,"empty scalar emitted a value");
        if(field.name==schema.front().name){
            for(const auto count:{int64_t(-1),int64_t(2)}){
                auto checked=scalar_expression("__cspark_scalar_value",{column(0,field),integer_expression(count)});
                plan.nodes[1].expressions={checked};bool failed=false;
                try{executor.query(bind_local_output(plan,{{0,{window_source}}},0));}catch(const std::exception &error){
                    failed=std::string(error.what()).find(count<0?"invalid scalar subquery row count":"scalar subquery returned more than one row")!=std::string::npos;
                }
                require(failed,"deferred scalar accepted invalid cardinality");
                plan.nodes[1].expressions={case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),checked,null_expression(field.type)})};
                require(executor.query(bind_local_output(plan,{{0,{window_source}}},0)).rows==6000,"unselected scalar cardinality evaluated");
            }
        }

    }
    for(const auto &field:schema){
        LocalPlan plan;plan.version=68;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
        auto checked=scalar_expression("__cspark_deferred_error",{column(0,field),integer_expression(0)});
        LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema={{100,"value",field.type,checked->nullable}};project.expressions={checked};plan.nodes={input,project};plan.outputs={{0,1,true}};
        const auto output=directory/("error-state-copy-"+field.name+".parquet");
        {ParquetOutputWriter writer(executor,project.schema,{output});executor.query(bind_local_output(decode_local_plan(encode_local_plan(plan)),{{0,{window_source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")",expected="SELECT "+sql_identifier(field.name)+" FROM read_parquet("+sql_string(window_source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"deferred error changed typed value/NULL/chunk");
        if(field.name==schema.front().name){
            for(const auto code:std::vector<int64_t>{1,2,3,4,-1,5,INT64_MAX}){
                const std::string message=code==1?"scalar subquery returned more than one row":code==2?"OFFSET must not be negative":code==3?"LIMIT must not be negative":code==4?"interval cannot be 0!":"invalid deferred error state";
                plan.version=code==4?70:68;
                auto invalid=scalar_expression("__cspark_deferred_error",{null_expression(field.type),integer_expression(code)});
                plan.nodes[1].schema[0].nullable=true;plan.nodes[1].expressions={invalid};bool failed=false;
                try{executor.query(bind_local_output(plan,{{0,{window_source}}},0));}catch(const std::exception &error){failed=std::string(error.what()).find(message)!=std::string::npos;}
                require(failed,"deferred error category lost or NULL candidate hid failure");
                plan.nodes[1].expressions={case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),invalid,null_expression(field.type)})};
                require(executor.query(bind_local_output(plan,{{0,{window_source}}},0)).rows==6000,"unselected deferred error evaluated");
                plan.nodes[1].expressions={invalid};LocalPlanNode empty;empty.id=2;empty.kind=LocalNodeKind::Filter;empty.children={0};empty.schema=schema;empty.predicate=comparison_expression("=",integer_expression(0),integer_expression(1));
                plan.nodes[1].children={2};plan.nodes.push_back(empty);require(executor.query(bind_local_output(plan,{{0,{window_source}}},0)).rows==0,"empty outer input evaluated deferred error");plan.nodes.pop_back();plan.nodes[1].children={0};
            }
        }
    }
    for(const auto &field:schema){
        LocalPlan plan;plan.version=67;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
        auto checked=scalar_expression("__cspark_slice_bounds",{column(0,field),null_expression(),integer_expression(0)});
        LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema={{100,"value",field.type,checked->nullable}};project.expressions={checked};plan.nodes={input,project};plan.outputs={{0,1,true}};
        const auto output=directory/("slice-copy-"+field.name+".parquet");
        {ParquetOutputWriter writer(executor,project.schema,{output});executor.query(bind_local_output(decode_local_plan(encode_local_plan(plan)),{{0,{window_source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")",expected="SELECT "+sql_identifier(field.name)+" FROM read_parquet("+sql_string(window_source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"slice guard changed typed value/NULL/chunk");
        if(field.name==schema.front().name){
            for(const auto bounds:std::vector<std::pair<int64_t,int64_t>>{{-1,0},{0,-1},{-1,-1}}){
                auto invalid=scalar_expression("__cspark_slice_bounds",{null_expression(field.type),integer_expression(bounds.first),integer_expression(bounds.second)});
                plan.nodes[1].schema[0].nullable=true;plan.nodes[1].expressions={invalid};bool failed=false;
                try{executor.query(bind_local_output(plan,{{0,{window_source}}},0));}catch(const std::exception &error){failed=std::string(error.what()).find(bounds.second<0?"OFFSET must not be negative":"LIMIT must not be negative")!=std::string::npos;}
                require(failed,"slice guard ignored NULL value or OFFSET error priority");
                plan.nodes[1].expressions={case_expression({comparison_expression("=",integer_expression(0),integer_expression(1)),invalid,null_expression(field.type)})};
                require(executor.query(bind_local_output(plan,{{0,{window_source}}},0)).rows==6000,"unselected slice guard evaluated");
                plan.nodes[1].expressions={invalid};LocalPlanNode empty;empty.id=2;empty.kind=LocalNodeKind::Filter;empty.children={0};empty.schema=schema;empty.predicate=comparison_expression("=",integer_expression(0),integer_expression(1));
                plan.nodes[1].children={2};plan.nodes.push_back(empty);require(executor.query(bind_local_output(plan,{{0,{window_source}}},0)).rows==0,"empty outer input evaluated slice guard");plan.nodes.pop_back();plan.nodes[1].children={0};
            }
        }
    }
    for(const auto &field:schema){
        const auto t=field.type.kind;
        if(t!=TypeKind::BigInt && t!=TypeKind::Integer && t!=TypeKind::SmallInt && t!=TypeKind::Decimal && widened_integer_type(field.type)==field.type)continue;
        const TableDefinition fixed({window_source},schema);auto query=test::scan_query_fixture("range_numeric",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        // Retain the exact common domain used by the original RANGE oracle,
        // including unsigned boundary values and the DECIMAL fractional scale.
        window.order={{cast_expression(test::query_column(query,1,field.name),{TypeKind::Decimal,38,2}),false,true}};
        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
        window.start_expression=integer_expression(3);window.end_expression=integer_expression(3);
        auto &block=query.native_blocks.front();block.windows={window};block.projections.push_back({"count",native_window_reference({},1,false)});
        auto output_schema=schema;output_schema.push_back({100,"count",{},false});
        const auto output=directory/("range-offset-"+field.name+".parquet");
        write_native_query_fixture(query,"range_numeric",fixed,window_source,output_schema,output);
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT *,COUNT(*) OVER(ORDER BY CAST("+sql_identifier(field.name)+" AS DECIMAL(38,2)) NULLS FIRST RANGE BETWEEN 3 PRECEDING AND 3 FOLLOWING) count FROM read_parquet("+sql_string(window_source.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"exact RANGE numeric type/chunk/NULL/unsigned boundary mismatch");
    }
    DuckDBExecutor typed_executor((directory/"typed-native-spill").string());
    for(const auto &field:schema){
        LocalPlan plan;plan.version=45;plan.inputs={{0,schema}};
        LocalPlanNode input;input.id=1;input.schema=schema;
        LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;
        window.children={1};window.schema=schema;
        window.sort_keys={{column(0,schema[5]),false,false}};
        auto step=[](int64_t n){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},n,{}});};
        window.window_offsets={{false,column(0,field),step(1),null_expression(field.type)},
                               {true,column(0,field),step(2),null_expression(field.type)}};
        window.schema.push_back({100,"previous",field.type,true});
        window.schema.push_back({101,"following",field.type,true});
        plan.nodes={input,window};plan.outputs={{0,2,true}};
        plan=decode_local_plan(encode_local_plan(plan));
        const auto write_native_window=[&](bool frame_values,const Schema &output_schema,const std::filesystem::path &output) {
            const TableDefinition fixed({window_source},schema);
            auto query=test::scan_query_fixture("typed_window_input",fixed);
            auto &block=query.native_blocks.front();
            const std::vector<std::string> names=frame_values?std::vector<std::string>{"first_value","last_value","nth_value"}:
                std::vector<std::string>{"lag","lead"};
            for(size_t index=0;index<names.size();++index) {
                NativeQueryWindow value;value.function=names[index];value.type=field.type;
                value.arguments={test::query_column(query,1,field.name)};
                value.order={{test::query_column(query,1,"i"),false,false}};
                value.end=NativeWindowBoundary::UnboundedFollowing;
                if(frame_values) {
                    value.start=NativeWindowBoundary::Preceding;value.end=NativeWindowBoundary::Following;
                    value.start_offset=1;value.end_offset=1;value.exclusion=NativeWindowExclusion::CurrentRow;
                    if(index==2)value.arguments.push_back(integer_expression(2));
                } else {
                    value.arguments.push_back(integer_expression(index+1));value.arguments.push_back(null_expression(field.type));
                }
                block.windows.push_back(std::move(value));
                BoundExpression reference{ExpressionKind::Scalar,field.type,true};reference.name="__cspark_native_window";reference.integer=index+1;
                block.projections.push_back({output_schema[schema.size()+index].name,std::make_shared<const BoundExpression>(reference)});
            }
            block.output_schema=output_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"typed_window_input",fixed}})));
            require(fragment.sources.size()==1,"typed window lost its single scan dependency");
            NativeFileInput binding;binding.port=fragment.sources.front().port;binding.locations={window_source.string()};
            const DuckDBPlan native_plan{[fragment,binding](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{binding});
            }};
            ParquetOutputWriter writer(typed_executor,output_schema,{output});
            typed_executor.query(native_plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
        };
        const auto output=directory/("typed-window-"+field.name+".parquet");
        write_native_window(false,window.schema,output);
        const auto scan="read_parquet("+sql_string(window_source.string())+")";
        const auto expected="SELECT *,LAG("+sql_identifier(field.name)+") OVER(ORDER BY i) previous,LEAD("+sql_identifier(field.name)+",2) OVER(ORDER BY i) AS next_value FROM "+scan;
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"v45 typed offset window roundtrip mismatch");
        plan.version=49;auto &framed=plan.nodes.back();framed.window_offsets.clear();framed.schema=schema;framed.kind=LocalNodeKind::WindowRows;
        framed.rows_frame=LocalRowsFrame{LocalWindowBoundary::Preceding,LocalWindowBoundary::Following,1,1};framed.window_exclusion=LocalWindowExclusion::CurrentRow;
        framed.window_values={{LocalValueWindowKind::First,column(0,field),{}},{LocalValueWindowKind::Last,column(0,field),{}},{LocalValueWindowKind::Nth,column(0,field),step(2)}};
        framed.schema.push_back({100,"first_value",field.type,true});framed.schema.push_back({101,"last_value",field.type,true});framed.schema.push_back({102,"nth_value",field.type,true});
        const auto value_output=directory/("typed-value-window-"+field.name+".parquet");
        // Preserve legacy v49 typed codec coverage independently of execution.
        const auto legacy_frame=encode_local_plan(plan);
        require(encode_local_plan(decode_local_plan(legacy_frame))==legacy_frame,"typed frame legacy codec changed");
        write_native_window(true,framed.schema,value_output);
        const auto value_expected="SELECT *,FIRST_VALUE("+sql_identifier(field.name)+") OVER w AS first_value,LAST_VALUE("+sql_identifier(field.name)+") OVER w AS last_value,NTH_VALUE("+sql_identifier(field.name)+",2) OVER w AS nth_value FROM "+scan+" WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)";
        const auto value_actual="SELECT * FROM read_parquet("+sql_string(value_output.string())+")";
        require(executor.query("WITH expected AS MATERIALIZED ("+value_expected+"),actual AS MATERIALIZED ("+value_actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"typed frame values/chunk mismatch");

    }
    {
        const Schema fields{{1,"p",{},false},{2,"v",{TypeKind::Varchar},true}};
        const std::string input = "SELECT (i%3)::BIGINT p,CASE WHEN i%7=0 THEN NULL ELSE 'v-'||(i%33) END v FROM range(5000) t(i)";
        std::vector<std::filesystem::path> files;
        for (unsigned i=0;i<5;++i) files.push_back(directory/("range-writer-"+std::to_string(i)+".parquet"));
        ParquetOutputWriter writer(executor,fields,files,0,false,true);
        executor.query(input,[&](duckdb_data_chunk chunk) {writer.append(chunk);return true;});
        const auto outputs = writer.finish();
        uint64_t rows = 0;
        for (unsigned i=0;i<5;++i) {
            const auto expected = "SELECT * FROM ("+input+") t WHERE p="+std::to_string(i);
            const auto actual = "SELECT * FROM read_parquet("+sql_string(files[i].string())+")";
            require(executor.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
                "(SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
                "Range splitter changed row bag, empty buckets or precomputed IDs");
            rows += outputs[i].rows;
        }
        require(rows==5000,"Range splitter lost cross-chunk rows");
        for (const auto &invalid : {"-1::BIGINT", "5::BIGINT", "NULL::BIGINT"}) {
            const auto path = directory/"invalid-range.parquet";
            bool failed = false;
            try {
                ParquetOutputWriter bad(executor,{{1,"p",{},true}},{path,directory/"invalid-range-1.parquet"},0,false,true);
                executor.query("SELECT p FROM (VALUES (0::BIGINT),("+std::string(invalid)+")) t(p)",
                    [&](duckdb_data_chunk chunk) {bad.append(chunk);return true;});
            } catch (const std::invalid_argument &) {failed=true;}
            require(failed && !std::filesystem::exists(path),"invalid Range batch wrote a partial bucket");
        }
    }
    // A file-open failure after another bucket was written must remain an error.
    bool rejected=false;
    try {
        ParquetOutputWriter writer(executor,{{1,"k",{},true}},
            {directory/"partial-writer.parquet",directory/"absent"/"failure.parquet"},0);
        executor.query("SELECT i::BIGINT k FROM range(100) t(i)",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
        writer.finish();
    } catch (const std::exception &) {rejected=true;}
    require(rejected && executor.query("SELECT 42").rows==1,"writer I/O failure damaged compute connection");
    DuckDBExecutor stopped((directory/"cancel-spill").string());
    {
        ParquetOutputWriter writer(stopped,{{1,"k",{},true}},{directory/"cancelled-writer.parquet"});
        bool cancelled=false;
        try {
            stopped.query("SELECT i::BIGINT k FROM range(5000) t(i)",[&](duckdb_data_chunk chunk){
                writer.append(chunk);stopped.request_stop();return true;
            });
        } catch (const Cancelled &) {cancelled=true;}
        require(cancelled,"writer compute cancellation ignored");
        cancelled=false;
        try {writer.finish();} catch (const Cancelled &) {cancelled=true;}
        require(cancelled,"cancelled writer finalized candidates");
    }
}

void reader_contract(const std::filesystem::path &directory) {
    using namespace cspark;
    {
        const auto payload = directory/"retired-sparse-payload";
        { std::ofstream out(payload); out.seekp(512LL*1024*1024-1); out.put('\0'); }
        std::promise<void> drained; auto ready = drained.get_future();
        NetworkServer retiring({"127.0.0.1",0},"127.0.0.1",directory/"retiring-depot");
        retiring.set_artifact_drained_handler([&](const std::string &key) {
            require(key=="held", "wrong artifact drain notification");drained.set_value();
        });
        retiring.publish("held",payload);retiring.start();
        auto stub = wire::Transport::NewStub(grpc::CreateChannel(retiring.endpoint().str(), grpc::InsecureChannelCredentials()));
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(10));
        wire::ArtifactRequest request;request.set_key("held");request.set_expected_bytes(512ULL*1024*1024);
        auto reader=stub->Download(&context,request);
        wire::ArtifactChunk chunk;
        require(reader->Read(&chunk) && !retiring.erase_artifacts("held"),"retirement ignored an in-flight reader");
        bool rejected=false;
        try { RpcClient(retiring.endpoint(),3000).download("held",512ULL*1024*1024,directory/"revoked-download"); }
        catch(const NetworkError &){rejected=true;}
        require(rejected && std::filesystem::exists(payload),"retirement admitted a new reader or lost its payload");
        context.TryCancel();
        require(!reader->Finish().ok(),"cancelled retirement stream succeeded");
        require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready && retiring.erase_artifacts("held"),
            "disconnected reader did not release artifact lease");
        std::filesystem::remove(payload);
    }
    const auto source=directory/"reader-source";
    {std::ofstream file(source);file<<"complete-block";}
    NetworkServer depot({"127.0.0.1",0},"127.0.0.1",directory/"reader-depot");
    depot.publish("block",source);depot.start();
    RemoteFile file{depot.endpoint(),"missing",std::filesystem::file_size(source),depot.endpoint(),"block",InputOrigin::ExchangeOutput};
    ShuffleReader reader;
    const auto output=directory/"reader-fallback";
    reader.fetch(7,file,output,[]{});
    require(fingerprint_local_file(output).sha256==fingerprint_local_file(source).sha256,"Reader fallback changed bytes");
    {
        const auto short_file=directory/"reader-short",long_file=directory/"reader-long";
        {std::ofstream bytes(short_file);bytes<<"short";}
        {std::ofstream bytes(long_file);bytes<<"complete-block-with-extra-bytes";}
        depot.publish("short",short_file);depot.publish("long",long_file);
        ShuffleReadBudget lengths(100,1,1);
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        const auto check=[&]{require(std::chrono::steady_clock::now()<until,"length mismatch retained a read permit");};
        for(const auto &key:{"short","long"}) {
            auto mirrored=file;mirrored.key=key;
            const auto destination=directory/(std::string("length-mirror-")+key);
            auto lease=reader.fetch(41,mirrored,destination,check,&lengths,fingerprint_local_file(source).sha256);
            require(bool(lease) && fingerprint_local_file(destination).sha256==fingerprint_local_file(source).sha256,
                "wrong-length primary did not recover from its intact mirror");
        }
        auto broken=file;broken.key="short";broken.fallback_key="long";bool length_rejected=false;
        const auto destination=directory/"both-wrong-length";
        try {reader.fetch(42,broken,destination,check,&lengths);}
        catch(const ShuffleFetchFailure &failure){length_rejected=failure.input==42;}
        require(length_rejected && !std::filesystem::exists(destination) && !std::filesystem::exists(destination.string()+".download"),
            "wrong-length replicas lost failed input identity or retained partial files");
        auto permit=lengths.reserve_read(depot.endpoint(),check);
        require(bool(permit),"wrong-length replicas retained the owner's read permit");
        const auto corrupt=directory/"reader-corrupt";
        {std::ofstream bytes(corrupt);bytes<<"corrupt!-block";}
        require(std::filesystem::file_size(corrupt)==std::filesystem::file_size(source),"corruption fixture must retain byte count");
        depot.publish("corrupt",corrupt);
        auto mirrored=file;mirrored.key="corrupt";
        const auto expected=fingerprint_local_file(source).sha256;
        ShuffleReadBudget single_owner(100,1,1);
        auto lease=reader.fetch(31,mirrored,directory/"verified-mirror",[]{},&single_owner,expected);
        require(fingerprint_local_file(directory/"verified-mirror").sha256==expected,"corrupt primary bypassed mirror verification");
        lease.reset();
        std::vector<ShuffleReadRequest> verified{{31,mirrored,directory/"verified-batch",expected}};
        unsigned successes=0;
        reader.fetch_many(verified,single_owner,[]{},[&](uint32_t input,uint64_t,bool ok){require(input==31 && ok,"mirror batch reported primary corruption as final failure");++successes;});
        require(successes==1 && fingerprint_local_file(verified[0].destination).sha256==expected,"verified batch did not recover mirror");
        mirrored.fallback_key="corrupt";bool rejected=false;
        try {reader.fetch(32,mirrored,directory/"both-corrupt",[]{},&single_owner,expected);}
        catch(const ShuffleFetchFailure &failure){rejected=failure.input==32;}
        require(rejected && !std::filesystem::exists(directory/"both-corrupt"),"corrupt copies lost identity or retained invalid input");
        auto released=single_owner.reserve_read(depot.endpoint(),[]{});
        require(bool(released),"failed corrupt mirror retained read quota");
    }
    file.fallback_key="also-missing";bool failed=false;
    try {reader.fetch(7,file,directory/"reader-missing",[]{});}
    catch (const ShuffleFetchFailure &error) {failed=error.input==7;}
    require(failed && !std::filesystem::exists(directory/"reader-missing"),"Reader lost failed input identity");
    failed=false;
    try {reader.fetch(7,file,directory/"reader-cancelled",[]{throw Cancelled();});}
    catch (const Cancelled &) {failed=true;}
    require(failed && !std::filesystem::exists(directory/"reader-cancelled"),"Reader dispatched after cancellation");
    ShuffleReadBudget budget(100, 1);
    {
        ShuffleReadBudget owners(100, 4, 1);
        const auto a = depot.endpoint(); const Endpoint b{"127.0.0.1",1};
        auto first = owners.reserve_read(a,[]{});
        std::atomic<bool> stop{false}; std::atomic<unsigned> checks{0}; std::promise<void> waiting;
        auto ready = waiting.get_future();
        auto blocked = std::async(std::launch::async,[&] {
            return owners.reserve_read(a,[&] { if (++checks == 2) waiting.set_value(); if (stop.load()) throw Cancelled(); });
        });
        struct StopWaiter {
            std::atomic<bool> &stop; std::shared_ptr<void> &first;
            ~StopWaiter() {stop = true; first.reset();}
        } stop_waiter{stop,first};
        const bool observed = ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        if (!observed) {stop = true; first.reset();}
        require(observed,"same-owner request did not wait");
        // A waiter for A must not consume the otherwise free Worker permits.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto other = owners.reserve_read(b,[&] { if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("owner waiter held global quota"); });
        stop = true;
        bool cancelled = false;try {blocked.get();} catch (const Cancelled &) {cancelled = true;}
        require(cancelled,"owner quota wait ignored cancellation");
        first.reset();
        auto reused = owners.reserve_read(a,[]{});
        require(bool(reused) && bool(other),"owner cancellation/release leaked quota");
    }
    {
        NetworkServer mirror({"127.0.0.1",0},"127.0.0.1",directory/"reader-mirror");
        mirror.publish("block",source);mirror.start();
        ShuffleReadBudget owners(100,2,1);
        RemoteFile mirrored{depot.endpoint(),"missing",std::filesystem::file_size(source),mirror.endpoint(),"block",InputOrigin::ExchangeOutput};
        auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        const auto check = [&] {if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("fallback retained wrong owner quota");};
        auto fetched = reader.fetch(21,mirrored,directory/"owner-fallback",check,&owners);
        require(bool(fetched) && fingerprint_local_file(directory/"owner-fallback").sha256 == fingerprint_local_file(source).sha256,
            "owner fallback changed payload");
        // The successful fallback holds B, so A must be available immediately.
        auto primary = owners.reserve_read(depot.endpoint(),check);
        primary.reset();fetched.reset();
        mirrored.fallback = depot.endpoint();
        deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto same_owner = reader.fetch(22,mirrored,directory/"same-owner-fallback",check,&owners);
        require(bool(same_owner),"same-owner fallback did not release primary quota");
    }
    {
        ShuffleReadBudget cleanup_budget(100);
        // This lease models the retained deduplication Entry, not a stack-local
        // permit that would disappear automatically when execution finishes.
        auto retained=cleanup_budget.reserve_staging(100,[]{});
        const auto task=directory/"staging-cleanup-retry";
        // A self-referential symlink forces ELOOP for task/inputs, including
        // under root. Whole-task removal can later remove the link itself.
        std::filesystem::create_symlink(task.filename(),task);
        require(!worker_detail::remove_staged_files(task/"inputs",retained) && bool(retained),
            "failed input cleanup prematurely released staging quota");
        std::atomic<bool> stop{false},signalled{false};std::promise<void> waiting;
        auto ready=waiting.get_future();
        auto successor=std::async(std::launch::async,[&] {
            return cleanup_budget.reserve_staging(100,[&] {
                if(!signalled.exchange(true))waiting.set_value();
                if(stop.load())throw Cancelled();
            });
        });
        struct CancelWaiter {std::atomic<bool> &stop;~CancelWaiter(){stop.store(true);}} cancel_waiter{stop};
        require(ready.wait_for(std::chrono::seconds(2))==std::future_status::ready &&
            successor.wait_for(std::chrono::milliseconds(50))==std::future_status::timeout,
            "failed cleanup did not retain its occupied staging budget");
        require(worker_detail::remove_staged_files(task,retained) && !retained &&
            !std::filesystem::exists(std::filesystem::symlink_status(task)),
            "whole-task cleanup did not remove files and release the retained lease");
        require(successor.wait_for(std::chrono::seconds(2))==std::future_status::ready,
            "successful cancellation cleanup left the next task waiting for staging quota");
        auto next_lease=successor.get();require(bool(next_lease),"successor did not acquire staging quota");
        require(worker_detail::remove_staged_files(task,retained),"repeated cleanup was not idempotent");
        next_lease.reset();
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto final_lease=cleanup_budget.reserve_staging(100,[&] {
            require(std::chrono::steady_clock::now()<until,"repeated cleanup corrupted staging accounting");
        });
    }
    bool oversized = false;
    try { budget.reserve_staging(101, []{}); } catch (const std::runtime_error &) { oversized = true; }
    require(oversized, "oversized task bypassed staging budget");
    auto staged = budget.reserve_staging(100, []{});
    bool cancelled = false;
    try { budget.reserve_staging(1, []{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "staging admission ignored cancellation");
    staged.reset();
    staged = budget.reserve_staging(100, []{});
    auto reading = budget.reserve_read([]{});
    cancelled = false;
    try { budget.reserve_read([]{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "read admission ignored cancellation");
    reading.reset();
    std::vector<ShuffleReadRequest> requests;
    file.key = "block"; file.fallback_key.clear();
    for (uint32_t i = 0; i < 6; ++i) requests.push_back({i, file, directory/("prefetch-"+std::to_string(i))});
    std::mutex completion_mutex;
    std::set<uint32_t> completed;
    reader.fetch_many(requests, budget, []{}, [&](uint32_t input, uint64_t, bool succeeded) {
        if (succeeded) { std::lock_guard<std::mutex> lock(completion_mutex); completed.insert(input); }
    });
    require(completed.size() == requests.size(), "prefetch lost a completed logical input");
    file.key = "missing";
    failed = false;
    try { reader.fetch_many({{17, file, directory/"prefetch-missing"}}, budget, []{}, [](uint32_t, uint64_t, bool){}); }
    catch (const ShuffleFetchFailure &error) { failed = error.input == 17; }
    require(failed, "prefetch lost FetchFailed input identity");
    file.key = "block";
    const auto digest = fingerprint_local_file(source).sha256;
    reader.fetch_many({{19, file, directory/"digest-good", digest}}, budget, []{}, [](uint32_t, uint64_t, bool){});
    failed = false; bool accepted = false;
    try {
        reader.fetch_many({{20, file, directory/"digest-bad", std::string(64, 'a')}}, budget, []{},
            [&](uint32_t, uint64_t, bool success) { accepted |= success; });
    } catch (const ShuffleFetchFailure &error) { failed = error.input == 20; }
    require(failed && !accepted, "broadcast digest mismatch was counted as a successful input");
    {
        BroadcastInputCache cache(directory/"broadcast-reuse", file.bytes*2);
        const ShuffleReadRequest request{21, file, {}, digest};
        std::promise<void> entered, waiting, release;
        auto entered_future = entered.get_future(); auto waiting_future = waiting.get_future();
        auto gate = release.get_future().share();
        unsigned first_checks = 0, second_checks = 0;
        auto first = std::async(std::launch::async, [&] {
            return cache.acquire("broadcast-query", request, budget, [&] {
                if (++first_checks == 2) {
                    entered.set_value();
                    if (gate.wait_for(std::chrono::seconds(5)) != std::future_status::ready) throw std::runtime_error("broadcast test gate deadline");
                }
            });
        });
        require(entered_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast leader did not enter");
        auto second = std::async(std::launch::async, [&] {
            return cache.acquire("broadcast-query", request, budget, [&] { if (++second_checks == 2) waiting.set_value(); });
        });
        require(waiting_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast follower did not wait");
        release.set_value();
        auto a = first.get(), b = second.get();
        require(a && b && a->downloaded && !b->downloaded && a->path == b->path, "concurrent broadcast inputs did not share one download");
        const auto shared = a->path;
        require(fingerprint_local_file(shared).sha256 == digest && !cache.release_query("broadcast-query"), "broadcast lease did not protect payload");
        auto other = cache.acquire("another-query", request, budget, []{});
        require(other && other->downloaded && other->path != shared, "broadcast payload crossed query isolation");
        require(!cache.acquire("full-query", request, budget, []{}), "broadcast cache exceeded byte budget");
        a.reset(); b.reset();
        require(cache.release_query("broadcast-query") && !std::filesystem::exists(shared), "broadcast query did not release payload");
        auto after_release = cache.acquire("full-query", request, budget, []{});
        require(after_release && after_release->downloaded, "broadcast release did not return capacity");
        other.reset(); after_release.reset();
        require(cache.release_query("another-query") && cache.release_query("full-query"), "broadcast leases were retained after use");
    }
    {
        BroadcastInputCache cache(directory/"range-source-reuse",file.bytes);
        auto fixed=file;fixed.origin=InputOrigin::CoordinatorSource;
        const ShuffleReadRequest request{0,fixed,{},{}};
        auto first=cache.acquire_source("range-query",request,budget,[]{});
        auto second=cache.acquire_source("range-query",request,budget,[]{});
        require(first && second && first->downloaded && !second->downloaded && first->path==second->path,
            "fixed source ranges did not reuse their complete file");
        require(!cache.acquire_source("other-query",request,budget,[]{}),"source cache exceeded its byte budget");
        require(!cache.release_query("range-query"),"source cache released an active range reader");
        first.reset();second.reset();require(cache.release_query("range-query"),"source cache failed to return capacity");
        auto other=cache.acquire_source("other-query",request,budget,[]{});
        require(other && other->downloaded,"source cache reused another query's file");
        other.reset();require(cache.release_query("other-query"),"source cache cleanup failed");
    }
    const auto large = directory/"large-transfer";
    { std::ofstream output(large); output << std::string(200000, 'x'); }
    depot.publish("large-block", large);
    {
        const auto destination = directory/"hash-cancelled-transfer";
        RemoteFile hashed = file; hashed.key = "large-block"; hashed.bytes = 200000;
        unsigned validation_checks = 0;
        bool hash_cancelled = false, success_reported = false;
        try {
            reader.fetch_many({{23, hashed, destination, fingerprint_local_file(large).sha256}}, budget, [&] {
                if (std::filesystem::exists(destination) && ++validation_checks == 4) throw Cancelled();
            }, [&](uint32_t, uint64_t, bool success) { success_reported |= success; });
        } catch (const Cancelled &) { hash_cancelled = true; }
        require(hash_cancelled && !success_reported && validation_checks == 4,
            "Shuffle checksum ignored mid-stream cancellation or reported success");
        // fetch_many has joined and unwound the successful download's lease.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto reclaimed = budget.reserve_read(depot.endpoint(), [&] {
            if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("cancelled checksum retained read quota");
        });
        require(bool(reclaimed), "cancelled checksum retained read quota");
    }
    unsigned checks = 0;
    cancelled = false;
    const auto interrupted = directory/"interrupted-transfer";
    try {
        RpcClient(depot.endpoint(), 3000).download("large-block", 200000, interrupted, [&] {
            if (++checks == 3) throw Cancelled(); // After one received chunk.
        });
    } catch (const Cancelled &) { cancelled = true; }
    require(cancelled && !std::filesystem::exists(interrupted) &&
        !std::filesystem::exists(interrupted.string()+".download"), "cancelled partial transfer leaked a file");
}

}
namespace {
class TimingReply final : public cspark::wire::Worker::CallbackService {
    cspark::NetworkServer &server_;
public:
    cspark::wire::WorkerTimings value;
    explicit TimingReply(cspark::NetworkServer &server) : server_(server) { server_.add_service(this); }
    ~TimingReply() { server_.stop(); server_.join(); }
    grpc::ServerUnaryReactor *Timings(grpc::CallbackServerContext *context,
        const cspark::wire::Empty *, cspark::wire::WorkerTimings *reply) override {
        return server_.dispatch(context,[this,reply] { *reply=value; });
    }
};
}
int main(int argc,char **argv) {
    using namespace cspark;
    namespace fs = std::filesystem;
    const auto directory = fs::temp_directory_path() / ("cspark-local-adapter-" + std::to_string(getpid()));
    try {
        setenv("CSPARK_WORKER_INTERVAL_TRACE", "1", 1);
        fs::create_directories(directory);
        const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
        DuckDBExecutor executor(instance);
        if (argc==2 && std::string(argv[1])=="--buffered-writer-only") {
            writer_contract(executor,directory,PartitionWriteMode::Buffered);
            fs::remove_all(directory);return 0;
        }
        multi_file_input_contract(directory);
        if(argc==2 && std::string(argv[1])=="--multi-file-input-only") {fs::remove_all(directory);return 0;}
        {
            LocalPlan plan;plan.version=52;
            LocalPlanNode values;values.id=1;values.kind=LocalNodeKind::Values;values.schema={{1,"value",{},false}};values.expressions={integer_expression(1)};
            LocalPlanNode projection;projection.id=2;projection.kind=LocalNodeKind::Project;projection.children={1};projection.schema={{1,"pending",{},true}};
            projection.expressions={scalar_expression("__cspark_bound_parameter",{null_expression(),integer_expression(1)})};
            plan.nodes={values,projection};plan.outputs={{0,2,true}};
            bool rejected=false;
            try { (void)executor.query(bind_local_output(plan,{},0)); }
            catch(const std::exception &error){rejected=std::string(error.what()).find("unlowered bound semantics")!=std::string::npos;}
            require(rejected,"Worker accepted unresolved frontend/master semantic binding");
        }
        {
            // Native source identities are fixed for a connection; isolate this
            // source from the unrelated native fragments exercised below.
            DuckDBExecutor executor(instance);
            const Schema schema{{1,"d",{TypeKind::Date},true},{2,"ts",{TypeKind::Timestamp},true}};
            const auto source=directory/"temporal-input.parquet",output=directory/"temporal-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE DATE '1969-12-31'+(i%31)::INTEGER END d, CASE WHEN i%17=0 THEN NULL ELSE make_timestamp((i-3000)::BIGINT) END ts FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema output_schema{{3,"midnight",{TypeKind::Timestamp},true},{4,"day",{TypeKind::Date},true}};
            const TableDefinition temporal_source({source},schema);
            auto query=test::scan_query_fixture("temporal_input",temporal_source);
            test::query_outputs(query,{{"midnight",cast_expression(test::query_column(query,1,"d"),{TypeKind::Timestamp})},
                {"day",cast_expression(test::query_column(query,1,"ts"),{TypeKind::Date})}});
            query.native_blocks.front().output_schema=output_schema;
            const auto fragment=test::fixed_task_fragment(query,{{"temporal_input",temporal_source}});
            NativeFileInput input;input.port=fragment.sources.at(0).port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            {ParquetOutputWriter writer(executor,output_schema,{output});executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT d::TIMESTAMP,ts::DATE FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"temporal CAST chunk/NULL/negative epoch mismatch");
            executor.query("COPY (SELECT DATE '500000-01-01' d,NULL::TIMESTAMP ts) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            bool rejected=false;try{executor.query(plan);}catch(const std::exception &){rejected=true;}
            require(rejected,"out-of-range DATE converted to TIMESTAMP");
        }
        {
            DuckDBExecutor values_executor(instance);
            const Schema fields{{1,"v",{},true}};const auto source=directory/"input-values.parquet",empty=directory/"input-values-empty.parquet",output=directory/"input-values-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%13=0 THEN NULL ELSE i%17 END::BIGINT v FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            executor.query("COPY (SELECT NULL::BIGINT v WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            const Schema output_schema{{2,"cell",{},true}};
            const TableDefinition values_source({source},fields);
            const auto fragment_for=[&](bool constants) {
                auto query=test::scan_query_fixture("input_values",values_source);query.native_query_version=21;
                NativeQueryInput templates;templates.kind=NativeQueryInputKind::Values;templates.alias="template";
                templates.schema={{1,"ordinal",{},false}};templates.rows={{integer_expression(0)},{integer_expression(1)}};
                auto &block=query.native_blocks.front();block.inputs.push_back(std::move(templates));
                block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
                block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",integer_expression(1),integer_expression(1))});block.join_root=3;
                // Keep a real input product even when both templates are constant.
                BoundExpression selected{ExpressionKind::Case,{},true};
                selected.children={comparison_expression("=",test::query_column(query,2,"ordinal"),integer_expression(0)),
                    constants?integer_expression(7):test::query_column(query,1,"v"),integer_expression(constants?8:7)};
                test::query_outputs(query,{{"cell",std::make_shared<const BoundExpression>(std::move(selected))}});
                block.output_schema=output_schema;
                return decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{{"input_values",values_source}})));
            };
            const auto bind_input=[](NativeTaskFragment fragment,const fs::path &file) {
                require(fragment.sources.size()==1,"input VALUES lost its single scan dependency");
                NativeFileInput input;input.port=fragment.sources.at(0).port;input.locations={file.string()};
                return DuckDBPlan{[fragment=std::move(fragment),input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
            };
            const auto plan=fragment_for(false);
            {ParquetOutputWriter writer(values_executor,output_schema,{output});values_executor.query(bind_input(plan,source),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto scan="read_parquet("+sql_string(source.string())+")";const auto expected="SELECT v FROM "+scan+" UNION ALL SELECT 7::BIGINT FROM "+scan;
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"input VALUES row expansion/NULL/duplicate/chunk mismatch");
            require(values_executor.query(bind_input(plan,empty)).rows==0,"empty input VALUES emitted literal rows");
            const auto constants=fragment_for(true);
            require(values_executor.query(bind_input(constants,source)).rows==12000,"constant VALUES ignored input cardinality");
            require(values_executor.query(bind_input(constants,empty)).rows==0,"constant VALUES ignored empty input");
        }
        {
            DuckDBExecutor values_executor(instance);
            const Schema schema{{1,"k",{},true},{2,"v",{TypeKind::Decimal,38,2},true}};
            NativeQueryInput values;values.kind=NativeQueryInputKind::Values;values.alias="v";values.schema=schema;
            for(int64_t i=0;i<4500;++i){
                values.rows.push_back({i%11==0?null_expression():integer_expression(i%17),
                    i%13==0?null_expression(schema[1].type):cast_expression(decimal_expression("123456789012345678901234567890123456.78"),schema[1].type)});
            }
            NativeQuery query;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
            NativeQueryBlock block;block.inputs={std::move(values)};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.output_schema=schema;
            for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"v",schema,field.name)});
            query.native_blocks={std::move(block)};
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{})));
            require(fragment.sources.empty(),"constant VALUES acquired an external source");
            const DuckDBPlan plan{[fragment](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{});
            }};
            const auto output=directory/"values-output.parquet";
            {ParquetOutputWriter writer(values_executor,schema,{output});values_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT CASE WHEN i%11=0 THEN NULL ELSE i%17 END::BIGINT k,CASE WHEN i%13=0 THEN NULL ELSE 123456789012345678901234567890123456.78 END::DECIMAL(38,2) v FROM range(4500) t(i)";
            require(executor.query("WITH actual AS MATERIALIZED ("+actual+"),expected AS MATERIALIZED ("+expected+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"VALUES rows/chunks/NULL/precision/duplicates mismatch");
        }

        {
            const Schema schema{{1,"v",{},true}};
            const auto source=directory/"mark-input.parquet",empty=directory/"mark-empty.parquet";
            executor.query("COPY (SELECT v::BIGINT v FROM (VALUES (1),(1),(2),(NULL)) t(v)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            executor.query("COPY (SELECT NULL::BIGINT v WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
            for(bool no_rows:{false,true})for(unsigned lhs=0;lhs<3;++lhs)for(const auto *op:{"=","<>","<","<=",">",">="}){
                const TableDefinition left_source({source},schema),right_source({no_rows?empty:source},schema);
                auto query=test::scan_query_fixture("mark_left",left_source);query.native_query_version=21;query.native_root=2;
                TableDefinition fixed_right({},schema);query.relational->relations.push_back({2,"mark_right","s",fixed_right});
                auto rhs=test::scan_query_fixture("mark_right",right_source).native_blocks.front();rhs.inputs.front().source=2;rhs.parent=2;
                auto owner=query.native_blocks.front();
                BoundExpression rhs_column{ExpressionKind::Scalar,{},true};rhs_column.name="__cspark_native_subquery_column";rhs_column.integer=1;
                owner.subqueries={{NativeQuerySubqueryKind::Any,1,comparison_expression(op,
                    lhs==0?bind_column(1,"s",schema,"v"):lhs==1?integer_expression(1):null_expression({}),
                    std::make_shared<const BoundExpression>(rhs_column))}};
                BoundExpression matched{ExpressionKind::Scalar,{TypeKind::Boolean},true};matched.name="__cspark_native_subquery";matched.integer=1;
                owner.projections.push_back({"matched",std::make_shared<const BoundExpression>(matched)});
                owner.output_schema.push_back({2,"matched",{TypeKind::Boolean},true});
                query.native_blocks={std::move(rhs),std::move(owner)};
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"mark_left",left_source},{"mark_right",right_source}})));
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources) {
                    require(input.identity=="mark_left" || input.identity=="mark_right","quantified comparison lost source identity");
                    inputs.push_back({input.port,{(input.identity=="mark_left"?source:no_rows?empty:source).string()}});
                }
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor mark_executor(instance);
                const auto output=directory/"mark-result.parquet";
                {ParquetOutputWriter writer(mark_executor,fragment.output_schema,{output});mark_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                const auto wanted="SELECT v,"+std::string(lhs==0?"v":lhs==1?"1":"NULL::BIGINT")+op+"ANY(SELECT v FROM read_parquet("+sql_string((no_rows?empty:source).string())+")) AS matched FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(executor.query("("+actual+" EXCEPT ALL ("+wanted+")) UNION ALL (("+wanted+") EXCEPT ALL "+actual+")").rows==0,"quantified comparison/NULL/empty mismatch");
            }
        }
        {
            const Schema schema{{1,"id",{},false},{2,"peer",{TypeKind::Integer},true}};
            const auto source=directory/"fraction-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%17=0 THEN NULL ELSE (i%31)::INTEGER END peer FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("fraction_rank",fixed);
            auto &block=query.native_blocks.front();auto output_schema=schema;
            const std::vector<std::string> functions{"count_star","percent_rank","cume_dist"},names{"n","p","c"};
            for(size_t index=0;index<functions.size();++index) {
                NativeQueryWindow window;window.function=functions[index];window.type=index?DataType{TypeKind::Double}:DataType{};
                window.order={{test::query_column(query,1,"peer"),true,true}};
                block.windows.push_back(window);block.projections.push_back({names[index],native_window_reference(window.type,index+1,false)});
                output_schema.push_back({static_cast<uint32_t>(3+index),names[index],window.type,false});
            }
            const auto output=directory/"fraction-output.parquet";
            write_native_query_fixture(query,"fraction_rank",fixed,source,output_schema,output);
            const auto expected="SELECT *,COUNT(*) OVER(ORDER BY peer DESC NULLS FIRST ROWS UNBOUNDED PRECEDING) n,PERCENT_RANK() OVER(ORDER BY peer DESC NULLS FIRST) p,CUME_DIST() OVER(ORDER BY peer DESC NULLS FIRST) c FROM read_parquet("+sql_string(source.string())+")";
            // Count's peer-row order is unspecified; compare the peer-invariant rankings by id.
            const auto actual="SELECT id,peer,p,c FROM read_parquet("+sql_string(output.string())+")";
            const auto wanted="SELECT id,peer,p,c FROM ("+expected+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+wanted+")) UNION ALL (("+wanted+") EXCEPT ALL "+actual+")").rows==0,"fractional peer rankings/chunk mismatch");
        }
        {
            const Schema schema{{1,"id",{},false},{2,"peer",{TypeKind::Integer},true}};
            const auto source=directory/"groups-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%17=0 THEN NULL ELSE (i%31)::INTEGER END peer FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const std::vector<std::string> exclusions{"NO OTHERS","CURRENT ROW","GROUP","TIES"};
            for(bool groups:{false,true})for(unsigned exclude=0;exclude<4;++exclude){
                const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("excluded_frame",fixed);
                NativeQueryWindow total;total.function="sum";total.type={TypeKind::Decimal,38,0};
                // Widen the BIGINT argument exactly into the existing public
                // Decimal SUM domain; retain the original input/output columns.
                total.arguments={cast_expression(test::query_column(query,1,"id"),total.type)};
                total.frame_unit=groups?NativeWindowFrameUnit::Groups:NativeWindowFrameUnit::Rows;
                total.order={{test::query_column(query,1,groups?"peer":"id"),false,true}};
                total.start=NativeWindowBoundary::Preceding;total.end=NativeWindowBoundary::Following;
                total.start_offset=1;total.end_offset=1;total.exclusion=static_cast<NativeWindowExclusion>(exclude);
                auto count=total;count.function="count_star";count.type={};count.arguments.clear();
                auto &block=query.native_blocks.front();block.windows={total,count};
                block.projections.push_back({"total",native_window_reference(total.type,1,true)});
                block.projections.push_back({"n",native_window_reference({},2,false)});
                auto output_schema=schema;output_schema.push_back({3,"total",total.type,true});output_schema.push_back({4,"n",{},false});
                const auto output=directory/"groups-output.parquet";
                write_native_query_fixture(query,"excluded_frame",fixed,source,output_schema,output);
                const auto spec=std::string("ORDER BY ")+(groups?"peer":"id")+" NULLS FIRST "+(groups?"GROUPS":"ROWS")+" BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE "+exclusions[exclude];
                const auto expected="SELECT *,SUM(id) OVER w AS total,COUNT(*) OVER w AS n FROM read_parquet("+sql_string(source.string())+") WINDOW w AS ("+spec+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"GROUPS/exclusion/chunk mismatch");
            }
        }
        {
            const Schema schema{{1,"id",{},false},{2,"den",{},false},{3,"step",{TypeKind::Integer},false}};
            const auto source=directory/"lazy-offset-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,(5999-i)::BIGINT den,(i%3)::INTEGER step FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            {
                LocalPlan lazy;lazy.version=51;lazy.inputs={{0,schema}};LocalPlanNode input;input.id=1;input.schema=schema;
                LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowAggregate;window.children={1};window.schema=schema;
                window.sort_keys={{column(0,schema[0]),false,false}};
                auto checked_divide=[](Expression denominator){return cast_expression(arithmetic_expression(ExpressionKind::Divide,integer_expression(10000),denominator),{TypeKind::Integer});};
                window.window_values={{LocalValueWindowKind::First,checked_divide(column(0,schema[1])),{}},
                    {LocalValueWindowKind::Last,checked_divide(column(0,schema[0])),{}},
                    {LocalValueWindowKind::Nth,checked_divide(column(0,schema[0])),cast_expression(arithmetic_expression(ExpressionKind::Add,column(0,schema[2]),integer_expression(2)),{TypeKind::Integer})}};
                for(uint32_t i=0;i<3;++i)window.schema.push_back({4+i,"selected"+std::to_string(i),{TypeKind::Integer},true});
                lazy.nodes={input,window};lazy.outputs={{0,2,true}};lazy=decode_local_plan(encode_local_plan(lazy));
                const auto output=directory/"lazy-frame-output.parquet";
                {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(lazy,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                const auto expected="SELECT *,CAST(10000.0/5999 AS INTEGER) AS selected0,CAST(10000.0/5999 AS INTEGER) AS selected1,CAST(10000.0/(step+1) AS INTEGER) AS selected2 FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"lazy frame values/chunk/index mismatch");
                lazy.nodes[1].kind=LocalNodeKind::WindowRows;
                lazy.nodes[1].rows_frame=LocalRowsFrame{LocalWindowBoundary::Following,LocalWindowBoundary::UnboundedFollowing,INT64_MAX,0};
                const auto empty_output=directory/"lazy-frame-empty.parquet";
                {ParquetOutputWriter writer(executor,window.schema,{empty_output});executor.query(bind_local_output(lazy,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                require(executor.query("SELECT * FROM read_parquet("+sql_string(empty_output.string())+")").rows==6000,"lazy huge frame row count");
                require(executor.query("SELECT * FROM read_parquet("+sql_string(empty_output.string())+") WHERE selected0 IS NOT NULL OR selected1 IS NOT NULL OR selected2 IS NOT NULL").rows==0,"lazy huge frame/private count mismatch");

            }
            LocalPlan plan;plan.version=50;plan.inputs={{0,schema}};LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode window;window.id=2;window.kind=LocalNodeKind::WindowRows;window.children={1};window.schema=schema;
            window.rows_frame=LocalRowsFrame{LocalWindowBoundary::Following,LocalWindowBoundary::UnboundedFollowing,INT64_MAX,0};
            window.aggregates={{LocalAggregateKind::CountStar,{}}};window.schema.push_back({4,"n",{},false});
            window.window_rankings={LocalNodeKind::WindowRowNumber};window.schema.push_back({5,"rn",{},false});window.sort_keys={{column(0,schema[0]),false,false}};
            const auto id=column(0,schema[0]),den=column(0,schema[1]);
            auto divide=[](Expression a,Expression b){return cast_expression(cast_expression(arithmetic_expression(ExpressionKind::Divide,a,b),{TypeKind::Integer}),{TypeKind::Double});};
            auto integer=[](int64_t value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{},{},value,{}});};
            const auto fallback=divide(integer_expression(100),case_expression({comparison_expression("=",id,integer_expression(0)),integer_expression(1),integer_expression(0)}));
            window.window_offsets={{true,divide(integer_expression(10000),id),integer(1),divide(integer_expression(100),id)},
                {false,divide(integer_expression(10000),den),integer(1),fallback},
                {false,divide(integer_expression(10000),id),null_expression({TypeKind::Integer}),fallback},
                {false,divide(integer_expression(10000),den),column(0,schema[2]),divide(integer_expression(100),id)}};
            for(uint32_t i=0;i<4;++i)window.schema.push_back({6+i,"shift"+std::to_string(i),{TypeKind::Double},true});
            window.window_values={{LocalValueWindowKind::First,id,{}}};window.schema.push_back({10,"frame_first",{},true});
            plan.nodes={input,window};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
            const auto output=directory/"lazy-offset-output.parquet";
            {ParquetOutputWriter writer(executor,window.schema,{output});executor.query(bind_local_output(plan,{{0,{source}}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto expected="SELECT *,0::BIGINT AS n,id+1 AS rn,CASE WHEN id=5999 THEN 0::DOUBLE ELSE CAST(10000.0/(id+1) AS INTEGER)::DOUBLE END AS shift0,CASE WHEN id=0 THEN 100.0 ELSE CAST(10000.0/(6000-id) AS INTEGER)::DOUBLE END AS shift1,NULL::DOUBLE AS shift2,CAST(10000.0/(5999-id+step) AS INTEGER)::DOUBLE AS shift3,NULL::BIGINT AS frame_first FROM read_parquet("+sql_string(source.string())+")";
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(executor.query("WITH expected AS MATERIALIZED ("+expected+"),actual AS MATERIALIZED ("+actual+") (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"lazy offset value/default/NULL/chunk/private frame columns mismatch");
        }
        {
            const Schema schema{{1,"id",{},false},{2,"v",{TypeKind::Varchar},true},{3,"step",{TypeKind::Integer},true}};
            const auto source=directory/"lag-input.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE WHEN i%7=0 THEN NULL ELSE 'text-'||i END v,CASE WHEN i=1 THEN 2 WHEN i%5=0 THEN NULL ELSE (i%5-2)::INTEGER END step FROM range(6000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("lag_input",fixed);
            auto &block=query.native_blocks.front();
            const auto value=test::query_column(query,1,"v"),step=test::query_column(query,1,"step");
            const auto fallback=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"fallback",0,{}});
            NativeQueryWindow row_number;row_number.function="row_number";row_number.type={};
            row_number.order={{test::query_column(query,1,"id"),false,false}};row_number.end=NativeWindowBoundary::UnboundedFollowing;
            auto lag=row_number;lag.function="lag";lag.type={TypeKind::Varchar};lag.arguments={value,step,fallback};
            auto lead=lag;lead.function="lead";lead.arguments={value,integer_expression(1),null_expression({TypeKind::Varchar})};
            block.windows={row_number,lag,lead};
            block.projections.push_back({"n",native_window_reference({},1,false)});
            block.projections.push_back({"previous",native_window_reference(lag.type,2,true)});
            block.projections.push_back({"next_value",native_window_reference(lead.type,3,true)});
            auto output_schema=schema;output_schema.push_back({4,"n",{},false});output_schema.push_back({5,"previous",lag.type,true});output_schema.push_back({6,"next_value",lead.type,true});
            const auto output=directory/"lag-output.parquet";
            write_native_query_fixture(query,"lag_input",fixed,source,output_schema,output);
            const auto expected="SELECT *,ROW_NUMBER() OVER(ORDER BY id) n,LAG(v,step,'fallback') OVER(ORDER BY id) previous,LEAD(v) OVER(ORDER BY id) AS next_value FROM read_parquet("+sql_string(source.string())+")";
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"LAG/LEAD dynamic offset/NULL/default/shared ranking/chunk mismatch");
            require(executor.query(actual+" WHERE id=0 AND previous IS NULL AND next_value='text-1'").rows==1,"NULL offset incorrectly selected default");
            require(executor.query(actual+" WHERE id=1 AND previous='fallback'").rows==1 && executor.query(actual+" WHERE id=5999 AND next_value IS NULL").rows==1,"partition boundary default mismatch");
        }
        {
            const Schema schema{{1,"k",{TypeKind::Integer},false},{2,"v",{TypeKind::Decimal,38,2},true},{3,"text",{TypeKind::Varchar},true}};
            LocalPlan plan;plan.version=35;LocalPlanNode empty;empty.id=1;empty.kind=LocalNodeKind::Empty;empty.schema=schema;
            plan.nodes={empty};plan.outputs={{0,1,true}};const auto file=directory/"empty-native.parquet";
            {ParquetOutputWriter writer(executor,schema,{file});executor.query(bind_local_output(plan,{},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(file.string())+")").rows==0,"native empty emitted a phantom NULL row");
            NativeQuery query;query.native_query_version=21;query.native_root=1;query.relational=LogicalPlan{};
            NativeQueryInput seed;seed.kind=NativeQueryInputKind::Values;seed.alias="empty";seed.schema=schema;
            seed.rows={{cast_expression(integer_expression(0),{TypeKind::Integer}),null_expression(schema[1].type),null_expression({TypeKind::Varchar})}};
            NativeQueryBlock block;block.inputs={seed};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;
            block.filter=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{}, {},0,{}});
            for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"empty",schema,field.name)});
            block.output_schema=schema;query.native_blocks={block};
            const auto bind_plan=[&] {
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,{})));
                require(fragment.sources.empty(),"native empty acquired an external input");
                return DuckDBPlan{[fragment](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{});
                }};
            };
            DuckDBExecutor empty_executor(instance);
            auto &aggregate=query.native_blocks.front();aggregate.aggregation=true;
            aggregate.aggregates={{"count_star",{},{}},{"sum",{TypeKind::Decimal,38,2},{bind_column(1,"empty",schema,"v")}}};
            test::query_outputs(query,{{"n",test::aggregate_reference({},1,false)},{"total",test::aggregate_reference({TypeKind::Decimal,38,2},2)}});
            aggregate.output_schema={{10,"n",{},false},{11,"total",{TypeKind::Decimal,38,2},true}};
            const auto output=directory/"empty-native-aggregate.parquet";
            {ParquetOutputWriter writer(empty_executor,aggregate.output_schema,{output});empty_executor.query(bind_plan(),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE n=0 AND total IS NULL").rows==1,"empty global aggregate lost initial row");
        }

        {
            const auto source=directory/"date-parts.parquet",output=directory/"date-parts-output.parquet";
            executor.query("COPY (SELECT d::DATE AS day FROM (VALUES ('2000-02-29'),('2015-12-31'),('2016-01-01'),('2019-12-30'),(NULL),('2000-02-29'),('0001-01-01 (BC)'),('-0001-12-31')) t(d)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"day",{TypeKind::Date},true}};LocalPlan plan;plan.version=25;plan.inputs={{1,schema}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
            std::string expected="SELECT ";
            for(const auto &name:{"year","month","day","quarter","doy","dow","isodow","week","isoyear"}){
                auto part=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},name,0,{}});
                auto value=scalar_expression("date_extract",{part,column(0,schema[0])});project.expressions.push_back(value);project.schema.push_back({uint32_t(project.schema.size()+1),name,value->type,value->nullable});
                if(expected!="SELECT ")expected+=",";auto value_sql="date_part('"+std::string(name)+"',day)";
                if(std::string(name)=="year" || std::string(name)=="isoyear")value_sql="CASE WHEN "+value_sql+"<=0 THEN "+value_sql+"-1 ELSE "+value_sql+" END";
                expected+="CAST("+value_sql+" AS INTEGER)";
            }
            auto year=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},"year",0,{}});
            for(const auto &value:{scalar_expression("date_extract",{null_expression({TypeKind::Varchar}),column(0,schema[0])}),scalar_expression("date_extract",{year,null_expression({TypeKind::Date})})}){
                project.expressions.push_back(value);project.schema.push_back({uint32_t(project.schema.size()+1),"null"+std::to_string(project.schema.size()),value->type,value->nullable});expected+=",CAST(NULL AS INTEGER)";
            }
            expected+=" FROM read_parquet("+sql_string(source.string())+")";
            plan.nodes={input,project};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
            ParquetOutputWriter writer(executor,project.schema,{output});execute_local_output(plan,{{1,{source.string()},false}},0,executor,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"native DATE field/ISO week/NULL/duplicate mismatch");
        }
        {
            const auto source=directory/"null-safe.parquet",output=directory/"null-safe-output.parquet";
            executor.query("COPY (SELECT a.v::INTEGER AS a,b.v::INTEGER AS b FROM (VALUES (NULL),(1),(2),(1)) a(v) CROSS JOIN (VALUES (NULL),(1),(2)) b(v)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"a",{TypeKind::Integer},true},{2,"b",{TypeKind::Integer},true}};
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("null_safe",fixed);
            auto distinct=scalar_expression("distinct_from",{test::query_column(query,1,"a"),test::query_column(query,1,"b")});
            test::query_outputs(query,{{"different",distinct},{"same",scalar_expression("not",{distinct})}});
            const Schema output_schema{{1,"different",{TypeKind::Boolean},false},{2,"same",{TypeKind::Boolean},false}};
            write_native_query_fixture(query,"null_safe",fixed,source,output_schema,output);
            auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            auto expected="SELECT a IS DISTINCT FROM b,a IS NOT DISTINCT FROM b FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"NULL-safe truth table/duplicates mismatch");
        }
        {
            const auto source=directory/"null-if.parquet",output=directory/"null-if-output.parquet";
            executor.query("COPY (SELECT i::INTEGER AS id,CASE WHEN i%7=0 THEN NULL ELSE i%4 END::INTEGER AS a,CASE WHEN i%5=0 THEN NULL ELSE i%3 END::BIGINT AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"id",{TypeKind::Integer},false},{2,"a",{TypeKind::Integer},true},{3,"b",{TypeKind::BigInt},true}};
            Schema output_schema;std::vector<Expression> expressions;
            auto a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            expressions={a,scalar_expression("null_if",{a,b}),a,scalar_expression("null_if",{a,a}),scalar_expression("null_if",{integer_expression(2),b})};
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);
            auto query=test::scan_query_fixture("null_if_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);query.native_blocks.front().output_schema=output_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"null_if_input",fixed}})));
            require(fragment.sources.size()==1,"NULLIF lost its single scan dependency");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor null_if_executor(instance);
            {ParquetOutputWriter writer(null_if_executor,output_schema,{output});null_if_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT a,NULLIF(a,b),a,NULLIF(a,a),NULLIF(2::BIGINT,b) FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"NULLIF mixed types/NULL/sibling validity/constant vector mismatch");
        }
        {
            const auto source=directory/"extrema.parquet",output=directory/"extrema-output.parquet";
            executor.query("COPY (SELECT i::INTEGER AS id,CASE WHEN i%7=0 THEN NULL ELSE i%4 END::INTEGER AS a,CASE WHEN i%5=0 THEN NULL ELSE i%3 END::BIGINT AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"id",{TypeKind::Integer},false},{2,"a",{TypeKind::Integer},true},{3,"b",{TypeKind::BigInt},true}};
            Schema output_schema;std::vector<Expression> expressions;
            auto a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            for(const auto &name:{"greatest","least"}){
                expressions.push_back(scalar_expression(name,{a,b}));expressions.push_back(scalar_expression(name,{a,b,integer_expression(2)}));expressions.push_back(scalar_expression(name,{null_expression({}),null_expression({})}));
            }
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("extrema_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);
            write_native_query_fixture(query,"extrema_input",fixed,source,output_schema,output);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT greatest(a,b),greatest(a,b,2),NULL::BIGINT,least(a,b),least(a,b,2),NULL::BIGINT FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"extremum NULL/constant/mixed widths/multiple chunks mismatch");
        }
        {
            const auto source=directory/"multi-count.parquet",output=directory/"multi-count-output.parquet";
            executor.query("COPY (SELECT i%3::BIGINT AS g,CASE WHEN i%7=0 THEN NULL ELSE i%5 END::BIGINT AS a,CASE WHEN i%11=0 THEN NULL ELSE 'v'||CAST(i%4 AS VARCHAR) END AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"g",{},false},{2,"a",{},true},{3,"b",{TypeKind::Varchar},true}};
            const TableDefinition fixed({source},schema);
            auto query=test::scan_query_fixture("multi_count",fixed);query.native_query_version=21;
            const auto g=test::query_column(query,1,"g"),a=test::query_column(query,1,"a"),b=test::query_column(query,1,"b");
            auto &block=query.native_blocks.front();block.aggregation=true;block.groups={g};
            block.aggregates={{"count",{}, {a,b}},{"count",{}, {a,b},true},{"count_star",{},{}},{"count",{}, {a}}};
            std::vector<BoundProjection> projections{{"g",g}};
            const std::vector<std::string> names{"n","ndv","star","single"};
            for(size_t i=0;i<names.size();++i)projections.push_back({names[i],test::aggregate_reference({},i+1,false)});
            test::query_outputs(query,projections);
            block.output_schema={{1,"g",{},false},{2,"n",{},false},{3,"ndv",{},false},{4,"star",{},false},{5,"single",{},false}};
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"multi_count",fixed}})));
            require(fragment.sources.size()==1,"multi-count lost its single scan dependency");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor count_executor(instance);
            {ParquetOutputWriter writer(count_executor,fragment.output_schema,{output});count_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT g,COUNT(*) FILTER(WHERE a IS NOT NULL AND b IS NOT NULL),COUNT(DISTINCT (a,b)) FILTER(WHERE a IS NOT NULL AND b IS NOT NULL),COUNT(*),COUNT(a) FROM read_parquet("+sql_string(source.string())+") GROUP BY g";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"multi-count NULL/duplicate/multiple chunks/independent domains mismatch");
        }
        {
            const auto source=directory/"window-multi-count.parquet";
            executor.query("COPY (SELECT i::BIGINT AS id,i%3::BIGINT AS g,CASE WHEN i%7=0 THEN NULL ELSE i%5 END::SMALLINT AS a,CASE WHEN i%11=0 THEN NULL ELSE 'v'||CAST(i%4 AS VARCHAR) END AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"id",{},false},{2,"g",{},false},{3,"a",{TypeKind::SmallInt},true},{4,"b",{TypeKind::Varchar},true}};
            for(int mode=0;mode<6;++mode){
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("window_multi_count",fixed);query.native_query_version=21;
                const auto id=test::query_column(query,1,"id"),g=test::query_column(query,1,"g"),a=test::query_column(query,1,"a"),b=test::query_column(query,1,"b");
                auto &block=query.native_blocks.front();
                const std::vector<std::string> names{"n","zero","star","single"};
                const std::vector<std::vector<Expression>> arguments{{a,b},{a,null_expression({TypeKind::Varchar})},{},{a}};
                for(size_t i=0;i<names.size();++i) {
                    NativeQueryWindow window;window.function=i==2?"count_star":"count";window.type={};window.arguments=arguments[i];window.partitions={g};
                    window.end=NativeWindowBoundary::UnboundedFollowing;
                    if(mode==1 || mode==3 || mode==4)window.order={{id,false,false}};
                    if(mode==2){window.order={{a,false,true}};window.frame_unit=NativeWindowFrameUnit::Range;}
                    if(mode==1 || mode==2)window.end=NativeWindowBoundary::CurrentRow;
                    if(mode==3){window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;window.start_offset=1;window.end_offset=1;}
                    if(mode==4){window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;window.start_offset=2;window.end_offset=3;}
                    block.windows.push_back(std::move(window));
                    BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__cspark_native_window";reference.integer=i+1;
                    block.projections.push_back({names[i],std::make_shared<const BoundExpression>(reference)});
                    block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),names[i],{},false});
                }
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"window_multi_count",fixed}})));
                require(fragment.sources.size()==1,"window multi-count lost its single scan dependency");
                NativeFileInput input;input.port=fragment.sources.front().port;input.empty=mode==5;
                if(!input.empty)input.locations={source.string()};
                const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
                DuckDBExecutor count_executor(instance);
                const auto output=directory/("window-multi-count-"+std::to_string(mode)+".parquet");
                {ParquetOutputWriter writer(count_executor,fragment.output_schema,{output});count_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                std::string spec="PARTITION BY g";
                if(mode==1)spec+=" ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
                if(mode==2)spec+=" ORDER BY a NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
                if(mode==3)spec+=" ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING";
                if(mode==4)spec+=" ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 3 FOLLOWING";
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                const auto expected="SELECT *,COUNT(CASE WHEN a IS NOT NULL AND b IS NOT NULL THEN (a,b) END) OVER("+spec+"),0::BIGINT,COUNT(*) OVER("+spec+"),COUNT(a) OVER("+spec+") FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"");
                require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"window multi-count frame/NULL/duplicate/chunk/empty mismatch");
            }
        }
        {
            const auto source=directory/"regression-means.parquet";
            executor.query("COPY (SELECT i::BIGINT id,CASE i%6 WHEN 0 THEN 1 WHEN 1 THEN 2 WHEN 2 THEN 3 WHEN 3 THEN 1 WHEN 4 THEN NULL ELSE 999 END::DOUBLE y,CASE i%6 WHEN 2 THEN 3 WHEN 4 THEN 999 WHEN 5 THEN NULL ELSE 1 END::DOUBLE x FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"id",{},false},{2,"y",{TypeKind::Double},true},{3,"x",{TypeKind::Double},true}};
            for(int mode=0;mode<6;++mode){
                const auto output=directory/("regression-means-"+std::to_string(mode)+".parquet");
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("statistics_input",fixed);query.native_query_version=21;
                auto &block=query.native_blocks.front();const bool moving=mode==3 || mode==5;block.aggregation=!moving;
                const auto left=test::query_column(query,1,"y"),right=mode==2?null_expression({TypeKind::Double}):test::query_column(query,1,"x");
                block.aggregates={{"regr_avgx",{TypeKind::Double},{left,right},mode==1},{"regr_avgy",{TypeKind::Double},{left,right},mode==1}};
                std::vector<BoundProjection> projections=moving?block.projections:std::vector<BoundProjection>{};
                if(moving) {
                    for(const auto &aggregate:block.aggregates) {
                        NativeQueryWindow window;window.function=aggregate.function;window.type=aggregate.type;window.arguments=aggregate.arguments;
                        window.order={{test::query_column(query,1,"id"),false,false}};
                        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
                        window.start_offset=1;window.end_offset=1;block.windows.push_back(std::move(window));
                    }
                    block.aggregates.clear();
                }
                const auto reference=[&](uint32_t slot)->Expression {
                    if(!moving)return test::aggregate_reference({TypeKind::Double},slot);
                    BoundExpression value{ExpressionKind::Scalar,{TypeKind::Double},true};value.name="__cspark_native_window";value.integer=slot;
                    return std::make_shared<const BoundExpression>(value);
                };
                projections.push_back({"mx",reference(1)});projections.push_back({"my",reference(2)});
                test::query_outputs(query,projections);
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"statistics_input",fixed}})));
                require(fragment.sources.size()<=1,"statistics fixture acquired an intermediate source");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources)inputs.push_back({input.port,mode>=4?std::vector<std::string>{}:std::vector<std::string>{source.string()},mode>=4});
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor statistics_executor(instance);
                ParquetOutputWriter writer(statistics_executor,fragment.output_schema,{output});statistics_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                std::string expected;
                if(mode==3 || mode==5)expected="SELECT *,AVG(CASE WHEN y IS NOT NULL AND x IS NOT NULL THEN x END) OVER w AS mx,AVG(CASE WHEN y IS NOT NULL AND x IS NOT NULL THEN y END) OVER w AS my FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"")+" WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
                else expected="SELECT AVG(x) AS mx,AVG(y) AS my FROM (SELECT "+std::string(mode==1?"DISTINCT ":"")+"x,y FROM read_parquet("+sql_string(source.string())+") WHERE x IS NOT NULL AND y IS NOT NULL"+(mode==2 || mode==4?" AND FALSE":"")+") p";
                const auto predicate="(a.mx IS NULL)<>(e.mx IS NULL) OR (a.my IS NULL)<>(e.my IS NULL) OR ABS(a.mx-e.mx)>1e-12 OR ABS(a.my-e.my)>1e-12";
                require(executor.query("SELECT 1 FROM ("+actual+") a "+std::string(mode==3 || mode==5?"JOIN (":"CROSS JOIN (")+expected+") e"+(mode==3 || mode==5?" USING(id)":"")+" WHERE "+predicate).rows==0,"regression pair mean formula/NULL/distinct/chunk/frame mismatch");
                require(executor.query(actual).rows==(mode==3?5000:mode==5?0:1),"regression means empty domain cardinality");
            }
        }
        {
            const auto source=directory/"covariance.parquet";
            executor.query("COPY (SELECT i::BIGINT AS id,CASE WHEN i%7=0 THEN NULL ELSE i%17 END::DOUBLE AS a,CASE WHEN i%11=0 THEN NULL ELSE 2*(i%17) END::DOUBLE AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"id",{},false},{2,"a",{TypeKind::Double},true},{3,"b",{TypeKind::Double},true}};
            for(int mode=0;mode<6;++mode){
                const auto output=directory/("covariance-"+std::to_string(mode)+".parquet");
                const TableDefinition fixed({source},schema);
                auto query=test::scan_query_fixture("statistics_input",fixed);query.native_query_version=21;
                auto &block=query.native_blocks.front();const bool moving=mode==3 || mode==5;block.aggregation=!moving;
                const auto left=test::query_column(query,1,"a"),right=mode==2?null_expression({TypeKind::Double}):test::query_column(query,1,"b");
                block.aggregates={{"covar_samp",{TypeKind::Double},{left,right},mode==1},{"covar_pop",{TypeKind::Double},{left,right},mode==1},
                    {"corr",{TypeKind::Double},{left,right},mode==1},{"corr",{TypeKind::Double},{left,cast_expression(integer_expression(1),{TypeKind::Double})}}};
                std::vector<BoundProjection> projections=moving?block.projections:std::vector<BoundProjection>{};
                if(moving) {
                    for(const auto &aggregate:block.aggregates) {
                        NativeQueryWindow window;window.function=aggregate.function;window.type=aggregate.type;window.arguments=aggregate.arguments;
                        window.order={{test::query_column(query,1,"id"),false,false}};
                        window.start=NativeWindowBoundary::Preceding;window.end=NativeWindowBoundary::Following;
                        window.start_offset=1;window.end_offset=1;block.windows.push_back(std::move(window));
                    }
                    block.aggregates.clear();
                }
                const auto reference=[&](uint32_t slot)->Expression {
                    if(!moving)return test::aggregate_reference({TypeKind::Double},slot);
                    BoundExpression value{ExpressionKind::Scalar,{TypeKind::Double},true};value.name="__cspark_native_window";value.integer=slot;
                    return std::make_shared<const BoundExpression>(value);
                };
                const auto nan=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"NaN",0,{}});
                // The retained contract returns NULL for undefined correlation.
                const auto correlation=[&](uint32_t slot){return scalar_expression("null_if",{reference(slot),nan});};
                projections.push_back({"samp",reference(1)});projections.push_back({"pop",reference(2)});
                projections.push_back({"corr",correlation(3)});projections.push_back({"zero_corr",correlation(4)});
                test::query_outputs(query,projections);
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"statistics_input",fixed}})));
                require(fragment.sources.size()<=1,"statistics fixture acquired an intermediate source");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources)inputs.push_back({input.port,mode>=4?std::vector<std::string>{}:std::vector<std::string>{source.string()},mode>=4});
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor statistics_executor(instance);
                ParquetOutputWriter writer(statistics_executor,fragment.output_schema,{output});statistics_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                // y=2*x: independent two-pass formula, never a covariance oracle.
                std::string valid="SELECT "+std::string(mode==1?"DISTINCT ":"")+"a,b FROM read_parquet("+sql_string(source.string())+") WHERE a IS NOT NULL AND b IS NOT NULL";
                if(mode==2 || mode==4)valid+=" AND FALSE";
                const auto formula="WITH v AS ("+valid+"), m AS (SELECT AVG(a) AS mean FROM v) SELECT SUM((a-mean)*(a-mean))*2/NULLIF(COUNT(*)-1,0) AS samp,SUM((a-mean)*(a-mean))*2/NULLIF(COUNT(*),0) AS pop,CASE WHEN COUNT(*)>1 AND SUM((a-mean)*(a-mean))>0 THEN 1::DOUBLE ELSE NULL END AS corr,NULL::DOUBLE AS zero_corr FROM v,m";
                if(mode!=3 && mode!=5){
                    require(executor.query("SELECT 1 FROM ("+actual+") a, ("+formula+") e WHERE (a.samp IS NULL)<>(e.samp IS NULL) OR (a.pop IS NULL)<>(e.pop IS NULL) OR ABS(a.samp-e.samp)>1e-9 OR ABS(a.pop-e.pop)>1e-9 OR (a.corr IS NULL)<>(e.corr IS NULL) OR ABS(a.corr-e.corr)>1e-9 OR a.zero_corr IS NOT NULL").rows==0,"covariance independent formula/NULL/empty/distinct/chunk mismatch");
                    require(executor.query(actual).rows==1,"empty covariance must retain one global row");
                }else{
                    const auto expected="SELECT *,COVAR_SAMP(a,b) OVER w AS samp,COVAR_POP(a,b) OVER w AS pop,NULLIF(CORR(a,b) OVER w,'NaN'::DOUBLE) AS corr,NULL::DOUBLE AS zero_corr FROM read_parquet("+sql_string(source.string())+")"+(mode==5?" WHERE FALSE":"")+" WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)";
                    require(executor.query("SELECT 1 FROM ("+actual+") a JOIN ("+expected+") e USING(id) WHERE (a.samp IS NULL)<>(e.samp IS NULL) OR (a.pop IS NULL)<>(e.pop IS NULL) OR ABS(a.samp-e.samp)>1e-9 OR ABS(a.pop-e.pop)>1e-9 OR (a.corr IS NULL)<>(e.corr IS NULL) OR ABS(a.corr-e.corr)>1e-9 OR a.zero_corr IS NOT NULL").rows==0 && executor.query(actual).rows==(mode==5?0:5000),"covariance moving frame/chunk/NULL mismatch");
                }
            }
        }
        {
            const auto source=directory/"concat-ws.parquet",output=directory/"concat-ws-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%5=0 THEN NULL ELSE '💠' END::VARCHAR AS sep,CASE WHEN i%3=0 THEN NULL ELSE '你好' END::VARCHAR AS a,CASE WHEN i%7=0 THEN NULL ELSE '' END::VARCHAR AS b FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"sep",{TypeKind::Varchar},true},{2,"a",{TypeKind::Varchar},true},{3,"b",{TypeKind::Varchar},true}};
            Schema output_schema;std::vector<Expression> expressions;
            auto literal=[](std::string s){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},std::move(s),0,{}});};
            auto sep=bind_column(1,"s",schema,schema[0].name),a=bind_column(1,"s",schema,schema[1].name),b=bind_column(1,"s",schema,schema[2].name);
            expressions={scalar_expression("concat_ws",{sep,a,b,literal("x")}),scalar_expression("concat_ws",{literal("|"),a,b,literal("")}),scalar_expression("concat_ws",{sep}),scalar_expression("concat_ws",{literal("|"),null_expression({TypeKind::Varchar}),null_expression({TypeKind::Varchar})})};
            for(const auto &e:expressions)output_schema.push_back({uint32_t(output_schema.size()+1),"f"+std::to_string(output_schema.size()),e->type,e->nullable});
            const TableDefinition fixed({source},schema);auto query=test::scan_query_fixture("concat_input",fixed);
            std::vector<BoundProjection> projections;
            for(size_t i=0;i<expressions.size();++i)projections.push_back({output_schema[i].name,expressions[i]});
            test::query_outputs(query,projections);
            write_native_query_fixture(query,"concat_input",fixed,source,output_schema,output);
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT concat_ws(sep,a,b,'x'),concat_ws('|',a,b,''),CASE WHEN sep IS NULL THEN NULL ELSE '' END,'' FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"CONCAT_WS separator/NULL/empty/UTF8/multiple chunks mismatch");
        }
        {
            const auto source=directory/"partition-hash-input.parquet",output=directory/"partition-hash-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%7=0 THEN NULL ELSE i%3 END::BIGINT k, CASE WHEN i%11=0 THEN NULL ELSE '你'||(i%97)::VARCHAR END s, CASE WHEN i%13=0 THEN 'NaN'::DOUBLE WHEN i%5=0 THEN '-0'::DOUBLE ELSE (i%37)::DOUBLE END d FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            Schema schema{{1,"k",{},true},{2,"s",{TypeKind::Varchar},true},{3,"d",{TypeKind::Double},true}};
            LocalPlan plan;plan.version=38;plan.inputs={{0,schema}};LocalPlanNode input;input.schema=schema;
            LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema=schema;
            for(const auto &f:schema)project.expressions.push_back(column(0,f));
            auto hash=scalar_expression("__cspark_partition_hash",project.expressions);
            project.schema.push_back({4,"h",hash->type,false});project.expressions.push_back(hash);plan.nodes={input,project};plan.outputs={{0,1,true}};
            const auto saved=decode_local_plan(encode_local_plan(plan));
            ParquetOutputWriter writer(executor,project.schema,{output});execute_local_output(saved,{{0,{source.string()},false}},0,executor,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
            const auto expected="SELECT *,CAST(hash(k,s,d) AS DECIMAL(20,0)) h FROM read_parquet("+sql_string(source.string())+")";
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"composite partition hash NULL/NaN/UTF8/chunk mismatch");
        }
        {
            const auto source=directory/"range-key-input.parquet",output=directory/"range-key-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%7=0 THEN NULL WHEN i%11=0 THEN 'NaN'::DOUBLE WHEN i%13=0 THEN 'Infinity'::DOUBLE WHEN i%17=0 THEN '-Infinity'::DOUBLE ELSE ((i%97)-48)::DOUBLE END d FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"d",{TypeKind::Double},true}};LocalPlan plan;plan.version=39;plan.inputs={{0,schema}};
            LocalPlanNode input;input.schema=schema;LocalPlanNode project;project.id=1;project.kind=LocalNodeKind::Project;project.children={0};project.schema=schema;project.expressions={column(0,schema[0])};
            auto number=[](const std::string &value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},value,0,{}});};
            auto flag=[](bool value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},value?1:0,{}});};
            for(unsigned mode=0;mode<4;++mode){auto key=scalar_expression("__cspark_range_bucket",{column(0,schema[0]),number("-Infinity"),number("NaN"),integer_expression(mode<2?2:3),flag(mode%2),flag(mode%2)});
                project.schema.push_back({mode+2,"b"+std::to_string(mode),{},false});project.expressions.push_back(key);}
            plan.nodes={input,project};plan.outputs={{0,1,true}};
            auto saved=decode_local_plan(encode_local_plan(plan));ParquetOutputWriter writer(executor,project.schema,{output});
            execute_local_output(saved,{{0,{source.string()},false}},0,executor,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
            const auto scan="read_parquet("+sql_string(output.string())+")";
            for(unsigned mode=0;mode<4;++mode){const auto name="b"+std::to_string(mode);const auto order=mode%2?"d DESC NULLS FIRST":"d ASC NULLS LAST";
                require(executor.query("SELECT * FROM (SELECT "+name+" b,lag("+name+") OVER(ORDER BY "+order+") p FROM "+scan+") WHERE p>b").rows==0,"Range buckets are not monotone across NULL/NaN/infinity");
            }
            require(executor.query("SELECT DISTINCT b0 FROM "+scan+" WHERE d IS NOT NULL").rows==2,"two Range buckets collapsed non-NULL inputs");
            std::vector<std::filesystem::path> files{directory/"range-direct-0.parquet",directory/"range-direct-1.parquet"};
            ParquetOutputWriter direct(executor,project.schema,files,1,false,true);
            executor.query("SELECT * FROM "+scan,[&](duckdb_data_chunk chunk){direct.append(chunk);return true;});const auto written=direct.finish();
            require(written.size()==2 && written[0].rows+written[1].rows==5000,"Range writer lost rows");
            for(unsigned bucket=0;bucket<2;++bucket){const auto actual="SELECT * FROM read_parquet("+sql_string(files[bucket].string())+")";const auto expected="SELECT * FROM "+scan+" WHERE b0="+std::to_string(bucket);
                require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"Range writer rehashed or duplicated a bucket");}
            for(const auto value:{"-1::BIGINT","2::BIGINT","NULL::BIGINT"}){
                bool rejected=false;try{ParquetOutputWriter bad(executor,{{1,"b",{},true}},{directory/"range-bad-0.parquet",directory/"range-bad-1.parquet"},0,false,true);
                    executor.query(std::string("SELECT ")+value+" b",[&](duckdb_data_chunk chunk){bad.append(chunk);return true;});bad.finish();
                }catch(const std::exception &){rejected=true;}require(rejected,"invalid Range bucket accepted");
            }
        }
        {
            const auto build=directory/"anti-build.parquet";
            executor.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,10),(2,7),(NULL,8),(3,90)) t(k,v)) TO "+sql_string(build.string())+" (FORMAT PARQUET)");
            for(unsigned copies:{1u,800u}){
            const auto probe=directory/("semi-anti-probe-"+std::to_string(copies)+".parquet");
            executor.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,5),(1,20),(4,6),(NULL,100)) t(k,v),range("+std::to_string(copies)+")) TO "+sql_string(probe.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"k",{},true},{2,"v",{},true}};
            for(unsigned mode=0;mode<3;++mode){
                const bool right=mode==1,semi=mode==2;
                const auto left=right?build:probe,r=right?probe:build,output=directory/(std::string(semi?"semi-residual-":right?"anti-right-":"anti-left-")+std::to_string(copies)+".parquet");
                const TableCatalog sources{{"anti_left",TableDefinition({left},schema)},{"anti_right",TableDefinition({r},schema)}};
                auto query=test::scan_query_fixture("anti_left",sources.at("anti_left"));query.native_query_version=21;query.native_root=2;
                query.relational->relations.push_back({2,"anti_right","s",TableDefinition({},schema)});
                auto owner=query.native_blocks.front();owner.inputs.front().source=right?2:1;
                auto inner=owner;inner.inputs.front().source=right?1:2;inner.parent=2;
                const auto outer=[&](const std::string &name) {
                    BoundExpression reference{ExpressionKind::Scalar,{},true};reference.name="__cspark_native_outer_ref";reference.integer=1;
                    reference.children={bind_column(1,"s",schema,name)};return std::make_shared<const BoundExpression>(reference);
                };
                inner.filter=boolean_expression(ExpressionKind::And,{
                    comparison_expression("=",outer("k"),bind_column(1,"s",schema,"k")),
                    comparison_expression(">",bind_column(1,"s",schema,"v"),outer("v"))});
                owner.subqueries={{NativeQuerySubqueryKind::Exists,1,{}}};
                BoundExpression exists{ExpressionKind::Scalar,{TypeKind::Boolean},false};exists.name="__cspark_native_subquery";exists.integer=1;
                const auto matched=std::make_shared<const BoundExpression>(exists);
                owner.filter=semi?matched:scalar_expression("not",{matched});
                query.native_blocks={std::move(inner),std::move(owner)};
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(test::fixed_task_fragment(query,sources)));
                require(fragment.sources.size()==2,"Semi/Anti residual lost a source domain");
                std::vector<NativeFileInput> inputs;
                for(const auto &input:fragment.sources) {
                    require(input.identity=="anti_left" || input.identity=="anti_right","Semi/Anti residual lost source identity");
                    const auto file=input.identity=="anti_left"?left:r;inputs.push_back({input.port,{file.string(),file.string()}});
                }
                const DuckDBPlan plan{[fragment,inputs](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,inputs);
                }};
                DuckDBExecutor anti_executor(instance);
                {ParquetOutputWriter writer(anti_executor,schema,{output});anti_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
                const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
                std::string expected=semi?"SELECT * FROM (VALUES (1::BIGINT,5::BIGINT),(1,5)) t(k,v)":"SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(1,20),(4,6),(4,6),(NULL,100),(NULL,100)) t(k,v)";
                expected="SELECT bag.* FROM ("+expected+") bag,range("+std::to_string(copies)+")";
                require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"Semi/Anti residual changed duplicate row matching");
            }
            }
        }
        {
            const auto source=directory/"repeat-input.parquet",output=directory/"repeat-output.parquet";
            executor.query("COPY (SELECT CASE WHEN i%7=0 THEN NULL WHEN i%5=0 THEN '' ELSE '😀é你好' END::VARCHAR s,CASE WHEN i%11=0 THEN NULL ELSE i%6-2 END::BIGINT n FROM range(5000) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            const Schema schema{{1,"s",{TypeKind::Varchar},true},{2,"n",{},true}};
            LocalPlan plan;plan.version=36;plan.inputs={{1,schema}};LocalPlanNode input;input.id=1;input.input_port=1;input.schema=schema;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
            auto literal=[](std::string s){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},std::move(s),0,{}});};
            project.expressions={scalar_expression("repeat",{column(0,schema[0]),column(0,schema[1])}),scalar_expression("repeat",{literal(""),integer_expression(2147483647)}),scalar_expression("repeat",{column(0,schema[0]),integer_expression(-2147483648LL)})};
            for(const auto &e:project.expressions)project.schema.push_back({uint32_t(project.schema.size()+1),"f"+std::to_string(project.schema.size()),e->type,e->nullable});
            plan.nodes={input,project};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
            // Keep the legacy payload for the oversized result/count guards below.
            // Normal dynamic/NULL/Unicode execution uses a production native fragment.
            const TableDefinition repeat_source({source},schema);
            auto repeat_query=test::scan_query_fixture("repeat_input",repeat_source);
            test::query_outputs(repeat_query,{{"f0",scalar_expression("repeat",{test::query_column(repeat_query,1,"s"),test::query_column(repeat_query,1,"n")})},
                {"f1",scalar_expression("repeat",{literal(""),integer_expression(2147483647)})},
                {"f2",scalar_expression("repeat",{test::query_column(repeat_query,1,"s"),integer_expression(-2147483648LL)})}});
            repeat_query.native_blocks.front().output_schema=project.schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(repeat_query,{{"repeat_input",repeat_source}})));
            require(fragment.sources.size()==1,"repeat lost its single scan dependency");
            NativeFileInput binding;binding.port=fragment.sources.front().port;binding.locations={source.string()};
            const DuckDBPlan native_plan{[fragment,binding](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{binding});
            }};
            DuckDBExecutor repeat_executor(instance);
            {ParquetOutputWriter writer(repeat_executor,project.schema,{output});repeat_executor.query(native_plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
            const auto expected="SELECT repeat(s,n),'',CASE WHEN s IS NULL THEN NULL ELSE '' END FROM read_parquet("+sql_string(source.string())+")";
            require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"repeat dynamic count/NULL/Unicode/duplicate/chunk mismatch");
            for(const auto count:{int64_t(2147483647),int64_t(2147483648LL)}){
                auto bad=plan;auto e=scalar_expression("repeat",{literal("你好"),integer_expression(count)});bad.nodes.back().expressions={e};bad.nodes.back().schema={{1,"v",e->type,e->nullable}};
                bool failed=false;try{execute_local_output(bad,{{1,{source.string()},false}},0,executor,[](duckdb_data_chunk){return true;});}catch(const std::exception &){failed=true;}
                require(failed,"repeat oversized result/count did not fail");
            }
        }
        regression_pair_contract(executor,directory);
        lazy_aggregate_contract(executor,directory);
        writer_contract(executor, directory);
        reader_contract(directory);
        {
            const auto source=directory/"text-functions.parquet", output=directory/"text-results.parquet";
            executor.query("COPY (SELECT s::VARCHAR s FROM (VALUES (' Aaé你好 '),(''),(NULL),('xxabxx'),(' Aaé你好 '),(' x '),('😀é')) t(s)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            Schema text_schema{{1,"s",{TypeKind::Varchar},true}};
            LocalPlan text_plan;text_plan.version=16;text_plan.inputs={{1,text_schema}};
            LocalPlanNode input;input.id=1;input.input_port=1;input.schema=text_schema;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
            auto text=column(0,text_schema[0]);
            auto literal=[](const std::string &value){return std::make_shared<const BoundExpression>(BoundExpression{
                ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},value,0,{}});};
            struct TextCase {Expression value;std::string oracle;bool compatibility;};
            auto cases=[&](Expression text) {
                std::vector<TextCase> values;
                auto add=[&](const std::string &name,std::vector<Expression> args,const std::string &oracle,bool compatibility=false) {
                    values.push_back({scalar_expression(name,std::move(args)),oracle,compatibility});
                };
                add("upper",{text},"translate(s,'abcdefghijklmnopqrstuvwxyz','ABCDEFGHIJKLMNOPQRSTUVWXYZ')",true);
                add("length",{text},"CAST(length(s) AS INTEGER)");
                add("char_length",{text},"CAST(length(s) AS INTEGER)");
                add("octet_length",{text},"CAST(strlen(s) AS INTEGER)");
                for(const auto &name:{"btrim","ltrim","rtrim"}) {
                    const std::string native=std::string(name)=="btrim"?"trim":name;
                    add(name,{text},native+"(s,' ')",true);
                    add(name,{text,literal("xé")},native+"(s,'xé')");
                }
                add("replace",{text,literal("a"),literal("你好")},"replace(s,'a','你好')");
                add("replace",{text,literal(""),literal("x")},"replace(s,'','x')");
                add("strpos",{text,literal("好")},"CAST(strpos(s,'好') AS INTEGER)");
                add("reverse",{text},"reverse(s)");
                for(const auto &name:{"left","right"})for(int n:{-10,-1,0,2,20})
                    add(name,{text,integer_expression(n)},std::string(name)+"(s,"+std::to_string(n)+")");
                return values;
            };
            // Retain the complete historical codec/version fixture; ordinary
            // execution below binds independent NativeQuery source expressions.
            for(const auto &entry:cases(text)) {
                project.expressions.push_back(entry.value);
                project.schema.push_back({uint32_t(project.schema.size()+1),"v"+std::to_string(project.schema.size()),entry.value->type,entry.value->nullable});
            }
            text_plan.nodes={input,project};text_plan.outputs={{0,2,true}};
            text_plan=decode_local_plan(encode_local_plan(text_plan));
            auto obsolete=text_plan;obsolete.version=15;bool rejected=false;
            try{validate_local_plan(obsolete);}catch(const std::exception &){rejected=true;}
            require(rejected,"text functions accepted by old protocol");
            const TableDefinition fixed({source},text_schema);
            for(bool compatibility:{false,true}) {
                auto query=test::scan_query_fixture("text_input",fixed);
                const auto values=cases(compatibility?text:test::query_column(query,1,"s"));
                std::vector<BoundProjection> projections;Schema fields;std::string oracle="SELECT ";
                for(size_t index=0;index<values.size();++index) {
                    const auto &entry=values[index];if(entry.compatibility!=compatibility)continue;
                    const auto field=project.schema[index];fields.push_back(field);
                    projections.push_back({field.name,entry.value});
                    if(oracle!="SELECT ")oracle+=",";oracle+=entry.oracle;
                }
                // Keep the source value in each bag so splitting compatibility
                // fields cannot hide correlations between different input rows.
                fields.push_back({uint32_t(project.schema.size()+1),"source_s",{TypeKind::Varchar},true});
                projections.push_back({"source_s",compatibility?text:test::query_column(query,1,"s")});oracle+=",s";
                const auto result=compatibility?directory/"text-compatibility.parquet":output;
                if(compatibility) {
                    auto legacy=text_plan;legacy.nodes.back().expressions.clear();
                    for(const auto &projection:projections)legacy.nodes.back().expressions.push_back(projection.expression);
                    legacy.nodes.back().schema=fields;
                    ParquetOutputWriter writer(executor,fields,{result});
                    executor.query(bind_local_output(legacy,{{1,{source.string()},false}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                } else {
                    test::query_outputs(query,projections);
                    write_native_query_fixture(query,"text_input",fixed,source,fields,result);
                }
                oracle+=" FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(executor.query("SELECT * FROM (("+actual+") EXCEPT ALL ("+oracle+")) UNION ALL SELECT * FROM (("+oracle+") EXCEPT ALL ("+actual+"))").rows==0,"text function values, NULL or duplicate bags differ");
            }
            text_plan.version=27;project.expressions.clear();project.schema.clear();
            // Empty-fill padding is a legacy semantic contract. Keep its codec
            // coverage together with the nonempty-fill fields before splitting execution.
            for(const auto &name:{"lpad","rpad"})for(int n:{-10,0,1,4,12})for(const auto &fill:{"","é😀"}) {
                auto value=scalar_expression(name,{text,integer_expression(n),literal(fill)});
                project.expressions.push_back(value);project.schema.push_back({uint32_t(project.schema.size()+1),"pad"+std::to_string(project.schema.size()),value->type,value->nullable});
            }
            text_plan.nodes={input,project};text_plan=decode_local_plan(encode_local_plan(text_plan));
            for(bool compatibility:{false,true}) {
                auto query=test::scan_query_fixture("padding_input",fixed);
                const auto value=compatibility?text:test::query_column(query,1,"s");
                std::vector<BoundProjection> projections;Schema fields;std::string oracle="SELECT ";
                size_t index=0;
                for(const auto &name:{"lpad","rpad"})for(int n:{-10,0,1,4,12}) {
                    const auto expression=scalar_expression(name,{value,integer_expression(n),literal(compatibility?"":"é😀")});
                    const auto field=project.schema[2*index+(compatibility?0:1)];++index;fields.push_back(field);
                    projections.push_back({field.name,expression});
                    if(oracle!="SELECT ")oracle+=",";
                    oracle+=compatibility?"left(s,"+std::to_string(std::max(0,n))+")":std::string(name)+"(s,"+std::to_string(n)+",'é😀')";
                }
                fields.push_back({uint32_t(project.schema.size()+1),"source_s",{TypeKind::Varchar},true});
                projections.push_back({"source_s",value});oracle+=",s";
                const auto result=directory/(compatibility?"padding-compatibility.parquet":"padding-output.parquet");
                if(compatibility) {
                    auto legacy=text_plan;legacy.nodes.back().expressions.clear();
                    for(const auto &projection:projections)legacy.nodes.back().expressions.push_back(projection.expression);
                    legacy.nodes.back().schema=fields;ParquetOutputWriter writer(executor,fields,{result});
                    execute_local_output(legacy,{{1,{source.string()},false}},0,executor,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                } else {
                    test::query_outputs(query,projections);
                    write_native_query_fixture(query,"padding_input",fixed,source,fields,result);
                }
                oracle+=" FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(executor.query("("+actual+" EXCEPT ALL ("+oracle+")) UNION ALL (("+oracle+") EXCEPT ALL "+actual+")").rows==0,"padding Unicode/empty fill/negative lengths mismatch");
            }
            for(const auto &name:{"length","upper","reverse","btrim"}){rejected=false;try{scalar_expression(name,{integer_expression(1)});}catch(const std::exception &){rejected=true;}require(rejected,"text function accepted numeric argument");}
        }

        {
            const auto source=directory/"math-functions.parquet",output=directory/"math-results.parquet";
            executor.query("COPY (SELECT i::BIGINT i,d::DECIMAL(38,2) d,f::DOUBLE f FROM (VALUES (9223372036854775807,12.34,1.5::DOUBLE),(-9223372036854775808,-12.34,-2.5),(9007199254740993,0.01,'NaN'),(0,NULL,'Infinity'),(NULL,NULL,NULL),(9223372036854775807,12.34,1.5)) t(i,d,f)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            Schema schema{{1,"i",{},true},{2,"d",{TypeKind::Decimal,38,2},true},{3,"f",{TypeKind::Double},true}};
            LocalPlan plan;plan.version=20;plan.inputs={{0,schema}};LocalPlanNode input;input.id=1;input.schema=schema;
            LocalPlanNode project;project.id=2;project.kind=LocalNodeKind::Project;project.children={1};
            // Preserve integral identity, the legacy SIGN return ABI and strict
            // NULL precision TRUNC and minimum-integer MOD -1 as compatibility cases.
            struct MathCase {Expression value;std::string oracle;bool compatibility;};
            auto cases=[](Expression i,Expression d,Expression f) {
                std::vector<MathCase> values;
                auto add=[&](const std::string &name,std::vector<Expression> args,const std::string &oracle,bool compatibility=false) {
                    values.push_back({scalar_expression(name,std::move(args)),oracle,compatibility});
                };
                for(auto name:{"floor","ceil","ceiling","trunc"}) {
                    add(name,{i},"i",true);
                    add(name,{d},std::string(name)+"(d)");add(name,{f},std::string(name)+"(f)");
                }
                add("sign",{i},"CAST(sign(i) AS BIGINT)",true);
                add("sign",{d},"CAST(sign(d) AS DECIMAL(38,0))",true);
                add("sign",{f},"CAST(sign(f) AS DOUBLE)",true);
                add("trunc",{d,integer_expression(-1)},"trunc(d,-1)");add("trunc",{d,integer_expression(1)},"trunc(d,1)");
                add("trunc",{d,null_expression({TypeKind::Integer})},"CAST(NULL AS DECIMAL(38,2))",true);
                add("mod",{i,integer_expression(-1)},"CASE WHEN i IS NULL THEN NULL ELSE 0::BIGINT END",true);
                add("mod",{i,integer_expression(3)},"i%3");
                add("mod",{d,cast_expression(integer_expression(2),{TypeKind::Decimal,38,2})},"d%2::DECIMAL(38,2)");
                return values;
            };
            // Keep the complete historical codec/version contract independently
            // of the source-bound NativeQuery used for ordinary execution.
            for(const auto &entry:cases(column(0,schema[0]),column(0,schema[1]),column(0,schema[2]))) {
                project.expressions.push_back(entry.value);
                project.schema.push_back({uint32_t(project.schema.size()+1),"v"+std::to_string(project.schema.size()),entry.value->type,entry.value->nullable});
            }
            plan.nodes={input,project};plan.outputs={{0,2,true}};plan=decode_local_plan(encode_local_plan(plan));
            auto old=plan;old.version=19;bool rejected=false;try{validate_local_plan(old);}catch(const std::exception &){rejected=true;}require(rejected,"math scalars accepted by old version");
            const TableDefinition fixed({source},schema);
            for(bool compatibility:{false,true}) {
                auto query=test::scan_query_fixture("math_input",fixed);
                std::vector<Expression> inputs;
                for(const auto &field:schema)inputs.push_back(compatibility?column(0,field):test::query_column(query,1,field.name));
                const auto values=cases(inputs[0],inputs[1],inputs[2]);
                std::vector<BoundProjection> projections;Schema fields;std::string oracle="SELECT ";
                for(size_t index=0;index<values.size();++index) {
                    const auto &entry=values[index];if(entry.compatibility!=compatibility)continue;
                    const auto field=project.schema[index];fields.push_back(field);projections.push_back({field.name,entry.value});
                    if(oracle!="SELECT ")oracle+=",";oracle+=entry.oracle;
                }
                // Retain input/output association when splitting the result bag.
                for(size_t index=0;index<schema.size();++index) {
                    auto field=schema[index];field.id=project.schema.size()+index+1;field.name="source_"+field.name;
                    fields.push_back(field);projections.push_back({field.name,inputs[index]});oracle+=","+schema[index].name;
                }
                const auto result=compatibility?directory/"math-compatibility.parquet":output;
                if(compatibility) {
                    auto legacy=plan;legacy.nodes.back().expressions.clear();legacy.nodes.back().schema=fields;
                    for(const auto &projection:projections)legacy.nodes.back().expressions.push_back(projection.expression);
                    ParquetOutputWriter writer(executor,fields,{result});
                    executor.query(bind_local_output(legacy,{{0,{source.string()},false}},0),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();
                } else {
                    test::query_outputs(query,projections);
                    write_native_query_fixture(query,"math_input",fixed,source,fields,result);
                }
                oracle+=" FROM read_parquet("+sql_string(source.string())+")";
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
                require(executor.query("SELECT * FROM (("+actual+") EXCEPT ALL ("+oracle+")) UNION ALL SELECT * FROM (("+oracle+") EXCEPT ALL ("+actual+"))").rows==0,"math exact integers/DECIMAL/nonfinite/NULL/duplicate mismatch");
            }
        }
        normal_shuffle_digest_contract(executor,directory);
        // Current typed Worker RPC: parallel classified sums may exceed wall
        // time, but remain bounded by the production client's four-reader limit.
        for (unsigned scenario=0;scenario<4;++scenario) {
            NetworkServer timings({"127.0.0.1",0},"127.0.0.1",directory/("timings-"+std::to_string(scenario)));
            TimingReply reply(timings);
            reply.value.set_completed_attempts(1); reply.value.set_total_ns(10);
            reply.value.set_input_fetch_ns(2); reply.value.set_task_execute_ns(8);
            reply.value.set_source_fetch_ns(scenario==1 ? 41 : 30);
            if(scenario==2)reply.value.set_publication_ns(1);
            if(scenario==3)reply.value.set_unknown_fetch_ns(11);
            timings.start();bool accepted=false;
            try { NetworkClient(timings.endpoint()).timings(); accepted=true; } catch(const std::exception &) {}
            require(accepted==(scenario==0),"parallel fetch timing bounds validation");
        }
        const auto left_file = (directory / "left.parquet").string();
        const auto right_file = (directory / "right.parquet").string();
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(2),(NULL)) t(k)) TO " + sql_string(left_file) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(3),(NULL)) t(k)) TO " + sql_string(right_file) + " (FORMAT PARQUET)");
        const Schema schema{{17, "k", {}, true}};
        {
            DuckDBExecutor range_executor(instance);
            const TableDefinition source({left_file},schema);
            auto query=test::scan_query_fixture("range_contract",source);query.native_blocks.front().output_schema=schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"range_contract",source}})));
            require(fragment.sources.size()==1,"range contract lost its single scan dependency");
            const auto port=fragment.sources.front().port;
            const auto bind_input=[&](NativeFileInput input) {
                return DuckDBPlan{[fragment,input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
            };
            NativeFileInput first{port, {left_file}, false, {ParquetReadRange{0, 2}}};
            require(range_executor.query(bind_input(first)).rows == 2, "range reads outside assigned rows");
            NativeFileInput all{port, {left_file, left_file}, false, {ParquetReadRange{0, 2}, ParquetReadRange{2, 4}}};
            require(range_executor.query(bind_input(all)).rows == 4, "range union lost duplicates or NULL rows");
            NativeFileInput mixed{port, {left_file, right_file}, false, {ParquetReadRange{0, 2}, {}}};
            require(range_executor.query(bind_input(mixed)).rows == 6, "mixed whole/range binding changed bag semantics");
        }
        {
            // Arithmetic, narrowing CAST and the final aggregate projection
            // stay in one native fragment, without intermediate files.
            const TableDefinition source({left_file},schema);
            auto query=test::scan_query_fixture("fused_contract",source);
            auto value=arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,"k"),integer_expression(1));
            value=cast_expression(value,{TypeKind::Decimal,7,2});
            const Schema result_schema{{19,"s",{TypeKind::Decimal,38,2},true}};
            auto &block=query.native_blocks.front();block.aggregation=true;
            block.aggregates={{"sum",result_schema[0].type,{value}}};
            test::query_outputs(query,{{"s",test::aggregate_reference(result_schema[0].type,1)}});
            block.output_schema=result_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"fused_contract",source}})));
            require(fragment.sources.size()==1,"fused arithmetic acquired an intermediate input");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={left_file};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor fused_executor(instance);
            std::string actual;
            fused_executor.query(plan,[&](duckdb_data_chunk chunk){
                validate_chunk(chunk,result_schema);
                actual=reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).ToString();return true;
            });
            require(actual=="7.00","fused arithmetic/CAST/SUM changed result or required temporary materialization");
        }
        LocalPlan plan; plan.inputs = {{3, schema}, {7, schema}};
        LocalPlanNode left; left.id = 10; left.input_port = 3; left.schema = schema;
        LocalPlanNode right = left; right.id = 20; right.input_port = 7;
        LocalPlanNode join; join.id = 30; join.kind = LocalNodeKind::InnerJoin;
        join.children = {10, 20}; join.schema = {{91, "joined", {}, true}};
        join.expressions = {column(0, schema[0])};
        join.predicate = comparison_expression("=", column(0, schema[0]), column(1, schema[0]));
        LocalPlanNode aggregate; aggregate.id = 40; aggregate.kind = LocalNodeKind::Aggregate;
        aggregate.children = {30}; aggregate.schema = {{92, "total", {TypeKind::Decimal, 38, 0}, true}};
        aggregate.aggregates = {{LocalAggregateKind::Sum, column(0, join.schema[0])}};
        plan.nodes = {aggregate, right, join, left}; plan.outputs = {{5, 30, true}, {9, 40, true}};
        // A NULL-only narrowing cast must keep CASE -> SUM in one native query.
        // A regular file at the temporary path makes any checked spill fail.
        {
            const auto source=directory/"null-cast-source.parquet",target=directory/"null-cast-result.parquet",blocked=directory/"no-intermediate-directory";
            executor.query("COPY (SELECT v::DECIMAL(7,2) v FROM (VALUES (1.25),(NULL),(2.50)) t(v)) TO "+sql_string(source.string())+" (FORMAT PARQUET)");
            {std::ofstream out(blocked);out<<"no temporary materialization";}
            const Schema fields{{1,"v",{TypeKind::Decimal,7,2},true}};
            const TableDefinition fixed({source},fields);
            auto query=test::scan_query_fixture("null_case_input",fixed);
            const auto value=test::query_column(query,1,"v");
            auto condition=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::IsNotNull,{TypeKind::Boolean},false,0,0,{}, {},0,{value}});
            auto selected=case_expression({condition,value,cast_expression(null_expression({TypeKind::Decimal,38,0}),fields[0].type)});
            const Schema output_schema{{3,"total",{TypeKind::Decimal,38,2},true}};
            auto &block=query.native_blocks.front();block.aggregation=true;block.aggregates={{"sum",output_schema[0].type,{selected}}};
            test::query_outputs(query,{{"total",test::aggregate_reference(output_schema[0].type,1)}});block.output_schema=output_schema;
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"null_case_input",fixed}})));
            require(fragment.sources.size()==1,"NULL CASE acquired an intermediate input");
            NativeFileInput input;input.port=fragment.sources.front().port;input.locations={source.string()};
            const DuckDBPlan plan{[fragment,input](duckdb::Connection &connection) {
                return restore_native_task(connection,fragment,{input});
            }};
            DuckDBExecutor case_executor(instance);
            {ParquetOutputWriter writer(case_executor,output_schema,{target});
            case_executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(target.string())+") WHERE total=3.75").rows==1,"NULL CASE aggregate changed result");
            require(fs::is_regular_file(blocked),"NULL CASE changed temporary sentinel");
        }
        // DuckDB may eliminate an unconsumed aggregate, but a consumed SUM
        // must still report its native DECIMAL overflow before publication.
        {
            const auto huge_file=directory/"checked-overflow.parquet";
            executor.query("COPY (SELECT 60000000000000000000000000000000000000::DECIMAL(38,0) v FROM range(2)) TO "+sql_string(huge_file.string())+" (FORMAT PARQUET)");
            const Schema huge{{1,"v",{TypeKind::Decimal,38,0},true}};
            const TableDefinition fixed({huge_file},huge);
            auto query=test::scan_query_fixture("overflow_input",fixed);
            const Schema output_schema{{2,"s",{TypeKind::Decimal,38,0},true}};
            auto &block=query.native_blocks.front();block.aggregation=true;
            block.aggregates={{"sum",output_schema[0].type,{test::query_column(query,1,"v")}}};
            test::query_outputs(query,{{"s",test::aggregate_reference(output_schema[0].type,1)}});block.output_schema=output_schema;
            block.having=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{}, {},0,{}});
            const auto set_fragment=[&](TaskSpec &task) {
                task.native_fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,{{"overflow_input",fixed}})));
                task.inputs.clear();task.input_ports.clear();
                for(const auto &input:task.native_fragment->sources) {
                    require(input.identity=="overflow_input","overflow fixture acquired an intermediate source");
                    task.input_ports.push_back({input.port,{static_cast<uint32_t>(task.inputs.size())}});
                    task.inputs.push_back({huge_file,fs::file_size(huge_file)});
                }
            };
            TaskSpec rejected;rejected.identity={"checked-overflow",0,0,0};rejected.operation=TaskOperation::LocalPlan;
            set_fragment(rejected);rejected.output_ports={{0,OutputLayout::Single,1,0,0}};
            rejected.output_directory=directory/"checked-overflow-output";
            DuckDBExecutor overflow_executor(instance);
            execute_task(rejected,&overflow_executor);
            require(fs::exists(rejected.output_directory),"eliminated aggregate did not publish empty output");
            block.having.reset();set_fragment(rejected);
            rejected.identity.query_id="consumed-overflow";
            rejected.output_directory=directory/"consumed-overflow-output";
            bool failed=false;try {execute_task(rejected,&overflow_executor);}catch(const std::exception &error){failed=std::string(error.what()).find("Overflow in SUM of DECIMAL")!=std::string::npos;}
            require(failed && !fs::exists(rejected.output_directory) && !fs::exists(rejected.output_directory.string()+".tmp"),"consumed overflow published output or leaked files");
            overflow_executor.query("SELECT 1");
        }
        const auto decoded = decode_local_plan(encode_local_plan(plan));
        {
            RemoteTask broadcast;
            broadcast.spec.identity = {"broadcast-wire", 1, 0, 0}; broadcast.spec.operation = TaskOperation::LocalPlan;
            broadcast.spec.local_plan = decoded; broadcast.spec.output_directory = directory/"wire-output";
            broadcast.spec.inputs = {{left_file, fs::file_size(left_file)}, {right_file, fs::file_size(right_file)}};
            broadcast.spec.input_ports = {{3,{0}}, {7,{1}}};
            broadcast.spec.output_ports = {{5,OutputLayout::Single,1,0,0}, {9,OutputLayout::Single,1,0,0}};
            broadcast.files = {{{"127.0.0.1",1234},"left-block",fs::file_size(left_file),{},{},InputOrigin::ExchangeOutput},
                {{"127.0.0.1",1234},"right-block",fs::file_size(right_file),{},{},InputOrigin::ExchangeOutput}};
            broadcast.broadcast_inputs = {{1,fingerprint_local_file(right_file).sha256}};
            const auto wire = encode_remote_task(broadcast);
            require(wire.find("CSPARK_REMOTE 7") == 0 && decode_remote_task(wire).broadcast_inputs == broadcast.broadcast_inputs,
                "broadcast digest contract lost in remote encoding");
            const auto rejects_wire = [&](RemoteTask bad) {
                bool rejected = false;
                try { encode_remote_task(bad); } catch (const std::exception &) { rejected = true; }
                require(rejected, "invalid broadcast contract accepted");
            };
            auto bad = broadcast; bad.broadcast_inputs = {{2,std::string(64,'a')}}; rejects_wire(bad);
            bad = broadcast; bad.files[1].origin = InputOrigin::CoordinatorSource; rejects_wire(bad);
            bad = broadcast; bad.broadcast_inputs[1] = "invalid"; rejects_wire(bad);
        }
        {
            const TableCatalog sources{{"contract_left",TableDefinition({left_file},schema)},
                {"contract_right",TableDefinition({right_file},schema)}};
            auto joined=test::join_query_fixture(sources,"contract_left","contract_right");
            const auto key=test::query_column(joined,1,"k");
            test::query_outputs(joined,{{"joined",key}});joined.native_blocks.front().output_schema=join.schema;
            const auto bind_plan=[&](const NativeQuery &query,bool empty_right=false) {
                const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                    test::fixed_task_fragment(query,sources)));
                std::vector<NativeFileInput> bindings;
                require(fragment.sources.size()==2,"Join/Union fixture lost its two source domains");
                for(const auto &source:fragment.sources) {
                    require(source.identity=="contract_left" || source.identity=="contract_right","Join/Union fixture lost source identity");
                    const bool right=source.identity=="contract_right";
                    bindings.push_back({source.port,right && empty_right?std::vector<std::string>{}:
                        std::vector<std::string>{right?right_file:left_file},right && empty_right});
                }
                return DuckDBPlan{[fragment,bindings](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,bindings);
                }};
            };
            DuckDBExecutor joined_executor(instance);
            require(joined_executor.query(bind_plan(joined)).rows == 4, "typed join duplicate/NULL bag semantics");
            auto summed=joined;auto &sum_block=summed.native_blocks.front();sum_block.aggregation=true;
            sum_block.aggregates={{"sum",aggregate.schema[0].type,{key}}};
            // Preserve native SUM's intermediate type and the old public Decimal ABI.
            BoundExpression sum_boundary{ExpressionKind::Cast,aggregate.schema[0].type,true};
            sum_boundary.children={test::aggregate_reference(aggregate.schema[0].type,1)};
            const auto sum_value=std::make_shared<const BoundExpression>(std::move(sum_boundary));
            test::query_outputs(summed,{{"total",sum_value}});sum_block.output_schema=aggregate.schema;
            std::string sum;
            joined_executor.query(bind_plan(summed), [&](duckdb_data_chunk chunk) {
                sum = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).ToString(); return true;
            });
            require(sum == "4", "typed Join then SUM");
            require(joined_executor.query(bind_plan(joined,true)).rows == 0, "typed empty join");
            bool null = false;
            joined_executor.query(bind_plan(summed,true), [&](duckdb_data_chunk chunk) {
                null = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, 0).IsNull(); return true;
            });
            require(null, "typed empty Join then SUM");
            auto projected=joined;
            const auto twice=arithmetic_expression(ExpressionKind::Add,key,key);
            test::query_outputs(projected,{{"twice",twice}});
            projected.native_blocks.front().output_schema={{93,"twice",twice->type,true}};
            int64_t total = 0;
            joined_executor.query(bind_plan(projected), [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row)
                    total += reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0, row).GetValue<int64_t>();
                return true;
            });
            require(total == 8, "typed arithmetic function binding");
            auto grouped=summed;grouped.native_blocks.front().groups={key};
            test::query_outputs(grouped,{{"joined",key},{"total",sum_value}});
            grouped.native_blocks.front().output_schema=aggregate.schema;
            grouped.native_blocks.front().output_schema.insert(grouped.native_blocks.front().output_schema.begin(),join.schema[0]);
            require(joined_executor.query(bind_plan(grouped)).rows == 1, "typed grouped aggregate");
            auto united=test::scan_query_fixture("contract_left",sources.at("contract_left"));
            united.relational->relations.push_back({2,"contract_right","s",TableDefinition({},schema)});
            auto right=united.native_blocks.front();right.inputs.front().source=2;
            NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=schema;
            united.native_blocks.front().output_schema=schema;right.output_schema=schema;
            united.native_blocks.push_back(std::move(right));united.native_blocks.push_back(std::move(combined));united.native_root=3;
            require(joined_executor.query(bind_plan(united)).rows == 8, "typed UnionAll bag semantics");
        }
        bool rejected = false;
        try { bind_local_output(decoded, {{3, {left_file}, false}, {3, {right_file}, false}}, 5); }
        catch (const std::invalid_argument &) { rejected = true; }
        require(rejected, "duplicate runtime port binding");
        TaskSpec task;
        task.identity = {"typed-task", 4, 2, 0}; task.operation = TaskOperation::LocalPlan;
        task.local_plan = decoded; task.local_plan->outputs.back().required = false;
        task.output_directory = directory / "published";
        task.inputs = {{left_file, fs::file_size(left_file)}, {right_file, fs::file_size(right_file)}};
        task.input_ports = {{3, {0}}, {7, {1}}};
        task.output_ports = {{5, OutputLayout::Hash, 3, 0, 91}};
        {
            TaskSpec writing;
            writing.identity = {"table-acceptance",0,0,0}; writing.operation = TaskOperation::LocalPlan;
            LocalPlan scan; scan.inputs = {{3,schema}};
            LocalPlanNode input; input.input_port = 3; input.schema = schema;
            scan.nodes = {input}; scan.outputs = {{0,0,true}};
            writing.local_plan = scan; writing.inputs = {{left_file,fs::file_size(left_file)}};
            writing.input_ports = {{3,{0}}}; writing.output_ports = {{0,OutputLayout::Single,1,0,0}};
            writing.table_output = TableOutput{0,schema}; writing.output_directory = directory/"table-null";
            const auto encoded = encode_task_spec(writing);
            require(encoded.find("CSPARK_TASK 4") == 0 && encode_task_spec(decode_task_spec(encoded)) == encoded,
                "table task v4 lost intent/schema");
            {
                RemoteTask remote; remote.spec = writing;
                remote.files = {{{"127.0.0.1",1234},"source",writing.inputs[0].bytes,{},{},InputOrigin::CoordinatorSource}};
                remote.publication = RemoteTableWrite{{"127.0.0.1",4321},"attempt-publication","s3://bucket/attempt.parquet"};
                const auto wire = encode_remote_task(remote);
                require(encode_remote_task(decode_remote_task(wire)) == wire,"remote table publication lost typed intent");
            }
            // Keep the LocalPlan value for the protocol/rejection assertions;
            // both execution outcomes use the production native fragment.
            auto native_writing=writing;
            const TableDefinition table_source({left_file},schema);
            auto table_query=test::scan_query_fixture("table_values_input",table_source);
            table_query.native_blocks.front().output_schema=schema;
            native_writing.local_plan.reset();
            native_writing.native_fragment=test::fixed_task_fragment(table_query,{{"table_values_input",table_source}});
            native_writing.input_ports={{native_writing.native_fragment->sources.at(0).port,{0}}};
            writing.table_output->schema[0].nullable = false;
            native_writing.table_output->schema[0].nullable=false;
            bool rejected_null = false;
            try { DuckDBExecutor table_connection(instance);execute_task(native_writing,&table_connection); } catch (const std::runtime_error &error) {
                rejected_null = std::string(error.what()).find("NULL violates task schema contract") != std::string::npos;
            }
            require(rejected_null && !fs::exists(writing.output_directory) && !fs::exists(writing.output_directory.string()+".tmp"),
                "table NOT NULL constraint published candidates or leaked files");
            writing.table_output->schema[0].nullable = true; writing.output_directory = directory/"table-values";
            native_writing.table_output->schema[0].nullable=true;
            native_writing.output_directory=writing.output_directory;
            {
                DuckDBExecutor table_connection(instance);
                execute_task(native_writing,&table_connection);
            }
            auto result = accept_result(native_writing);
            require(result.table_output && result.outputs[0].rows == 4 &&
                encode_result_manifest(result).find("CSPARK_RESULT 3") == 0,"table result lost purpose");
            auto changed = result; changed.table_output = false; bool mismatch = false;
            try { validate_result_layout(writing,changed); } catch (const std::exception &) { mismatch = true; }
            require(mismatch,"ordinary data manifest accepted for table output");
            writing.table_output->schema[0].id = 99; mismatch = false;
            try { validate_task_spec(writing); } catch (const std::exception &) { mismatch = true; }
            require(mismatch,"table target ID differs from fragment output");
        }
        auto wire = encode_task_spec(task);
        require(encode_task_spec(decode_task_spec(wire)) == wire, "typed task codec roundtrip");
        auto invalid_task = task; invalid_task.input_ports[1].inputs = {0}; rejected = false;
        try { validate_task_spec(invalid_task); } catch (const std::exception &) { rejected = true; }
        require(rejected, "overlapping task input ports accepted");
        invalid_task = task; invalid_task.local_plan->outputs.back().required = true; rejected = false;
        try { validate_task_spec(invalid_task); } catch (const std::exception &) { rejected = true; }
        require(rejected, "missing required output contract accepted");
        invalid_task.local_plan->outputs.back().required = false;
        validate_task_spec(invalid_task); // An unrequested optional root may be omitted.
        auto retired = task; retired.local_plan = decoded;
        retired.output_ports.push_back({9,OutputLayout::Hash,5,0,92});
        const auto historical = encode_task_spec(retired);
        require(encode_task_spec(decode_task_spec(historical))==historical,"historical multi-output Task lost decoding");
        rejected=false;
        try {execute_task(retired,&executor);}catch(const std::invalid_argument &){rejected=true;}
        require(rejected && !fs::exists(retired.output_directory),"retired multi-output Task reached execution");
        // Historical encoding and rejection tests retain task's LocalPlan.
        // Direct execution and packing share this native request and Manifest.
        auto execution_task=task;
        const TableCatalog direct_inputs{{"direct_left",TableDefinition({left_file},schema)},
            {"direct_right",TableDefinition({right_file},schema)}};
        auto direct_query=test::join_query_fixture(direct_inputs,"direct_left","direct_right");
        test::query_outputs(direct_query,{{"joined",test::query_column(direct_query,1,"k")}});
        execution_task.local_plan.reset();
        execution_task.native_fragment=test::fixed_task_fragment(direct_query,direct_inputs);
        execution_task.input_ports.clear();
        for(const auto &source:execution_task.native_fragment->sources) {
            require(source.identity=="direct_left" || source.identity=="direct_right","unknown direct Join source");
            execution_task.input_ports.push_back({source.port,{source.identity=="direct_left"?0u:1u}});
        }
        execution_task.output_ports={{0,OutputLayout::Hash,3,0,1}};
        {
            DuckDBExecutor task_connection(instance);
            execute_task(decode_task_spec(encode_task_spec(execution_task)), &task_connection);
        }
        const auto manifest = accept_result(execution_task);
        require(manifest.outputs.size() == 3, "complete Hash output layout");
        require(encode_result_manifest(decode_result_manifest(encode_result_manifest(manifest))) == encode_result_manifest(manifest), "typed result codec roundtrip");
        uint64_t join_rows = 0;
        for (const auto &file : manifest.outputs) {
            if (file.port == execution_task.output_ports.front().port) join_rows += file.rows;
        }
        require(join_rows == 4, "typed Hash output bag");
        {
            auto packed_spec = execution_task;
            packed_spec.output_directory = directory / "pack-contract" / "output";
            fs::create_directories(packed_spec.output_directory);
            auto candidate = manifest;
            for (auto &file : candidate.outputs) {
                const auto target = packed_spec.output_directory / file.path.filename();
                fs::copy_file(file.path, target); file.path = target;
            }
            ShuffleMaterializationMetrics direct_metrics;
            const auto direct = materialize_shuffle_outputs(packed_spec,candidate,[] {},MaterializedShuffleMode::Direct,&direct_metrics);
            require(direct_metrics.copied_bytes==0 && direct.size()==candidate.outputs.size() &&
                !fs::exists(packed_spec.output_directory.parent_path()/"shuffle"), "direct storage copied bucket files");
            for (size_t i=0;i<direct.size();++i)
                require(!direct[i].segmented && direct[i].file==candidate.outputs[i].path &&
                    direct[i].offset==0 && direct[i].bytes==candidate.outputs[i].bytes, "direct block identity changed");
            unsigned checks = 0;
            struct PackCancelled {};
            bool stopped = false;
            try { materialize_shuffle_outputs(packed_spec,candidate,[&] { if (++checks == 3) throw PackCancelled{}; },MaterializedShuffleMode::Consolidated); }
            catch (const PackCancelled &) { stopped = true; }
            require(stopped && !fs::exists(packed_spec.output_directory.parent_path()/"shuffle.tmp") &&
                !fs::exists(packed_spec.output_directory.parent_path()/"shuffle"), "cancelled consolidation leaked a container");
            for (const auto &file : candidate.outputs) require(fs::exists(file.path), "cancelled packing removed an original block");
            auto invalid = candidate; ++invalid.outputs.back().bytes; stopped = false;
            try { materialize_shuffle_outputs(packed_spec,invalid,[] {},MaterializedShuffleMode::Consolidated); }
            catch (const std::exception &) { stopped = true; }
            require(stopped, "packing accepted resized output metadata");
            const auto blocks = materialize_shuffle_outputs(packed_spec,candidate,[] {},MaterializedShuffleMode::Consolidated);
            std::map<uint32_t,uint64_t> offsets;
            std::set<fs::path> containers;
            for (size_t i = 0; i < blocks.size(); ++i) {
                const auto &block = blocks[i]; const auto &file = candidate.outputs[i];
                require(block.offset == offsets[file.port] && block.bytes == file.bytes, "packing changed block boundaries");
                offsets[file.port] += file.bytes; containers.insert(block.file);
                require(fingerprint_local_segment(block.file,block.offset,block.bytes).sha256 ==
                    fingerprint_local_file(manifest.outputs[i].path).sha256, "packing changed a Parquet payload");
                require(!fs::exists(file.path), "packing retained per-bucket files");
            }
            require(containers.size() == 1 && std::distance(fs::directory_iterator(packed_spec.output_directory.parent_path()/"shuffle"),
                fs::directory_iterator{}) == 1, "packing did not produce one container for the output port");
            packed_spec.output_directory = directory / "pack-late-cancel" / "output";
            fs::create_directories(packed_spec.output_directory);
            candidate = manifest;
            for (auto &file : candidate.outputs) {
                const auto target = packed_spec.output_directory / file.path.filename();
                fs::copy_file(file.path,target); file.path = target;
            }
            stopped = false;
            try { materialize_shuffle_outputs(packed_spec,candidate,[&] {
                if (fs::exists(packed_spec.output_directory.parent_path()/"shuffle")) throw PackCancelled{};
            },MaterializedShuffleMode::Consolidated); } catch (const PackCancelled &) { stopped = true; }
            require(stopped && fs::exists(packed_spec.output_directory.parent_path()/"shuffle"),
                "late consolidation cancellation was hidden");
            // The task owner retains and cleans installed-but-unpublished bytes.
            fs::remove_all(packed_spec.output_directory.parent_path());
        }
        {
            WorkerNode fixed(directory/"fixed",WorkerResourceConfig{"fixed",2,2,128000000,64000000,false});
            auto connection=fixed.open_task();auto other=fixed.open_task();
            auto fixed_task=task;fixed_task.identity.query_id="fixed-typed";fixed_task.output_directory=directory/"fixed-output";
            const TableCatalog fixed_inputs{{"fixed_left",TableDefinition({left_file},schema)},
                {"fixed_right",TableDefinition({right_file},schema)}};
            auto fixed_query=test::join_query_fixture(fixed_inputs,"fixed_left","fixed_right");
            test::query_outputs(fixed_query,{{"joined",test::query_column(fixed_query,1,"k")}});
            fixed_task.local_plan.reset();
            fixed_task.native_fragment=test::fixed_task_fragment(fixed_query,fixed_inputs);
            fixed_task.input_ports.clear();
            for(const auto &source:fixed_task.native_fragment->sources) {
                require(source.identity=="fixed_left" || source.identity=="fixed_right","unknown fixed Join source");
                fixed_task.input_ports.push_back({source.port,{source.identity=="fixed_left"?0u:1u}});
            }
            fixed_task.output_ports={{0,OutputLayout::Hash,3,0,1}};
            fixed.execute(fixed_task,*connection);
            const auto fixed_manifest=accept_result(fixed_task);
            require(fixed_manifest.outputs.size()==3,"fixed Hash materialization failed");
            uint64_t fixed_rows=0;
            for(const auto &output:fixed_manifest.outputs)fixed_rows+=output.rows;
            require(fixed_rows==4,"fixed native Join changed duplicate/NULL bag semantics");
            require(other->query("SELECT 42").rows==1,"native materialization consumed another fixed slot");
        }

        int64_t published_sum = 0;
        for (const auto &file : manifest.outputs) if (file.port == execution_task.output_ports.front().port) {
            executor.query("SELECT joined FROM read_parquet(" + sql_string(file.path.string()) + ")", [&](duckdb_data_chunk chunk) {
                auto values = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) published_sum += values[row];
                return true;
            });
        }
        require(published_sum == 4, "native direct Parquet output values");
        auto incomplete = manifest; incomplete.outputs.pop_back(); rejected = false;
        try { validate_result_layout(execution_task, incomplete); } catch (const std::exception &) { rejected = true; }
        require(rejected, "partial required port selected");
        auto crossed = manifest; ++crossed.outputs.back().port; rejected = false;
        try { validate_result_layout(execution_task, crossed); } catch (const std::exception &) { rejected = true; }
        require(rejected, "foreign output port selected");
        {
            setenv("CSPARK_SHUFFLE_STORAGE","consolidated",1);
            WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", directory / "network-worker");
            unsetenv("CSPARK_SHUFFLE_STORAGE"); // Worker captured its startup policy.
            server.publish("left", left_file); server.publish("right", right_file); server.start();
            NetworkClient client(server.endpoint(), 1000);
            const auto transfers_before=client.stats().files_sent;
            for(uint32_t part=0;part<5;++part) {
                const TableDefinition source({left_file},schema);
                const auto bound=test::scan_query_fixture("range_input",source);
                RemoteTask range;range.spec.identity={"range-source-query",0,part,0};
                range.spec.operation=TaskOperation::LocalPlan;
                range.spec.native_fragment=test::fixed_task_fragment(bound,{{"range_input",source}});
                range.spec.output_directory="/network/range-output";
                range.spec.inputs={{"/network/source",fs::file_size(left_file)}};
                range.spec.inputs[0].range=ParquetReadRange{(part%2)*2,(part%2)*2+2};
                range.spec.input_ports={{range.spec.native_fragment->sources.at(0).port,{0}}};
                range.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
                range.files={{server.endpoint(),"left",fs::file_size(left_file),{},{},InputOrigin::CoordinatorSource}};
                if(part>=2) {
                    range.spec.inputs[0].path.clear();range.spec.inputs[0].bytes=0;
                    range.spec.inputs[0].uri="file://"+(part==4 ? left_file+".missing" : left_file);
                    range.files={{}};
                    for(const auto &bad:{"file://other-host/data", "file:///tmp/a%20b", "file:///tmp/*.parquet"}) {
                        auto invalid=range;invalid.spec.inputs[0].uri=bad;bool rejected=false;
                        try{encode_remote_task(invalid);}catch(const std::invalid_argument &){rejected=true;}
                        require(rejected,"invalid shared-local URI accepted");
                    }
                }
                client.submit(server.incarnation(),range);
                const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
                for(;;) {
                    const auto state=client.status(server.incarnation(),range.spec.identity);
                    if(part==4 && state.state=="failed") {
                        require(state.detail.find("shared local input missing")!=std::string::npos,"missing local source failure was hidden");break;
                    }
                    if(state.state=="succeeded") {
                        require(state.result && state.result->outputs[0].rows==2,"cached range read wrong row count");break;
                    }
                    require(state.state=="queued" || state.state=="running",state.detail.c_str());
                    require(std::chrono::steady_clock::now()<until,"cached range task deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            require(client.stats().files_sent==transfers_before+1,"range tasks downloaded their common source more than once");
            require(fs::is_regular_file(left_file),"shared local source was removed");
            const auto close_until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            while(!client.close_query(server.incarnation(),"range-source-query")) {
                require(std::chrono::steady_clock::now()<close_until,"range source cache did not drain");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            require(fs::is_empty(directory/"network-worker"/("session-"+server.incarnation())/"broadcast"),
                "closed range query retained its cached source");
            const auto range_inventory=client.inventory(server.incarnation());
            require(range_inventory.task_protocol==31 && range_inventory.remote_protocol==8,
                "range/native task capability not advertised");
            require(range_inventory.result_lease_protocol==1,"result lease capability not advertised");
            {
                const TableDefinition source({left_file},schema);
                const auto bound=test::scan_query_fixture("batch_input",source);
                RemoteTask batch; batch.spec.identity = {"batch-network",0,0,0};
                batch.spec.native_fragment=test::fixed_task_fragment(bound,{{"batch_input",source}});
                batch.spec.output_directory = "/network/batch-output";
                batch.spec.input_ports = {{batch.spec.native_fragment->sources.at(0).port,{0,1,2,3,4,5}}};
                batch.spec.output_ports = {{0,OutputLayout::Single,1,0,0}};
                for (unsigned i=0; i<6; ++i) {
                    batch.spec.inputs.push_back({"/network/source",fs::file_size(left_file)});
                    batch.files.push_back({server.endpoint(),"left",fs::file_size(left_file),{},{},InputOrigin::ExchangeOutput});
                    batch.input_sha256.emplace(i,fingerprint_local_file(left_file).sha256);
                }
                client.submit(server.incarnation(),batch);
                const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
                for (;;) {
                    const auto status=client.status(server.incarnation(),batch.spec.identity);
                    if(status.state=="succeeded") {
                        require(status.result && status.result->outputs.size()==1 && status.result->outputs[0].rows==24,
                            "batch network task changed duplicate bag semantics"); break;
                    }
                    require(status.state=="queued" || status.state=="running",status.detail.c_str());
                    require(std::chrono::steady_clock::now()<deadline,"batch network deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                client.timings(); // Existing typed phase timing contract.
                while(!client.close_query(server.incarnation(),"batch-network")){
                    require(std::chrono::steady_clock::now()<deadline,"batch query did not drain");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            RemoteTask remote; remote.spec = task; remote.spec.identity.query_id = "typed-network";
            remote.spec.output_directory = "/network/output";
            const TableCatalog network_inputs{{"network_left",TableDefinition({left_file},schema)},
                {"network_right",TableDefinition({right_file},schema)}};
            auto network_query=test::join_query_fixture(network_inputs,"network_left","network_right");
            test::query_outputs(network_query,{{"joined",test::query_column(network_query,1,"k")}});
            remote.spec.local_plan.reset();
            remote.spec.native_fragment=test::fixed_task_fragment(network_query,network_inputs);
            remote.spec.input_ports.clear();
            for(const auto &source:remote.spec.native_fragment->sources) {
                require(source.identity=="network_left" || source.identity=="network_right","unknown network Join source");
                remote.spec.input_ports.push_back({source.port,{source.identity=="network_left"?0u:1u}});
            }
            remote.spec.output_ports={{0,OutputLayout::Hash,3,0,1}};
            remote.files = {{server.endpoint(), "left", fs::file_size(left_file), {}, {}, InputOrigin::CoordinatorSource},
                {server.endpoint(), "right", fs::file_size(right_file), {}, {}, InputOrigin::CoordinatorSource}};
            {
                auto retired=remote;retired.spec=task;retired.spec.identity.query_id="retired-multi-output";
                retired.spec.output_directory=remote.spec.output_directory;
                retired.spec.local_plan=decoded;retired.spec.output_ports.push_back({9,OutputLayout::Hash,5,0,92});
                bool refused=false;
                try {client.submit(server.incarnation(),retired);}catch(const std::exception &){refused=true;}
                require(refused,"Worker accepted a retired multi-output request");
            }
            {
                auto failing=remote;failing.spec.identity.query_id="typed-publication-conflict";
                const auto key=remote_task_key(failing.spec.identity);
                const auto &first=manifest.outputs.at(0), &second=manifest.outputs.at(1);
                const auto port=failing.spec.output_ports.front().port;
                const auto first_key=key+output_suffix(manifest.operation,port,first.partition);
                const auto conflict_key=key+output_suffix(manifest.operation,port,second.partition);
                server.publish(conflict_key,right_file); // Test-owned conflict on a later output.
                client.submit(server.incarnation(),failing);
                const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(10);
                RemoteStatus failed;
                do {
                    failed=client.status(server.incarnation(),failing.spec.identity);
                    if(terminal_task_status(failed.state))break;
                    require(std::chrono::steady_clock::now()<until,"publication conflict task deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                } while(true);
                require(failed.state=="failed" && !failed.result,"publication conflict produced successful task output");
                bool rejected=false;
                try {client.download(first_key,first.bytes,directory/"partial-publication.parquet");}
                catch(const NetworkError &error){rejected=std::string(error.what()).find("unknown or retired artifact")!=std::string::npos;}
                require(rejected,"failed bucket publication exposed its first artifact");
                client.download(conflict_key,fs::file_size(right_file),directory/"conflict-original.parquet");
                require(fingerprint_local_file(directory/"conflict-original.parquet").sha256==fingerprint_local_file(right_file).sha256,
                    "failed publication overwrote the preexisting artifact");
                while(!client.close_query(server.incarnation(),failing.spec.identity.query_id)) {
                    require(std::chrono::steady_clock::now()<until,"failed publication did not drain on close");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            {
                const auto short_file=directory/"worker-short-input",long_file=directory/"worker-long-input";
                {std::ofstream bytes(short_file);bytes<<"short";}
                {std::ofstream bytes(long_file);bytes<<"longer";}
                require(fs::file_size(long_file)!=remote.files[0].bytes && fs::file_size(short_file)!=remote.files[0].bytes,
                    "length failure fixture matched the expected Parquet size");
                server.publish("wrong-length-primary",short_file);server.publish("wrong-length-mirror",long_file);
                auto failing=remote;failing.spec.identity.query_id="wrong-length-input";
                failing.files[0].key="wrong-length-primary";failing.files[0].fallback=server.endpoint();
                failing.files[0].fallback_key="wrong-length-mirror";
                client.submit(server.incarnation(),failing);
                const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
                RemoteStatus failed;
                do {
                    failed=client.status(server.incarnation(),failing.spec.identity);
                    if(terminal_task_status(failed.state))break;
                    require(std::chrono::steady_clock::now()<until,"wrong-length Worker task deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                } while(true);
                require(failed.state=="fetch_failed" && failed.failed_input==0 && !failed.result &&
                    failed.detail.find("artifact size mismatch")!=std::string::npos,
                    "Worker did not preserve the wrong-length input's fetch failure classification");
                while(!client.close_query(server.incarnation(),failing.spec.identity.query_id)) {
                    require(std::chrono::steady_clock::now()<until,"wrong-length task cleanup deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
            }
            client.submit(server.incarnation(), remote);
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
            RemoteStatus status;
            do {
                status = client.status(server.incarnation(), remote.spec.identity);
                if (status.state == "succeeded" || status.state == "failed" || status.state == "lost") break;
                require(std::chrono::steady_clock::now() < deadline, "typed network task deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (true);
            require(status.state == "succeeded" && status.result.has_value(), status.detail.c_str());
            const auto remote_root = directory/"network-worker"/("session-"+server.incarnation())/"tasks"/
                remote_task_key(remote.spec.identity);
            require(fs::is_regular_file(remote_root/"shuffle/port-0.data") &&
                std::distance(fs::directory_iterator(remote_root/"shuffle"),fs::directory_iterator{}) == 1,
                "Worker did not install the single port's packed output storage");
            for (const auto &file : status.result->outputs)
                require(!fs::exists(remote_root/"output"/output_file_name(remote.spec.operation,file.port,file.partition)),
                    "Worker retained original bucket files after publication");
            bool measured=false;uint64_t started=0,finished=0,total=0,input=0,compute=0,publish=0;
            do {
                std::istringstream timing(client.attempt_timings(server.incarnation(),remote.spec.identity));
                std::string magic;unsigned version=0;
                require(bool(timing>>magic>>version>>measured>>started>>finished>>total>>input>>compute>>publish) &&
                    magic=="CSPARK_ATTEMPT_TIMINGS" && version==1,"attempt timing protocol");
                if(measured)break;
                require(std::chrono::steady_clock::now()<deadline,"attempt timing deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            } while(true);
            require(started>0 && finished>=started && compute>0 && total>=input+compute+publish,"Worker phase timings");
            bool trace_complete=false;
            while (!trace_complete) {
                for (const auto &file : fs::recursive_directory_iterator(directory)) {
                    if (file.path().filename()!=remote_task_key(remote.spec.identity)+".intervals") continue;
                    std::ifstream trace(file.path());std::string magic,query,task,phase;unsigned version=0;bool complete=false;
                    if (!(trace>>magic>>version>>complete>>std::quoted(query)>>task)) continue;
                    require(magic=="CSPARK_WORKER_INTERVALS" && version==1 && complete &&
                        query==remote.spec.identity.query_id && task==task_name(remote.spec.identity),"interval trace identity");
                    uint64_t begin=0,end=0;bool execution=false,attempt=false;
                    while(trace>>phase>>begin>>end) {
                        require(end>=begin && begin>0,"invalid interval bounds");
                        execution|=phase=="execute" && end>begin;attempt|=phase=="attempt" && end>begin;
                    }
                    trace_complete=execution && attempt;
                }
                require(std::chrono::steady_clock::now()<deadline,"interval trace completion deadline");
                if(!trace_complete)std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            rejected=false;
            try {client.attempt_timings("stale-incarnation",remote.spec.identity);}catch(const std::exception &){rejected=true;}
            require(rejected,"attempt timing must fence stale Worker incarnation");
            validate_result_layout(remote.spec, *status.result);
            const auto before_metadata = client.stats();
            const auto metadata_hashes = client.output_hashes(server.incarnation(), *status.result);
            const auto after_metadata = client.stats();
            require(before_metadata.files_sent == after_metadata.files_sent &&
                before_metadata.bytes_sent == after_metadata.bytes_sent, "metadata RPC transferred artifact bytes");
            rejected = false;
            try { client.output_hashes("stale-incarnation", *status.result); }
            catch (const std::exception &) { rejected = true; }
            require(rejected, "output metadata accepted stale incarnation");
            std::vector<std::string> hashes;
            for (const auto &file : status.result->outputs) {
                const auto expected = remote_task_key(remote.spec.identity) + output_suffix(remote.spec.operation, file.port, file.partition);
                require(file.path == fs::path("/objects") / expected, "typed remote output key");
                const auto downloaded = directory / (expected + ".parquet");
                client.download(expected, file.bytes, downloaded);
                hashes.push_back(fingerprint_local_file(downloaded).sha256);
                require(executor.query("SELECT * FROM read_parquet("+sql_string(downloaded.string())+")").rows == file.rows,
                    "packed block is not independently readable Parquet");
            }
            require(hashes == metadata_hashes, "Worker output digests differ from downloaded files");
            {
                const TableDefinition source({"/fixture/packed-input.parquet"},join.schema);
                const auto bound=test::scan_query_fixture("packed_input",source);
                RemoteTask consumer; consumer.spec.identity = {"packed-consumer",0,0,0};
                consumer.spec.operation = TaskOperation::LocalPlan;
                consumer.spec.native_fragment=test::fixed_task_fragment(bound,{{"packed_input",source}});
                consumer.spec.output_directory = "/network/packed-consumer";
                consumer.spec.output_ports = {{0,OutputLayout::Single,1,0,0}};
                TaskInputPort port; port.port = consumer.spec.native_fragment->sources.at(0).port;
                for (const auto &file : status.result->outputs) {
                    if (file.port != 0) continue;
                    const auto index=static_cast<uint32_t>(consumer.spec.inputs.size());
                    port.inputs.push_back(index);
                    consumer.input_sha256.emplace(index,metadata_hashes.at(static_cast<size_t>(&file-status.result->outputs.data())));
                    consumer.spec.inputs.push_back({file.path,file.bytes});
                    consumer.files.push_back({server.endpoint(),file.path.filename().string(),file.bytes,{},{},InputOrigin::ExchangeOutput});
                }
                consumer.spec.input_ports = {port};
                client.submit(server.incarnation(),consumer);
                const auto until = std::chrono::steady_clock::now()+std::chrono::seconds(5);
                for (;;) {
                    const auto consumed = client.status(server.incarnation(),consumer.spec.identity);
                    if (consumed.state == "succeeded") {
                        require(consumed.result && consumed.result->outputs[0].rows == join_rows, "packed fan-in changed row bag");
                        break;
                    }
                    require(consumed.state == "queued" || consumed.state == "running",consumed.detail.c_str());
                    require(std::chrono::steady_clock::now()<until,"packed fan-in deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                const auto whole_root = directory/"network-worker"/("session-"+server.incarnation())/"tasks"/
                    remote_task_key(consumer.spec.identity)/"output";
                const auto whole = whole_root/output_file_name(TaskOperation::LocalPlan,0,0);
                { std::ofstream append(whole,std::ios::binary|std::ios::app); append << 'x'; }
                bool resized = false;
                try { const auto completed = client.status(server.incarnation(),consumer.spec.identity);
                    client.output_hashes(server.incarnation(),*completed.result); }
                catch (const NetworkError &) { resized = true; }
                require(resized,"whole-file output metadata ignored appended bytes");
                while (!client.close_query(server.incarnation(),"packed-consumer")) {
                    require(std::chrono::steady_clock::now()<until,"packed consumer cleanup deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            auto partial = *status.result; partial.outputs.pop_back(); rejected = false;
            try { validate_result_layout(remote.spec,partial); }
            catch (const std::exception &) { rejected = true; }
            require(rejected, "partial Hash bucket output accepted");
            validate_result_layout(remote.spec,*status.result);
            require(status.result->outputs.size()==3 && remote.spec.native_fragment.has_value() &&
                !remote.spec.local_plan,"typed native Hash result lost");
            bool unavailable=false;
            try {client.retain_result(server.incarnation(),*status.result,2,std::string(64,'0'),30000);}
            catch(const NetworkError &){unavailable=true;}
            require(unavailable,"changed result fingerprint did not report unavailable output");
            const auto held=client.retain_result(server.incarnation(),*status.result,0,hashes[0],30000);
            require(client.retain_result(server.incarnation(),*status.result,0,hashes[0],30000)==held,
                "result retention retry changed identity");
            rejected=false;
            try {client.retain_result(server.incarnation(),*status.result,0,std::string(64,'0'),30000);}
            catch(const std::exception &){rejected=true;}
            require(rejected,"result retention accepted conflicting digest");
            auto changed_manifest=*status.result;++changed_manifest.outputs[0].rows;
            rejected=false;
            try {client.retain_result(server.incarnation(),changed_manifest,0,hashes[0],30000);}
            catch(const std::exception &){rejected=true;}
            require(rejected,"result retention retry changed manifest");
            client.renew_result(server.incarnation(),held,30000);
            client.renew_results(server.incarnation(),remote.spec.identity.query_id,30000);
            rejected=false;
            try {client.renew_result("stale-incarnation",held,30000);}catch(const std::exception &){rejected=true;}
            require(rejected,"result lease accepted stale incarnation");
            const auto expiring=client.retain_result(server.incarnation(),*status.result,1,hashes[1],100);
            auto metadata=std::async(std::launch::async,[&] {
                return NetworkClient(server.endpoint(),3000).output_hashes(server.incarnation(),*status.result);
            });
            auto retaining=std::async(std::launch::async,[&] {
                return NetworkClient(server.endpoint(),3000).retain_result(server.incarnation(),*status.result,2,hashes.at(2),30000);
            });
            while (!client.close_query(server.incarnation(), remote.spec.identity.query_id)) {
                require(std::chrono::steady_clock::now() < deadline, "typed network query cleanup deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            try {require(metadata.get()==hashes,"concurrent query close changed output fingerprints");}
            catch(const NetworkError &) { /* Close may win before the metadata lease is acquired. */ }
            const auto raced_key=remote_task_key(remote.spec.identity)+"-result-2-held";
            bool accepted_hold=false;
            try {
                require(retaining.get()==raced_key,"concurrent hold changed result identity");
                accepted_hold=true;
            } catch(const NetworkError &) { /* A close winner rejects new retention. */ }
            if(accepted_hold) {
                const auto path=directory/"raced-retained.parquet";
                client.download(raced_key,status.result->outputs.at(2).bytes,path);
                require(fingerprint_local_file(path).sha256==hashes.at(2),"accepted hold lost its source during close");
            }
            require(client.release_result(server.incarnation(),raced_key),"concurrent hold cleanup failed");
            rejected=false;
            try {client.output_hashes(server.incarnation(),*status.result);}catch(const NetworkError &){rejected=true;}
            require(rejected,"closed query admitted a new metadata reader");
            // Reap must release task state without forgetting the query fence.
            require(client.close_query(server.incarnation(), remote.spec.identity.query_id),
                "repeated query close was not idempotent");
            rejected=false;
            try {client.submit(server.incarnation(),remote);}catch(const std::exception &){rejected=true;}
            require(rejected,"closed query restarted a delayed attempt after reaping");
            auto late=remote;++late.spec.identity.attempt_id;rejected=false;
            try {client.submit(server.incarnation(),late);}catch(const std::exception &){rejected=true;}
            require(rejected,"closed query admitted a new attempt identity");
            const auto fences=directory/"network-worker"/("session-"+server.incarnation())/"closed-queries";
            // More historical closes than the live Attempt registry capacity
            // must not consume that registry or expire the original fence.
            for(unsigned i=0;i<4100;++i)
                require(client.close_query(server.incarnation(),"historical-"+std::to_string(i)),"historical close failed");
            const auto marker=fences/remote_task_key({remote.spec.identity.query_id,0,0,0});
            require(fs::is_regular_file(marker) && fs::file_size(marker)==0,"closed query fence was not retained on disk");
            rejected=false;
            try {client.submit(server.incarnation(),remote);}catch(const std::exception &){rejected=true;}
            require(rejected,"historical closes expired an older query fence");
            // Failed recording cannot acknowledge a successful close.
            const auto blocked=fences/remote_task_key({"blocked-close",0,0,0});
            fs::create_directory(blocked);rejected=false;
            try {client.close_query(server.incarnation(),"blocked-close");}catch(const std::exception &){rejected=true;}
            require(rejected,"failed fence recording acknowledged query close");
            fs::remove(blocked);
            require(client.close_query(server.incarnation(),"blocked-close"),"query close could not retry after recording failure");
            const auto &file = status.result->outputs.front(); rejected = false;
            try { client.download(file.path.filename().string(), file.bytes, directory / "released.parquet"); }
            catch (const std::exception &) { rejected = true; }
            require(rejected, "typed output artifact survived query release");
            const auto retained_file=directory/"retained-result.parquet";
            client.download(held,file.bytes,retained_file);
            require(fingerprint_local_file(retained_file).sha256==hashes[0],"retained result did not survive task cleanup");
            require(client.release_result(server.incarnation(),held) && client.release_result(server.incarnation(),held),
                "retained result release was not idempotent");
            rejected=false;
            try {client.renew_result(server.incarnation(),held,30000);}catch(const NetworkError &){rejected=true;}
            require(rejected,"released result lease revived");
            const auto expiry_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            for(;;) {
                const auto destination=directory/"expiring-result.parquet";
                try {client.download(expiring,status.result->outputs[1].bytes,destination);fs::remove(destination);}
                catch(const NetworkError &){break;}
                require(std::chrono::steady_clock::now()<expiry_deadline,"result lease did not expire");
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            require(client.release_result(server.incarnation(),expiring),"expired result release failed");
            const auto remote_directory=directory/"remote-result-query";
            std::vector<RemoteResultFile> selected;
            {
                const TableDefinition source({fs::path(left_file)},schema);
                const auto bound=test::scan_query_fixture("held_source",source);
                const auto query_plan=compile_native_query(bound,{{"held_source",source}},2);
                cspark::test::RegisteredCoordinator coordinator(remote_directory,{server.endpoint()});
                selected=coordinator.execute_remote_partitioned(query_plan);
                require(!selected.empty() && fs::exists(remote_directory/"result-remote.txt") &&
                    !fs::exists(remote_directory/"final-input") && !fs::exists(remote_directory/"result-data"),
                    "remote result execution downloaded local final payloads");
            }
            const auto query=selected.front().identity.query_id;
            require(read_remote_result(remote_directory,query).size()==selected.size(),"remote result marker lost files");
            require(!fs::exists(remote_directory/"execution.context") && !fs::exists(remote_directory/"tasks"),
                "remote result execution persisted query recovery state");
            for(size_t i=0;i<selected.size();++i) {
                const auto destination=directory/("remote-result-"+std::to_string(i)+".parquet");
                client.download(selected[i].key,selected[i].bytes,destination);
                require(fingerprint_local_file(destination).sha256==selected[i].sha256,"remote result changed after query cleanup");
            }
            require(client.release_results(server.incarnation(),query) && client.release_results(server.incarnation(),query),
                "remote result query release was not idempotent");
        }
        // Queries consume only their required rows/columns; input validation is
        // not a separate full-data quality scan. Emitted output remains checked.
        const auto source_file = directory / "source-contract.parquet";
        executor.query("COPY (SELECT k::BIGINT k, v::BIGINT v FROM (VALUES (1,NULL),(2,20)) t(k,v)) TO " +
            sql_string(source_file.string()) + " (FORMAT PARQUET)");
        const Schema source_schema{{1, "k", {}, false}, {2, "v", {}, false}};
        const TableDefinition contract_source({source_file},source_schema);
        auto source_query=test::scan_query_fixture("contract_input",contract_source);
        source_query.native_blocks.front().filter=comparison_expression(">",
            test::query_column(source_query,1,"k"),integer_expression(1));
        test::query_outputs(source_query,{{"v",test::query_column(source_query,1,"v")}});
        TaskSpec source_task; source_task.identity = {"source-contract",0,0,0};
        source_task.operation = TaskOperation::LocalPlan;
        source_task.native_fragment=test::fixed_task_fragment(source_query,{{"contract_input",contract_source}});
        source_task.inputs = {{source_file, fs::file_size(source_file)}};
        source_task.input_ports = {{source_task.native_fragment->sources.at(0).port,{0}}};
        source_task.output_ports = {{0,OutputLayout::Single,1,0,0}};
        source_task.output_directory = directory / "filtered-source";
        execute_task(source_task, &executor);
        require(accept_result(source_task).outputs[0].rows == 1, "filtered-out input NULL rejected");
        {
            auto streamed = source_task; streamed.inputs.push_back(streamed.inputs.front());
            streamed.input_ports.front().inputs.push_back(1);
            streamed.output_directory = directory / "batch-filtered";
            execute_task(streamed, &executor);
            require(accept_result(streamed).outputs[0].rows == 2, "batch Filter/Project lost duplicate rows");
            auto hashed = streamed;
            auto nullable_schema = source_schema; nullable_schema[1].nullable = true;
            const TableDefinition nullable_source({source_file},nullable_schema);
            const auto hash_query=test::scan_query_fixture("contract_input",nullable_source);
            hashed.native_fragment=test::fixed_task_fragment(hash_query,{{"contract_input",nullable_source}});
            hashed.input_ports.front().port=hashed.native_fragment->sources.at(0).port;
            hashed.output_ports = {{0,OutputLayout::Hash,3,0,1}};
            hashed.output_directory = directory / "batch-hash";
            execute_task(hashed, &executor);
            const auto result = accept_result(hashed); std::string files = "[";
            uint64_t rows = 0;
            for (const auto &output : result.outputs) {
                if (files.size()>1) files += ",";
                files += sql_string(output.path.string()); rows += output.rows;
            }
            files += "]";
            require(result.outputs.size()==3 && rows==4,"batch Hash output lost rows or buckets");
            const auto actual = "SELECT * FROM read_parquet("+files+")";
            const auto expected = "SELECT * FROM read_parquet("+sql_string(source_file.string())+") UNION ALL SELECT * FROM read_parquet("+sql_string(source_file.string())+")";
            require(executor.query("("+actual+") EXCEPT ALL ("+expected+")").rows==0 &&
                executor.query("("+expected+") EXCEPT ALL ("+actual+")").rows==0,
                "batch Hash output changed NULL or duplicate values");

        }
        const auto filtered_file = accept_result(source_task).outputs[0].path;
        int64_t filtered_value = 0;
        executor.query("SELECT v FROM read_parquet(" + sql_string(filtered_file.string()) + ")",
            [&](duckdb_data_chunk chunk) {
                filtered_value = reinterpret_cast<duckdb::DataChunk *>(chunk)->GetValue(0,0).GetValue<int64_t>();
                return true;
            });
        require(filtered_value == 20, "filtered source result differs");
        source_query.native_blocks.front().filter.reset();
        test::query_outputs(source_query,{{"k",test::query_column(source_query,1,"k")}});
        source_task.native_fragment=test::fixed_task_fragment(source_query,{{"contract_input",contract_source}});
        source_task.input_ports.front().port=source_task.native_fragment->sources.at(0).port;
        source_task.identity.attempt_id = 1; source_task.output_directory = directory / "pruned-source";
        execute_task(source_task, &executor);
        require(accept_result(source_task).outputs[0].rows == 2, "unused input NULL rejected");
        test::query_outputs(source_query,{{"v",test::query_column(source_query,1,"v")}});
        source_task.native_fragment=test::fixed_task_fragment(source_query,{{"contract_input",contract_source}});
        source_task.input_ports.front().port=source_task.native_fragment->sources.at(0).port;
        source_task.identity.attempt_id = 2; source_task.output_directory = directory / "invalid-source-output";
        rejected = false;
        try { execute_task(source_task, &executor); } catch (const std::exception &) { rejected = true; }
        require(rejected && !fs::exists(source_task.output_directory) &&
            !fs::exists(source_task.output_directory.string() + ".tmp"), "invalid output NULL published");
        auto failing = task; failing.identity.attempt_id = 1; failing.output_directory = directory / "failed";
        auto &bad = failing.local_plan->nodes[0]; bad.kind = LocalNodeKind::Project;
        bad.schema[0].type = {TypeKind::Integer}; bad.aggregates.clear();
        auto big = arithmetic_expression(ExpressionKind::Add,column(0, join.schema[0]), integer_expression(INT64_MAX));
        bad.expressions = {std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast,
            {TypeKind::Integer}, true, 0, 0, {}, {}, 0, {big}})};
        // Select the failing computation as the sole output. The optional
        // Join root must not hide its arithmetic error after multi-output retirement.
        failing.local_plan->outputs = {decoded.outputs.back()};
        failing.local_plan->outputs.front().required = true;
        failing.output_ports = {{9, OutputLayout::Single, 1, 0, 0}};
        rejected = false;
        for (const auto mode : {PartitionWriteMode::Immediate, PartitionWriteMode::Buffered}) {
            rejected = false;
            try { execute_task(failing, &executor, mode); } catch (const std::exception &) { rejected = true; }
            require(rejected && !fs::exists(failing.output_directory) && !fs::exists(failing.output_directory.string() + ".tmp"), "partial typed task publication survived failure");
        }
        // Wire decoding accepts complete declarations; native binding rejects
        // forged arithmetic and SUM signatures before any output is published.
        for (unsigned fault=0;fault<3;++fault) {
            auto invalid=failing;
            invalid.identity.attempt_id=10+fault;
            invalid.output_directory=directory/("bad-signature-"+std::to_string(fault));
            if (fault==2) {
                invalid=task; invalid.identity.attempt_id=12;
                invalid.local_plan->outputs = failing.local_plan->outputs;
                invalid.output_ports = failing.output_ports;
                invalid.output_directory=directory/"bad-sum-signature";
                invalid.local_plan->nodes[0].schema[0].type={TypeKind::BigInt};
            } else {
                auto forged=std::make_shared<BoundExpression>(*(fault==1?scalar_expression("abs",{column(0,join.schema[0])}):big));
                if (fault==0) forged->type={TypeKind::Double};
                else forged->nullable=!forged->nullable;
                invalid.local_plan->nodes[0].schema[0].type=forged->type;
                invalid.local_plan->nodes[0].schema[0].nullable=forged->nullable;
                invalid.local_plan->nodes[0].expressions={forged};
            }
            invalid.local_plan->version=69;
            validate_local_plan(*invalid.local_plan);
            rejected=false;
            try { execute_task(invalid,&executor); } catch(const std::exception &error) {
                rejected=std::string(error.what()).find(fault==2?"DuckDB SUM result contract":"DuckDB expression result contract")!=std::string::npos;
            }
            require(rejected && !fs::exists(invalid.output_directory) &&
                !fs::exists(invalid.output_directory.string()+".tmp"),"forged type signature published output");
        }
        require(executor.query("SELECT 42").rows == 1, "adapter cleanup");
        std::cout << "PASS typed local Worker adapter: multiple ports, Join/SUM, NULL, empty, duplicates\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; fs::remove_all(directory); return 1; }
    fs::remove_all(directory);
}
