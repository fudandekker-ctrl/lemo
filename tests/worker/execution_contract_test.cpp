#include "../expression_builders.hpp"
#include "../registered_cluster_fixture.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/task_input.hpp"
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
            const auto file=directory/"empty-native.parquet";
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
            {ParquetOutputWriter writer(empty_executor,schema,{file});empty_executor.query(bind_plan(),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(file.string())+")").rows==0,"native empty emitted a phantom NULL row");
            auto &aggregate=query.native_blocks.front();aggregate.aggregation=true;
            aggregate.aggregates={{"count_star",{},{}},{"sum",{TypeKind::Decimal,38,2},{bind_column(1,"empty",schema,"v")}}};
            test::query_outputs(query,{{"n",test::aggregate_reference({},1,false)},{"total",test::aggregate_reference({TypeKind::Decimal,38,2},2)}});
            aggregate.output_schema={{10,"n",{},false},{11,"total",{TypeKind::Decimal,38,2},true}};
            const auto output=directory/"empty-native-aggregate.parquet";
            {ParquetOutputWriter writer(empty_executor,aggregate.output_schema,{output});empty_executor.query(bind_plan(),[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});writer.finish();}
            require(executor.query("SELECT * FROM read_parquet("+sql_string(output.string())+") WHERE n=0 AND total IS NULL").rows==1,"empty global aggregate lost initial row");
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

        writer_contract(executor, directory);
        reader_contract(directory);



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
        normal_shuffle_digest_contract(executor,directory);
        fs::remove_all(directory);
        std::cout << "PASS native Worker execution, input and output contracts\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; fs::remove_all(directory); return 1; }
    fs::remove_all(directory);
}
