#include "execution_fixture.hpp"
#include "lemo/worker/block_store.hpp"
#include <atomic>
#include <array>
#include <thread>
#include <duckdb/common/exception.hpp>

namespace lemo::test::worker_contracts {
namespace {
void text_partition_footer_contract(lemo::DuckDBExecutor &executor, const std::filesystem::path &directory) {
    using namespace lemo;
    const LogicalSchema schema{{1, "key", {LogicalTypeId::Varchar}, true}, {2, "ordinary", {LogicalTypeId::Varchar}, true}};
    const auto footer = [&](const std::string &name, const std::string &first, const std::string &second,
                            std::optional<size_t> exact = {}) {
        const auto file = directory / ("text-partition-" + name + ".parquet");
        ParquetOutputWriter writer(executor, scalar_storage_schema(schema), {file}, {}, true, false, PartitionWriteMode::Immediate,
            {}, {}, false, {}, false, exact ? std::vector<size_t>{*exact} : std::vector<size_t>{});
        executor.query("SELECT v, v FROM (VALUES (" + first + "), (" + second + ")) t(v)",
            [&](duckdb_data_chunk chunk) { writer.append(chunk); return true; });
        require(writer.finish().at(0).rows == 2, "TEXT footer fixture lost rows");
        return "parquet_metadata(" + sql_string(file.string()) + ")";
    };
    const auto verify = [&](const std::string &metadata, const std::string &condition, const char *message,
                            const char *column = "key") {
        require(executor.query("SELECT 1 FROM " + metadata +
            " WHERE path_in_schema = " + sql_string(column) +
            " AND row_group_num_rows = 2 AND num_values = 2 AND " + condition).rows == 1, message);
    };

    const std::string near_limit = "repeat('p',255)||'a'";
    const std::string long_key = "repeat('p',1024)||'a'";
    const auto short_uniform = footer("short", near_limit, near_limit);
    verify(short_uniform, "stats_null_count = 0 AND min_is_exact AND max_is_exact "
        "AND stats_min_value = stats_max_value AND length(stats_min_value) = 256",
        "256-byte uniform TEXT key did not have exact bounds");

    const auto long_uniform = footer("long-uniform", long_key, long_key);
    const auto shared_prefix = footer("long-shared-prefix", long_key, "repeat('p',1024)||'b'");
    const std::string truncated = "stats_null_count = 0 AND NOT min_is_exact AND NOT max_is_exact "
        "AND length(stats_min_value) = 256 AND stats_min_value <> stats_max_value";
    verify(long_uniform, truncated, "long uniform TEXT key did not reproduce truncated bounds");
    verify(shared_prefix, truncated, "long distinct TEXT keys did not reproduce truncated bounds");
    const std::string bounds = "SELECT stats_min_value, stats_max_value, min_is_exact, max_is_exact, stats_null_count FROM ";
    require(executor.query(bounds + long_uniform + " EXCEPT ALL " + bounds + shared_prefix).rows == 0,
        "long uniform and shared-prefix TEXT files did not reproduce identical footer evidence");

    verify(footer("empty", "''", "''"),
        "stats_null_count = 0 AND min_is_exact AND max_is_exact AND stats_min_value = '' AND stats_max_value = ''",
        "empty string did not retain exact empty bounds");
    verify(footer("null", "NULL::VARCHAR", "NULL::VARCHAR"),
        "stats_null_count = 2 AND stats_min_value IS NULL AND stats_max_value IS NULL",
        "all-NULL TEXT file did not retain its NULL count");
    verify(footer("empty-and-null", "''", "NULL::VARCHAR"),
        "stats_null_count = 1 AND stats_min_value = '' AND stats_max_value = ''",
        "mixed empty string and NULL did not retain the distinguishing NULL count");

    const auto exact_long = footer("exact-long", long_key, long_key, 0);
    verify(exact_long, "stats_null_count = 0 AND min_is_exact AND max_is_exact "
        "AND stats_min_value = " + long_key + " AND stats_max_value = " + long_key,
        "exact TEXT partition bounds lost the long key");
    verify(exact_long, truncated, "exact option changed statistics on another column", "ordinary");
    verify(footer("exact-shared-prefix", long_key, "repeat('p',1024)||'b'", 0),
        "stats_null_count = 0 AND min_is_exact AND max_is_exact "
        "AND stats_min_value = " + long_key + " AND stats_max_value = repeat('p',1024)||'b'",
        "exact TEXT bounds failed to distinguish long keys with a common prefix");
    verify(footer("exact-empty", "''", "''", 0),
        "stats_null_count = 0 AND min_is_exact AND max_is_exact AND stats_min_value = '' AND stats_max_value = ''",
        "exact TEXT option lost empty bounds");
    verify(footer("exact-null", "NULL::VARCHAR", "NULL::VARCHAR", 0),
        "stats_null_count = 2 AND stats_min_value IS NULL AND stats_max_value IS NULL",
        "exact TEXT option lost the all-NULL count");
    std::cout << "TEXT partition footer: exact long and empty keys, common prefixes distinguished, "
                 "all-NULL count retained, ordinary column still truncated\n";
}
}

void writer_contract(lemo::DuckDBExecutor &executor, const std::filesystem::path &directory,
    lemo::PartitionWriteMode mode, bool routing_only) {
    using namespace lemo;
    if (!routing_only && mode == PartitionWriteMode::Immediate) text_partition_footer_contract(executor, directory);
    const LogicalSchema schema{{1,"k",{},true}, {2,"s",{LogicalTypeId::Varchar},true},
        {3,"d",{LogicalTypeId::Date},true}, {4,"n",{LogicalTypeId::Decimal,38,2},true},
        {5,"b",{LogicalTypeId::Boolean},true}, {6,"i",{LogicalTypeId::Integer},true},{7,"small",{LogicalTypeId::SmallInt},true},{8,"f",{LogicalTypeId::Float},true},{9,"uuid",{LogicalTypeId::Uuid},true},{10,"blob",{LogicalTypeId::Blob},true},{11,"ts",{LogicalTypeId::Timestamp},true},{12,"tm",{LogicalTypeId::Time},true},{13,"tz",{LogicalTypeId::TimestampTz},true},{14,"i8",{LogicalTypeId::TinyInt},true},{15,"u8",{LogicalTypeId::UTinyInt},true},{16,"u16",{LogicalTypeId::USmallInt},true},{17,"u32",{LogicalTypeId::UInteger},true},{18,"u64",{LogicalTypeId::UBigInt},true},{19,"dbl",{LogicalTypeId::Double},true}};
    const std::string source = "SELECT CASE WHEN i%11=0 THEN NULL ELSE i-3000 END::BIGINT k, "
        "CASE WHEN i%13=0 THEN NULL ELSE repeat('wide-value-',20)||i END s, "
        "(DATE '2024-02-29'+(i%31)::INTEGER) d, "
        "CASE WHEN i%17=0 THEN NULL ELSE (i-3000)::DECIMAL(38,2) END n, "
        "(i%2=0) b, i::INTEGER i, CASE WHEN i%19=0 THEN NULL ELSE i-3000 END::SMALLINT small, CASE WHEN i%23=0 THEN NULL WHEN i%89=0 THEN 'NaN'::FLOAT ELSE (i-3000)/8 END::FLOAT f, CASE WHEN i%29=0 THEN NULL ELSE md5(i::VARCHAR)::UUID END uuid, CASE WHEN i%31=0 THEN NULL ELSE from_hex(lpad(hex(i),8,'0')) END blob, CASE WHEN i%37=0 THEN NULL ELSE make_timestamp((i-3000)::BIGINT) END ts, CASE WHEN i%41=0 THEN NULL ELSE '00:00:00'::TIME + i::BIGINT * INTERVAL '1 microsecond' END tm, CASE WHEN i%43=0 THEN NULL ELSE to_timestamp((i-3000)/8.0) END tz, CASE WHEN i%47=0 THEN NULL ELSE (i%256-128)::TINYINT END i8, CASE WHEN i%53=0 THEN NULL ELSE (i%256)::UTINYINT END u8, CASE WHEN i%59=0 THEN NULL ELSE (65535-i)::USMALLINT END u16, CASE WHEN i%61=0 THEN NULL ELSE (4294967295-i)::UINTEGER END u32, CASE WHEN i%67=0 THEN NULL ELSE (18446744073709551615::UBIGINT-i::UBIGINT)::UBIGINT END u64, CASE WHEN i%71=0 THEN NULL ELSE (i-3000)/8.0 END::DOUBLE dbl FROM range(6000) t(i)";
    for (size_t layout=0;layout<=schema.size();++layout) {
        const size_t count=layout==0?1:7;
        const size_t key=layout==0?0:layout-1;
        std::vector<std::filesystem::path> paths;
        for (size_t bucket=0;bucket<count;++bucket)
            paths.push_back(directory/("writer-"+std::to_string(layout)+"-"+std::to_string(bucket)+".parquet"));
        ParquetOutputWriter writer(executor,scalar_storage_schema(schema),paths,count==1?std::nullopt:std::optional<size_t>(key),false,false,mode,{},std::nullopt,false,{},count>1);
        executor.query(source,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
        const auto outputs=writer.finish();
        require(outputs.size()==count,"writer returned an incomplete bucket manifest");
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
    if (routing_only) return;
    // The identical DuckDB typed batches must remain valid Parquet payloads
    // when the producer stores bytes without creating any bucket files.
    {
        auto store=std::make_shared<ShuffleBlockStore>(directory/"managed-writer-store",128*1024,16*1024*1024);
        std::vector<std::filesystem::path> paths;
        for(size_t i=0;i<7;++i)paths.push_back(directory/("managed-writer-"+std::to_string(i)+".parquet"));
        ParquetOutputWriter writer(executor,scalar_storage_schema(schema),paths,size_t(0),false,false,mode,{},std::nullopt,false,store);
        executor.query(source,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
        auto outputs=writer.finish();uint64_t total=0;
        for(size_t i=0;i<outputs.size();++i) {
            require(outputs[i].buffer && !std::filesystem::exists(paths[i]) && outputs[i].file.empty(),
                "managed Writer required a bucket file");
            require(outputs[i].buffer->size()==outputs[i].bytes,"managed Writer receipt size changed");
            const auto copy=directory/("managed-decoded-"+std::to_string(i)+".parquet");
            std::ofstream out(copy,std::ios::binary);std::vector<char> bytes(65536);
            for(uint64_t offset=0;offset<outputs[i].bytes;) {
                const auto count=std::min<uint64_t>(bytes.size(),outputs[i].bytes-offset);
                outputs[i].buffer->read(offset,bytes.data(),count);out.write(bytes.data(),count);offset+=count;
            }
            out.close();
            require(fingerprint_local_file(copy).sha256==outputs[i].sha256,"managed Parquet receipt digest differs");
            const auto actual="SELECT * FROM read_parquet("+sql_string(copy.string())+")";
            const auto expected="SELECT * FROM ("+source+") source WHERE hash(k)%7="+std::to_string(i);
            const auto difference="SELECT * FROM (("+actual+") EXCEPT ALL ("+expected+")) UNION ALL SELECT * FROM (("+expected+") EXCEPT ALL ("+actual+"))";
            require(executor.query(difference).rows==0,"managed Parquet types, NULL, duplicates or routing changed");
            total+=outputs[i].rows;
        }
        require(total==6000,"managed Writer lost source rows");store->wait_idle();
    }
    {
        // A file-open failure after another bucket was written must remain an error.
        bool rejected=false;
        try {
            ParquetOutputWriter writer(executor,{{1,"k",{},true}},
                {directory/"partial-writer.parquet",directory/"absent"/"failure.parquet"},0,false,false,mode);
            executor.query("SELECT i::BIGINT k FROM range(100) t(i)",[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
            writer.finish();
        } catch (const duckdb::IOException &error) {
            rejected=std::string(error.what()).find((directory/"absent"/"failure.parquet").string())!=std::string::npos;
        }
        require(rejected && executor.query("SELECT 42").rows==1,"writer I/O failure lost its path or damaged compute connection");
    }
    if (mode == PartitionWriteMode::Buffered) return; // Dedicated partitioned_output_types entry.
    // All main types retain native offset/frame execution and legacy wire coverage.
    const auto window_source=directory/"typed-window-input.parquet";
    executor.query("COPY ("+source+") TO "+sql_string(window_source.string())+" (FORMAT PARQUET)");

    {
        const LogicalSchema fields{{1,"id",{LogicalTypeId::Integer},false},{2,"key",{LogicalTypeId::Timestamp},true}};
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
        const LogicalSchema fields{{1,"id",{LogicalTypeId::Integer},false},{2,"key",{LogicalTypeId::Integer},true},{3,"m",{},true}};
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
    for(auto kind:{LogicalTypeId::Integer,LogicalTypeId::Float,LogicalTypeId::Double}){
        const LogicalSchema fields{{1,"id",{LogicalTypeId::Integer},false},{2,"key",{kind},true}};
        const auto input_path=directory/("range-peer-input-"+std::to_string(unsigned(kind))+".parquet");
        const auto output=directory/("range-peer-output-"+std::to_string(unsigned(kind))+".parquet");
        const std::string values=kind==LogicalTypeId::Integer?"CASE WHEN i%11=0 THEN NULL ELSE i%7 END::INTEGER":"CASE WHEN i%11=0 THEN NULL WHEN i%7=0 THEN 'NaN' WHEN i%5=0 THEN 'Infinity' WHEN i%3=0 THEN '-Infinity' ELSE '1e30' END::"+std::string(kind==LogicalTypeId::Float?"FLOAT":"DOUBLE");
        executor.query("COPY (SELECT i::INTEGER id,"+values+" AS \"key\" FROM range(6000) t(i)) TO "+sql_string(input_path.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({input_path},fields);auto query=test::scan_query_fixture("range_peer",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"key"),false,true}};
        window.start=NativeWindowBoundary::Following;window.end=NativeWindowBoundary::Following;
        window.start_expression=integer_expression(kind==LogicalTypeId::Integer?0:1);window.end_expression=window.start_expression;
        auto &block=query.native_blocks.front();block.windows={window};
        block.projections.push_back({"count",native_window_reference({},1,false)});
        auto output_schema=fields;output_schema.push_back({3,"count",{},false});
        write_native_query_fixture(query,"range_peer",fixed,input_path,output_schema,output);
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto expected="SELECT *,COUNT(*) OVER(PARTITION BY \"key\") count FROM read_parquet("+sql_string(input_path.string())+")";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+") EXCEPT ALL "+actual+")").rows==0,"RANGE same-bound peer/NaN/infinity/rounding/chunk mismatch");
    }
    {
        const LogicalSchema fields{{1, "id", {LogicalTypeId::BigInt}, false}, {2, "k", {LogicalTypeId::BigInt}, true}};
        const auto source=directory/"null-range-promotion-input.parquet";
        const auto output=directory/"null-range-promotion-output.parquet";
        executor.query("COPY (SELECT * FROM (VALUES (1::BIGINT,9007199254740992::BIGINT),"
            "(2,9007199254740993),(3,9007199254740994),(4,NULL),(5,NULL)) t(id,k)) TO "+
            sql_string(source.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({source},fields);
        auto query=test::scan_query_fixture("null_range_promotion",fixed);
        NativeQueryWindow window;
        window.function="count_star"; window.type={}; window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"k"),false,true}};
        window.start=NativeWindowBoundary::Preceding; window.end=NativeWindowBoundary::Following;
        window.start_expression=std::make_shared<const BoundExpression>(
            BoundExpression{ExpressionKind::Null,{LogicalTypeId::Double},true});
        window.end_expression=window.start_expression;
        auto &block=query.native_blocks.front();
        block.windows={window};
        block.projections.push_back({"peer_count",native_window_reference({},1,false)});
        auto output_schema=fields;
        output_schema.push_back({3,"peer_count",{},false});
        write_native_query_fixture(query,"null_range_promotion",fixed,source,output_schema,output);
        const auto actual="SELECT id,peer_count FROM read_parquet("+sql_string(output.string())+")";
        const std::string expected="VALUES (1::BIGINT,2::BIGINT),(2,2),(3,1),(4,2),(5,2)";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+
            ") EXCEPT ALL "+actual+")").rows==0,"NULL RANGE lost promoted peers or source cardinality");
    }
    {
        const LogicalSchema fields{{1,"id",{LogicalTypeId::Integer},false},{2,"k",{LogicalTypeId::TimestampTz},true}};
        const auto source=directory/"timezone-range-input.parquet";
        const auto output=directory/"timezone-range-output.parquet";
        executor.query("COPY (SELECT * FROM (VALUES (1,TIMESTAMPTZ '2024-03-09 12:00:00-05'),"
            "(2,TIMESTAMPTZ '2024-03-10 12:30:00-04'),(3,NULL),(4,NULL),"
            "(5,TIMESTAMPTZ '2024-11-02 12:00:00-04'),(6,TIMESTAMPTZ '2024-11-03 11:30:00-05')) t(id,k)) TO "+
            sql_string(source.string())+" (FORMAT PARQUET)");
        const TableDefinition fixed({source},fields);
        auto query=test::scan_query_fixture("timezone_range",fixed);
        NativeQueryWindow window;
        window.function="count_star"; window.type={}; window.frame_unit=NativeWindowFrameUnit::Range;
        window.order={{test::query_column(query,1,"k"),false,true}};
        window.start=NativeWindowBoundary::Preceding; window.end=NativeWindowBoundary::CurrentRow;
        window.start_calendar=CalendarOffset{};
        window.start_calendar->days=1;
        auto &block=query.native_blocks.front();
        block.windows={window};
        block.projections.push_back({"peer_count",native_window_reference({},1,false)});
        auto output_schema=fields;
        output_schema.push_back({3,"peer_count",{},false});
        write_native_query_fixture(query,"timezone_range",fixed,source,output_schema,output,"America/New_York");
        const auto actual="SELECT id,peer_count FROM read_parquet("+sql_string(output.string())+")";
        // Spring: 23.5 elapsed hours is outside the frame. Fall: 24.5 hours is inside.
        const std::string expected="VALUES (1,1::BIGINT),(2,1),(3,2),(4,2),(5,1),(6,2)";
        require(executor.query("("+actual+" EXCEPT ALL ("+expected+")) UNION ALL (("+expected+
            ") EXCEPT ALL "+actual+")").rows==0,"TIMESTAMPTZ RANGE lost the frozen time zone or NULL peers");
    }
    // Explicit compatibility checks are evaluated on OFFSET's skipped rows.
    // A native projection/limit swap must not silently discard their errors.




    for(const auto &field:schema){
        const auto t=field.type.kind;
        if(t!=LogicalTypeId::BigInt && t!=LogicalTypeId::Integer && t!=LogicalTypeId::SmallInt && t!=LogicalTypeId::Decimal && widened_integer_type(field.type)==field.type)continue;
        const TableDefinition fixed({window_source},schema);auto query=test::scan_query_fixture("range_numeric",fixed);
        NativeQueryWindow window;window.function="count_star";window.type={};window.frame_unit=NativeWindowFrameUnit::Range;
        // Retain the exact common domain used by the original RANGE oracle,
        // including unsigned boundary values and the DECIMAL fractional scale.
        window.order={{cast_expression(test::query_column(query,1,field.name),{LogicalTypeId::Decimal,38,2}),false,true}};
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
        const LogicalSchema fields{{1,"p",{},false},{2,"v",{LogicalTypeId::Varchar},true}};
        const std::string input = "SELECT (i%3)::BIGINT p,CASE WHEN i%7=0 THEN NULL ELSE 'v-'||(i%33) END v FROM range(5000) t(i)";
        std::vector<std::filesystem::path> files;
        for (unsigned i=0;i<5;++i) files.push_back(directory/("range-writer-"+std::to_string(i)+".parquet"));
        ParquetOutputWriter writer(executor,scalar_storage_schema(fields),files,0,false,true);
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
            } catch (const std::invalid_argument &error) {
                failed=std::string(error.what())==(std::string(invalid)=="NULL::BIGINT" ?
                    "range bucket must be non-NULL BIGINT" : "partition ID outside layout");
            }
            require(failed && !std::filesystem::exists(path),"invalid Range batch wrote a partial bucket");
        }
    }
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


}

namespace lemo::test::worker_contracts {
void block_store_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    namespace fs=std::filesystem;
    const std::string payload=std::string(70000,'x')+std::string("\0binary",7)+std::string(10000,'y');
    const auto contents=[&](const std::shared_ptr<const ManagedBuffer> &buffer) {
        std::string actual(static_cast<size_t>(buffer->size()),'\0');
        buffer->read(0,actual.data(),actual.size());return actual;
    };
    {
        ShuffleBlockStore store(directory/"memory",1024*1024,8*1024*1024);
        auto sink=store.create("test");sink->append(payload.data(),payload.size());
        require(store.memory_used()==2*65536 && store.disk_used()==0,"memory append did not reserve physical pages");
        auto block=sink->seal();require(contents(block)==payload,"sealed memory bytes changed");
        bool invalid=false;try{sink->append("x",1);}catch(const std::invalid_argument &error){invalid=std::string(error.what())=="invalid Shuffle block append";}
        require(invalid,"sealed Shuffle block accepted mutation");
        store.request_spill();store.wait_idle();
        require(contents(block)==payload && store.memory_used()==0 && store.disk_used()==payload.size(),
            "background spill changed content or released quota incorrectly");
        block.reset();require(store.disk_used()==0,"last block reader did not release disk quota");
        auto abandoned=store.create("abort");abandoned->append("a",1);abandoned.reset();
        require(store.memory_used()==0,"aborted output leaked memory pages");
    }
    {
        constexpr uint64_t page = 65536;
        ShuffleBlockStore store(directory/"pressure", 4 * page, 8 * page);
        std::vector<std::shared_ptr<const ManagedBuffer>> blocks;
        for (size_t i = 0; i < 5; ++i) {
            const std::string bytes(page, static_cast<char>('a' + i));
            auto sink = store.create("pressure");
            sink->append(bytes.data(), bytes.size());
            blocks.push_back(sink->seal());
            store.wait_idle();
            const auto spilled = blocks.size() > 3 ? blocks.size() - 3 : 0;
            require(store.memory_used() == (blocks.size() - spilled) * page &&
                    store.disk_used() == spilled * page,
                "automatic Shuffle spill did not stop at the memory threshold");
        }
        for (size_t i = 0; i < blocks.size(); ++i) {
            require(contents(blocks[i]) == std::string(page, static_cast<char>('a' + i)),
                "partial automatic spill changed Shuffle bytes");
        }
        store.request_spill();
        store.wait_idle();
        require(store.memory_used() == 0 && store.disk_used() == blocks.size() * page,
            "explicit pressure could not spill the remaining resident blocks");
        blocks.clear();
        require(store.disk_used() == 0, "partial spill leaked disk reservations");
    }
    {
        // A partial free page is not enough for a new append, even below 75%.
        constexpr uint64_t page = 65536;
        ShuffleBlockStore store(directory/"partial-page", page + page / 2, 2 * page);
        auto first = store.create("resident");
        first->append("a", 1);
        auto a = first->seal();
        store.wait_idle();
        require(store.memory_used() == page && store.disk_used() == 0, "premature Shuffle spill");
        auto second = store.create("fallback");
        second->append("b", 1);
        auto b = second->seal();
        store.wait_idle();
        require(store.memory_used() == 0 && store.disk_used() == 2 && contents(a) == "a" && contents(b) == "b",
            "failed page reservation did not make room for another page");
    }
    {
        ShuffleBlockStore store(directory/"fallback",0,1024*1024);
        auto sink=store.create("disk");sink->append(payload.data(),payload.size());auto block=sink->seal();
        require(contents(block)==payload && store.memory_used()==0 && store.disk_used()==payload.size(),
            "disk fallback did not preserve complete encoded bytes");
    }
    {
        ShuffleBlockStore store(directory/"limited",0,10);
        bool rejected=false;
        try{auto sink=store.create("oversize");sink->append(payload.data(),payload.size());}
        catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle spill budget exhausted or sealed";}
        require(rejected && store.disk_used()==0,"failed spill exceeded or leaked disk budget");
        auto sink=store.create("failed-output");sink->append("ok",2);
        rejected=false;try{sink->append(payload.data(),payload.size());}catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle spill budget exhausted or sealed";}
        require(rejected,"disk pressure did not reject the append");
        rejected=false;try{sink->seal();}catch(const std::logic_error &error){rejected=std::string(error.what())=="Shuffle sink sealed or failed";}
        require(rejected,"failed output could publish partial encoded bytes");
        sink.reset();require(store.disk_used()==0,"failed unsealed output retained disk quota");
    }
    {
        const auto root=directory/"retry";
        ShuffleBlockStore store(root,1024*1024,1024*1024);
        auto sink=store.create("retry");sink->append(payload.data(),payload.size());auto block=sink->seal();
        fs::remove(root);{std::ofstream out(root);out<<"blocked";}
        store.request_spill();store.wait_idle();
        require(contents(block)==payload && store.memory_used()==2*65536 && store.disk_used()==0,
            "failed background spill invalidated its memory copy");
        fs::remove(root);fs::create_directories(root);store.request_spill();store.wait_idle();
        require(contents(block)==payload && store.memory_used()==0 && store.disk_used()==payload.size(),
            "failed spill could not be retried without changing identity");
    }
    {
        ShuffleBlockStore store(directory/"readers",1024*1024,8*1024*1024);
        auto sink=store.create("concurrent");sink->append(payload.data(),payload.size());auto block=sink->seal();
        auto reader=std::async(std::launch::async,[&] {for(unsigned i=0;i<100;++i)
            require(contents(block)==payload,"concurrent Shuffle reader changed payload");});
        store.request_spill();store.wait_idle();reader.get();
        require(contents(block)==payload,"reader raced with memory-to-disk migration");
    }
    {
        const auto root=directory/"delete-retry";
        ShuffleBlockStore store(root,0,1024*1024);
        auto sink=store.create("cleanup");sink->append(payload.data(),payload.size());auto block=sink->seal();
        const auto path=fs::directory_iterator(root)->path();
        fs::remove(path);fs::create_directory(path);{std::ofstream child(path/"busy");child<<"busy";}
        block.reset();
        require(store.disk_used()==payload.size(),"failed deletion returned disk quota prematurely");
        fs::remove(path/"busy");fs::remove(path);
        auto retry=store.create("reap");retry->append("r",1);
        require(store.disk_used()==1,"next admission did not retry and release deleted spill quota");
    }
    // Checksums must follow logical pages across arbitrary append boundaries,
    // direct disk fallback, and memory-to-disk migration.
    constexpr size_t spill_page=65536;
    std::string paged(3*spill_page+29,'\0');
    for(size_t i=0;i<paged.size();++i)paged[i]=static_cast<char>((i*17)%251);
    for(bool background:{false,true}) {
        const auto root=directory/(background?"page-background":"page-direct");
        ShuffleBlockStore store(root,background?1024*1024:0,1024*1024);
        auto sink=store.create("page-boundaries");
        size_t written=0;
        for(size_t count:{size_t(1),spill_page-2,size_t(7),paged.size()-spill_page-6}) {
            sink->append(paged.data()+written,count);written+=count;
        }
        require(written==paged.size(),"page fixture append coverage differs");
        auto block=sink->seal();
        if(background){store.request_spill();store.wait_idle();}
        require(store.disk_used()==paged.size() && contents(block)==paged,"spill page checksums changed append boundaries");
        for(const auto &range:std::vector<std::pair<size_t,size_t>>{{0,1},{spill_page-3,9},
                {spill_page,spill_page},{3*spill_page,29},{paged.size(),0}}) {
            std::string actual(range.second,'\0');block->read(range.first,actual.data(),actual.size());
            require(actual==paged.substr(range.first,range.second),"verified spill range changed logical offsets");
        }
        // Damage outside the requested slice of its page: validation must use
        // the entire stored page, not just compare or return the requested bytes.
        const auto path=fs::directory_iterator(root)->path();
        const auto modified=fs::last_write_time(path);
        {std::fstream changed(path,std::ios::binary|std::ios::in|std::ios::out);changed.put('z');}
        fs::last_write_time(path,modified);
        std::array<char,4> destination{{'k','e','e','p'}};
        bool rejected=false;
        try {block->read(128,destination.data(),destination.size());}
        catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle spill checksum differs";}
        require(rejected && std::string(destination.data(),destination.size())=="keep",
            "spill stamp collision exposed unverified page bytes");
        require(store.disk_used()==paged.size(),"failed spill read returned disk quota before final release");
        block.reset();require(store.disk_used()==0 && !fs::exists(path),"failed spill reader leaked its disk residency");
    }
    {
        const auto root=directory/"tail-checksum";
        ShuffleBlockStore store(root,0,1024*1024);
        auto sink=store.create("tail");sink->append(paged.data(),paged.size());auto block=sink->seal();
        const auto path=fs::directory_iterator(root)->path();const auto modified=fs::last_write_time(path);
        {std::fstream changed(path,std::ios::binary|std::ios::in|std::ios::out);
         changed.seekp(static_cast<std::streamoff>(paged.size()-1));changed.put('z');}
        fs::last_write_time(path,modified);
        char value='k';bool rejected=false;
        try {block->read(3*spill_page,&value,1);}
        catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle spill checksum differs";}
        require(rejected && value=='k',"partial tail page bypassed spill checksum verification");
        block.reset();require(store.disk_used()==0,"tail checksum failure retained disk quota after release");
    }
    {
        const auto root=directory/"truncated-spill";
        ShuffleBlockStore store(root,0,1024*1024);
        auto sink=store.create("truncated");sink->append(payload.data(),payload.size());auto block=sink->seal();
        const auto path=fs::directory_iterator(root)->path();fs::resize_file(path,payload.size()-1);
        char value='k';bool rejected=false;try{block->read(0,&value,1);}catch(const std::runtime_error &error){rejected=std::string(error.what())=="immutable Shuffle spill identity or size changed";}
        require(rejected && value=='k',"truncated spill returned bytes before identity validation");
        block.reset();require(store.disk_used()==0,"truncated spill retained quota after final reader");
    }
    for(bool replace:{false,true}) {
        const auto root=directory/(replace?"replace-spill":"rewrite-spill");
        ShuffleBlockStore store(root,0,1024*1024);
        auto sink=store.create("immutable");sink->append(payload.data(),payload.size());auto block=sink->seal();
        const auto path=fs::directory_iterator(root)->path();
        if(replace) {
            const auto replacement=root/"replacement";
            {std::ofstream output(replacement,std::ios::binary);output<<std::string(payload.size(),'z');}
            fs::rename(replacement,path);
        } else {std::fstream output(path,std::ios::binary|std::ios::in|std::ios::out);output.put('z');}
        bool rejected=false;try{contents(block);}catch(const std::runtime_error &error){rejected=std::string(error.what())==
            (replace ? "immutable Shuffle spill identity or size changed" : "Shuffle spill checksum differs");}
        require(rejected,"managed spill accepted replacement or equal-length mutation");
    }
    {
        std::shared_ptr<const ManagedBuffer> block;
        std::unique_ptr<BlockSink> stale;
        {
            ShuffleBlockStore store(directory/"shutdown",1024*1024,8*1024*1024);
            auto sink=store.create("published");sink->append(payload.data(),payload.size());block=sink->seal();
            stale=store.create("unpublished");stale->append("u",1);store.request_spill();
        }
        require(contents(block)==payload,"store shutdown invalidated a retained immutable reader");
        bool rejected=false;try{stale->append("x",1);}catch(const std::runtime_error &error){rejected=std::string(error.what())=="Shuffle store stopping";}
        require(rejected,"store shutdown accepted a new output append");
    }
}
}
