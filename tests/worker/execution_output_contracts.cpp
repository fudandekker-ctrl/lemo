#include "execution_fixture.hpp"

namespace cspark::test::worker_contracts {
void writer_contract(cspark::DuckDBExecutor &executor, const std::filesystem::path &directory,
    cspark::PartitionWriteMode mode) {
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


}
