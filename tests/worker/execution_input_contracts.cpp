#include "execution_fixture.hpp"

namespace cspark::test::worker_contracts {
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



void native_input_contract(const std::filesystem::path &directory) {
    using namespace cspark;
    namespace fs = std::filesystem;
    const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
    DuckDBExecutor executor(instance);
    multi_file_input_contract(directory);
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
}

}
