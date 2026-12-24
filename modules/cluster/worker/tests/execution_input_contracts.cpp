#include "execution_fixture.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <optional>
#include <vector>

namespace lemo::test::worker_contracts {
void multi_file_input_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    // Native source registrations are immutable for this connection. Keep this
    // contract group isolated while reusing its connection across failures.
    DuckDBExecutor executor((directory/"fan-in-spill").string());
    const StorageSchema schema{{1,"k",{},false},{2,"s",{StorageTypeId::Varchar},true}};
    const auto source=directory/"fan-in.parquet",empty=directory/"fan-in-empty.parquet";
    executor.query("COPY (SELECT i::BIGINT k,CASE WHEN i%5=0 THEN NULL ELSE 'value-'||i END s FROM range(16) t(i)) TO "+sql_string(source.string())+" (FORMAT PARQUET, FIELD_IDS {k:1,s:2})");
    executor.query("COPY (SELECT * FROM read_parquet("+sql_string(source.string())+") WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET, FIELD_IDS {k:1,s:2})");
    const TableDefinition fixed({source},logical_scalar_schema(schema));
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
        // Exercise the production Worker ownership handoff, not only native restore.
        for (auto mode : {PartitionWriteMode::Immediate, PartitionWriteMode::Buffered}) {
            TaskSpec task;
            task.identity = {"worker-input-handoff", uint32_t(ranged), uint32_t(mode == PartitionWriteMode::Buffered), 0};
            task.native_fragment = fragment;
            task.output_directory = directory / (std::string("worker-fan-in-") + (ranged ? "ranges-" : "whole-") +
                (mode == PartitionWriteMode::Buffered ? "buffered" : "immediate"));
            task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
            TaskInputPort port; port.port = binding.port;
            for (size_t i = 0; i < binding.locations.size(); ++i) {
                TaskInput input;
                input.path = binding.locations[i]; input.bytes = std::filesystem::file_size(input.path);
                if (!binding.ranges.empty()) input.range = binding.ranges[i];
                port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                task.inputs.push_back(std::move(input));
            }
            task.input_ports.push_back(std::move(port));
            // Immediate retains the raw-fragment owning fallback. Buffered
            // executes from the exact checked computation used by production.
            if (mode == PartitionWriteMode::Buffered) {
                task.computation_base = make_task_computation_base(*task.native_fragment);
                task.native_fragment.reset();
            }
            // An absent declaration and an explicit declaration are different
            // contracts even when the explicit fields match the source schema.
            task.inputs.back().parquet_read_schema = schema;
            bool mixed_rejected = false;
            try { execute_task(task, &executor, mode); }
            catch (const std::runtime_error &error) {
                mixed_rejected = std::string(error.what()).find("mixed file read contracts") != std::string::npos;
            }
            require(mixed_rejected, "Worker accepted mixed read contracts on one port");
            require(!std::filesystem::exists(task.output_directory) &&
                !std::filesystem::exists(task.output_directory.string() + ".tmp"),
                "Worker mixed-contract failure left a candidate or private directory");
            task.inputs.back().parquet_read_schema.clear();
            // Buffered exercises an explicit field-ID read declaration; the
            // immediate path retains ordinary strict physical matching.
            if (mode == PartitionWriteMode::Buffered)
                for (auto &input : task.inputs) input.parquet_read_schema = schema;
            execute_task(task, &executor, mode);
            const auto manifest = read_result_manifest(task.output_directory / "manifest.txt");
            require(manifest.identity == task.identity && manifest.outputs.size() == 1,
                "Worker input handoff lost its output identity");
            const auto worker_actual = "SELECT * FROM read_parquet(" + sql_string(manifest.outputs.front().path.string()) + ")";
            require(executor.query("WITH e AS MATERIALIZED (" + expected + "),a AS MATERIALIZED (" + worker_actual +
                ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
                "Worker input handoff changed duplicate, NULL, empty or range rows");
        }
        for(unsigned mismatch=0;mismatch<3;++mismatch) {
            const auto bad=directory/("fan-in-bad-"+std::to_string(mismatch)+".parquet");
            if(!std::filesystem::exists(bad)) {
                const std::string projection=mismatch==0?"k::INTEGER k,s":mismatch==1?"k renamed,s":"k";
                executor.query("COPY (SELECT "+projection+" FROM read_parquet("+sql_string(source.string())+")) TO "+sql_string(bad.string())+" (FORMAT PARQUET)");
            }
            auto invalid=binding;invalid.locations.back()=bad.string();bool rejected=false;
            uint64_t delivered=0;
            try {
                executor.query(bind_input(fragment,invalid),[&](duckdb_data_chunk chunk) {
                    delivered+=duckdb_data_chunk_get_size(chunk);return true;
                });
            } catch(const DuckDBQueryError &error) {
                const auto expected=mismatch==2 ? "native file physical schema width mismatch" :
                    "native file physical schema mismatch";
                rejected=error.phase()==DuckDBQueryPhase::Prepare && std::string(error.what()).find(expected)!=std::string::npos;
            }
            require(rejected && delivered==0,"later file schema mismatch did not reject preparation before delivery");
        }
        auto missing=binding;missing.locations.back()=(directory/"missing-input.parquet").string();
        uint64_t delivered=0;bool rejected=false;
        try {executor.query(bind_input(fragment,missing),[&](duckdb_data_chunk chunk){delivered+=duckdb_data_chunk_get_size(chunk);return true;});}
        catch(const DuckDBQueryError &error) {
            rejected=error.phase()==DuckDBQueryPhase::Prepare && error.type()==DUCKDB_ERROR_IO &&
                std::string(error.what()).find(missing.locations.back())!=std::string::npos;
        }
        require(rejected && !delivered,"missing later file did not report its I/O failure before delivery");
        require(executor.query(bind_input(fragment,binding)).rows>0,
            "input rejection damaged a subsequent valid native binding");
    }
    // Real columns with virtual-column names remain ordinary whole-file data.
    const StorageSchema auxiliary{{1,"file_row_number",{},false},{2,"filename",{StorageTypeId::Varchar},true}};
    const auto collision=directory/"auxiliary-names.parquet";
    executor.query("COPY (SELECT 42::BIGINT file_row_number,NULL::VARCHAR filename) TO "+sql_string(collision.string())+" (FORMAT PARQUET)");
    const TableDefinition named_source({collision},logical_scalar_schema(auxiliary));
    auto named_query=test::scan_query_fixture("fan_in_auxiliary",named_source);
    named_query.relational->relations[0].id=2;
    named_query.native_blocks[0].inputs[0].source=2;
    fragment=test::fixed_task_fragment(named_query,{{"fan_in_auxiliary",named_source}});
    NativeFileInput named{fragment.sources.at(0).port,{collision.string(),collision.string()}};
    require(executor.query(bind_input(fragment,named)).rows==2,"whole-file scan hid an auxiliary-name source column");
    named.ranges={ParquetReadRange{0,1},std::nullopt};bool rejected=false;
    try {executor.query(bind_input(fragment,named));}
    catch(const DuckDBQueryError &error) {
        rejected=error.phase()==DuckDBQueryPhase::Prepare &&
            std::string(error.what()).find("native range ordinal name collision")!=std::string::npos;
    }
    require(rejected,"range ordinal collision did not reject preparation for the physical name conflict");
    require(executor.query("SELECT 42").rows==1,"multi-file input failure damaged the connection");
    std::cout<<"PASS multi-file input: odd fan-in, duplicate/NULL/empty bags, mixed ranges and late schema rejection\n";
}



void native_input_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    namespace fs = std::filesystem;
    const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
    DuckDBExecutor executor(instance);
    multi_file_input_contract(directory);
        const auto left_file = (directory / "left.parquet").string();
        const auto right_file = (directory / "right.parquet").string();
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(2),(NULL)) t(k)) TO " + sql_string(left_file) + " (FORMAT PARQUET)");
        executor.query("COPY (SELECT k::BIGINT k FROM (VALUES (1),(1),(3),(NULL)) t(k)) TO " + sql_string(right_file) + " (FORMAT PARQUET)");
        const StorageSchema schema{{17, "k", {}, true}};
        {
            DuckDBExecutor range_executor(instance);
            const TableDefinition source({left_file},logical_scalar_schema(schema));
            auto query=test::scan_query_fixture("range_contract",source);query.native_blocks.front().output_schema=logical_scalar_schema(schema);
            const auto fragment=decode_native_task_fragment(encode_native_task_fragment(
                test::fixed_task_fragment(query,{{"range_contract",source}})));
            require(fragment.sources.size()==1,"range contract lost its single scan dependency");
            const auto port=fragment.sources.front().port;
            const auto bind_input=[&](NativeFileInput input) {
                return DuckDBPlan{[fragment,input](duckdb::Connection &connection) {
                    return restore_native_task(connection,fragment,{input});
                }};
            };
            const auto check_bag=[&](const NativeFileInput &input,std::vector<std::optional<int64_t>> expected,
                                     const char *message) {
                std::vector<std::optional<int64_t>> actual;
                range_executor.query(bind_input(input),[&](duckdb_data_chunk chunk) {
                    const auto &batch=*reinterpret_cast<duckdb::DataChunk *>(chunk);
                    require(batch.ColumnCount()==1,"range result schema width changed");
                    for(size_t row=0;row<batch.size();++row) {
                        const auto value=batch.GetValue(0,row);
                        actual.push_back(value.IsNull()?std::nullopt:std::optional<int64_t>{value.GetValue<int64_t>()});
                    }
                    return true;
                });
                std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
                require(actual==expected,message);
            };
            NativeFileInput first{port, {left_file}, false, {ParquetReadRange{0, 2}}};
            check_bag(first,{1,1},"range values differ from its assigned rows");
            NativeFileInput all{port, {left_file, left_file}, false, {ParquetReadRange{0, 2}, ParquetReadRange{2, 4}}};
            check_bag(all,{1,1,2,std::nullopt},"range union changed values, duplicates or NULL rows");
            NativeFileInput mixed{port, {left_file, right_file}, false, {ParquetReadRange{0, 2}, {}}};
            check_bag(mixed,{1,1,1,1,3,std::nullopt},"mixed whole/range binding changed its complete bag");
        }
}

}
