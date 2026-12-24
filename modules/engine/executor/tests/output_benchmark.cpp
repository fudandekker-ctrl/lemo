#include "lemo/executor/output_writer.hpp"
#include "lemo/executor/native_plan.hpp"
#include <duckdb/main/relation.hpp>
#include <duckdb/main/appender.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/bound_statement.hpp>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <sys/resource.h>

// Explicit manual experiment, not a correctness test. Run each mode in a fresh
// process; source generation is excluded from elapsed time but included in RSS.
int main(int argc, char **argv) {
    using namespace lemo;
    namespace fs = std::filesystem;
    if (argc != 5) { std::cerr << "MODE(legacy|direct) NEW_DIRECTORY ROWS BUCKETS\n"; return 2; }
    try {
        const std::string mode=argv[1]; const fs::path directory=argv[2];
        const auto rows=std::stoull(argv[3]); const auto count=std::stoul(argv[4]);
        if ((mode!="legacy" && mode!="direct") || !count || count>10000 || !fs::create_directory(directory))
            throw std::invalid_argument("invalid mode/layout or directory already exists");
        DuckDBExecutor executor((directory/"spill").string(),ExecutorResources{4,256000000,{}});
        const auto input=(directory/"input.parquet").string();
        executor.query("COPY (SELECT i::BIGINT k, repeat('value-',10)||i s FROM range("+std::to_string(rows)+") t(i)) TO "+sql_string(input)+" (FORMAT PARQUET)");
        DuckDBPlan plan{[input](duckdb::Connection &connection) {
            auto relation=connection.TableFunction("read_parquet",{duckdb::Value(input)});
            duckdb::unique_ptr<duckdb::LogicalOperator> root;
            connection.context->RunFunctionInTransaction([&] {
                auto binder=duckdb::Binder::CreateBinder(*connection.context);
                auto node=relation->GetQueryNode();auto bound=binder->Bind(*node);root=std::move(bound.plan);
            });
            return root;
        }};
        const StorageSchema schema{{1,"k",{},false},{2,"s",{StorageTypeId::Varchar},false}};
        std::vector<fs::path> paths;
        for (size_t i=0;i<count;++i) paths.push_back(directory/("bucket-"+std::to_string(i)+".parquet"));
        const auto start=std::chrono::steady_clock::now();uint64_t written=0,bytes=0;
        if (mode=="direct") {
            ParquetOutputWriter writer(executor,schema,paths,0);
            executor.query(plan,[&](duckdb_data_chunk chunk){writer.append(chunk);return true;});
            for (const auto &output:writer.finish()) {written+=output.rows;bytes+=output.bytes;}
        } else {
            // Historical whole-result materialization is benchmark-only.
            duckdb::unique_ptr<duckdb::Connection> sink;
            duckdb::unique_ptr<duckdb::Appender> appender;
            DuckDBPlan materialized{[&](duckdb::Connection &connection) {
                sink=duckdb::make_uniq<duckdb::Connection>(*connection.context->db);
                auto created=sink->Query("CREATE TEMP TABLE computed(k BIGINT NOT NULL,s VARCHAR NOT NULL)");
                if(created->HasError())throw std::runtime_error(created->GetError());
                appender=duckdb::make_uniq<duckdb::Appender>(*sink,"computed");
                return plan.bind(connection);
            }};
            executor.query(materialized,[&](duckdb_data_chunk chunk) {
                validate_chunk(chunk,schema);
                appender->AppendDataChunk(*reinterpret_cast<duckdb::DataChunk *>(chunk));
                return true;
            });
            appender->Close();appender.reset();
            for (size_t i=0;i<count;++i) {
                const auto select="SELECT * FROM computed WHERE hash(k)%"+std::to_string(count)+"="+std::to_string(i);
                auto copied=sink->Query("COPY ("+select+") TO "+sql_string(paths[i].string())+" (FORMAT PARQUET)");
                if(copied->HasError())throw std::runtime_error(copied->GetError());
                auto counted=sink->Query("SELECT COUNT(*)::UBIGINT FROM ("+select+") t");
                if(counted->HasError())throw std::runtime_error(counted->GetError());
                auto chunk=counted->Fetch();
                if(!chunk || chunk->size()!=1)throw std::runtime_error("missing benchmark count");
                written+=chunk->GetValue(0,0).GetValue<uint64_t>();
                bytes+=fs::file_size(paths[i]);
            }
        }
        const auto elapsed=std::chrono::duration<double>(std::chrono::steady_clock::now()-start).count();
        struct rusage usage{};getrusage(RUSAGE_SELF,&usage);
        uint64_t rss=usage.ru_maxrss;
#ifndef __APPLE__
        rss*=1024;
#endif
        if (written!=rows) throw std::runtime_error("benchmark lost rows");
        std::cout << "{\"mode\":\""<<mode<<"\",\"rows\":"<<written<<",\"buckets\":"<<count
            <<",\"elapsed_seconds\":"<<elapsed<<",\"process_peak_rss_bytes\":"<<rss
            <<",\"output_file_bytes\":"<<bytes<<"}\n";
    } catch (const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
