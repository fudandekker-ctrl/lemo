#include "cspark/master/query_service.hpp"
#include "cspark/executor/executor.hpp"
#include <iostream>
#include <thread>
// Deliberately long Worker SQL exists only in this test compiler, never in the public PG frontend.
int main(int argc,char **argv) {
    if (argc!=3 && argc!=4) return 2;
    try {
        if (argc==4 && std::string(argv[1])=="--check-result") {
            cspark::DuckDBExecutor db(std::string(argv[2])+".spill", {1,64000000,{}});
            const auto expected=std::stoull(argv[3]);
            bool valid=false;
            db.query("SELECT COUNT(*)::UBIGINT, COALESCE(BOOL_AND(user_id=1 AND amount=2),false) FROM read_parquet(" +
                cspark::sql_string(argv[2]) + ")", [&](duckdb_data_chunk chunk) {
                const auto count=static_cast<uint64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)))[0];
                const auto values=static_cast<bool *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,1)))[0];
                valid=count==expected && values; return true;
            });
            if (!valid) throw std::runtime_error("remote fixture result bag differs");
            std::cout<<"verified_rows="<<expected<<std::endl; return 0;
        }
        const std::string host=argc==4 ? argv[3] : "127.0.0.1";
        if (argc==4) {
            const auto file=std::filesystem::path(argv[2]);
            std::filesystem::create_directories(file.parent_path());
            if (std::filesystem::exists(file)) throw std::runtime_error("remote fixture source already exists");
            cspark::DuckDBExecutor db((file.parent_path()/"fixture-spill").string(), {1,64000000,{}});
            db.query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO " + cspark::sql_string(file.string()) + " (FORMAT PARQUET)");
        }
        cspark::NetworkOptions options; options.rpc_timeout_ms=1000; options.admission_timeout_ms=15000;
        cspark::ClusterQueryService service({host,0},host,argv[1],
            [file=std::filesystem::path(argv[2])](const std::string &sql,uint32_t partitions) {
                if (sql!="slow" && sql!="fast" && sql!="gated" && sql!="slow-many" && sql!="many") throw std::invalid_argument("unknown fixture");
                if (sql=="gated") {
                    const auto gate = file.parent_path()/"release-gate";
                    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(10);
                    while (!std::filesystem::exists(gate)) {
                        if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("test compiler gate deadline");
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    }
                }
                cspark::ExecutionPlan plan; cspark::PlanStage stage;
                stage.operation=cspark::TaskOperation::ScanProject; stage.legacy.input_schema=cspark::raw_schema(); stage.legacy.output_schema=cspark::raw_schema();
                stage.legacy.local_sql=(sql=="slow" || sql=="slow-many") ? "SELECT user_id,(SELECT SUM(i)::BIGINT FROM range(500000000) t(i)) amount FROM input" : "SELECT * FROM input";
                stage.tasks={{0,{{file,{}}}, {0, 0}},{1,{{file,{}}}, {0, 0}}};
                if (sql=="slow-many") for (uint32_t i=2;i<8;++i) stage.tasks.push_back({i,{{file,{}}}, {0, 0}});
                if (sql=="many") {
                    if (!partitions || partitions>2048) throw std::invalid_argument("remote fixture partitions outside 1..2048");
                    stage.tasks.clear();
                    for (uint32_t i=0;i<partitions;++i) stage.tasks.push_back({i,{{file,{}}}, {0,0}});
                }
                plan.stages={stage}; return plan;
            },options,1500);
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
    } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
}
