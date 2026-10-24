#include "cspark/master/query_service.hpp"
#include <iostream>
#include <thread>
// Deliberately long Worker SQL exists only in this test compiler, never in the public PG frontend.
int main(int argc,char **argv) {
    if (argc!=3) return 2;
    try {
        cspark::NetworkOptions options; options.rpc_timeout_ms=1000; options.admission_timeout_ms=15000;
        cspark::ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",argv[1],
            [file=std::filesystem::path(argv[2])](const std::string &sql,uint32_t) {
                if (sql!="slow" && sql!="fast" && sql!="gated" && sql!="slow-many") throw std::invalid_argument("unknown fixture");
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
                plan.stages={stage}; return plan;
            },options,1500);
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
    } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
}
