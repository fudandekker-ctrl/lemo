#include "cspark/cluster/query_service.hpp"
#include <iostream>
#include <thread>
// Deliberately long Worker SQL exists only in this test compiler, never in the public PG frontend.
int main(int argc,char **argv) {
    if (argc!=3) return 2;
    try {
        cspark::NetworkOptions options; options.rpc_timeout_ms=1000; options.admission_timeout_ms=15000;
        cspark::ClusterQueryService service({"127.0.0.1",0},"127.0.0.1",argv[1],
            [file=std::filesystem::path(argv[2])](const std::string &sql,uint32_t) {
                if (sql!="slow" && sql!="fast") throw std::invalid_argument("unknown fixture");
                cspark::ExecutionPlan plan; cspark::PlanStage stage;
                stage.operation=cspark::TaskOperation::ScanProject; stage.output_schema=cspark::raw_schema();
                stage.local_sql=sql=="slow" ? "SELECT user_id,(SELECT SUM(i)::BIGINT FROM range(500000000) t(i)) amount FROM input" : "SELECT * FROM input";
                stage.tasks={{0,{{file,{}}},0,0},{1,{{file,{}}},0,0}};
                plan.stages={stage}; return plan;
            },options,1500);
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
    } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
}
