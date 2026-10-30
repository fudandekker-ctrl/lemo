#include "../task_plan_fixture.hpp"
#include "../native_query_fixture.hpp"
#include <fstream>
#include "cspark/master/query_service.hpp"
#include "cspark/executor/executor.hpp"
#include <iostream>
#include <thread>
// Named fault scenarios use typed plans and the same production service/Worker.
int main(int argc,char **argv) {
    if (argc!=3 && argc!=4) return 2;
    try {
        const auto query=cspark::test::scan_query_fixture("fixture",cspark::TableDefinition({},cspark::raw_schema()));
        if(argc==3 && std::string(argv[1])=="--query-plan") {
            std::ofstream out(argv[2]);out<<cspark::encode_native_query(query);
            if(!out)throw std::runtime_error("cannot write fixture query");return 0;
        }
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
        cspark::ClusterQueryService service({host,0},host,argv[1],options,1500,
            [file=std::filesystem::path(argv[2]),query](const cspark::NativeQuery &submitted,uint32_t partitions,const std::string &scenario) {
                if(cspark::encode_native_query(submitted)!=cspark::encode_native_query(query))throw std::invalid_argument("unknown fixture query");
                if (scenario!="slow" && scenario!="fast" && scenario!="gated" && scenario!="slow-many" && scenario!="many") throw std::invalid_argument("unknown fixture");
                if (scenario=="gated") {
                    const auto gate = file.parent_path()/"release-gate";
                    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(10);
                    while (!std::filesystem::exists(gate)) {
                        if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("test resolver gate deadline");
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    }
                }
                cspark::ExecutionPlan plan; cspark::PlanStage stage;
                stage.local_plan=cspark::test::identity_fragment(cspark::raw_schema());
                if(scenario=="slow" || scenario=="slow-many")cspark::test::slow_fragment(*stage.local_plan,500000000);
                uint32_t count=scenario=="slow-many"?8:2;
                if(scenario=="many") {
                    if (!partitions || partitions>2048) throw std::invalid_argument("remote fixture partitions outside 1..2048");
                    count=partitions;
                }
                for(uint32_t i=0;i<count;++i)stage.tasks.push_back(cspark::test::source_task(i,{{file,{}}}));
                if(scenario=="slow" || scenario=="slow-many") {
                    cspark::LocalPlan merged;cspark::PlanTask result;std::vector<uint32_t> children;
                    for(uint32_t i=0;i<count;++i) {
                        auto source=stage;source.id=i;source.tasks={stage.tasks[i]};source.tasks[0].id=0;
                        plan.stages.push_back(std::move(source));
                        merged.inputs.push_back({i,cspark::raw_schema()});cspark::LocalPlanNode input;
                        input.id=i;input.input_port=i;input.schema=cspark::raw_schema();merged.nodes.push_back(input);children.push_back(i);
                        result.inputs.push_back({{},cspark::ProducerPartition{i,0,0,0}});
                        result.input_ports.push_back({i,{i},cspark::PartitionReadKind::Narrow,0});
                    }
                    cspark::LocalPlanNode combined;combined.id=count;combined.kind=cspark::LocalNodeKind::UnionAll;
                    combined.children=children;combined.schema=cspark::raw_schema();merged.nodes.push_back(combined);merged.outputs={{0,count,true}};
                    result.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
                    cspark::PlanStage collector;collector.id=count;collector.local_plan=merged;collector.tasks={result};
                    plan.stages.push_back(collector);plan.result_stage=count;
                } else plan.stages={stage};
                return plan;
            });
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
    } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
}
