#include "../schema_fixture.hpp"
#include "../plan_task_fixture.hpp"
#include "../native_resource_fixture.hpp"
#include <fstream>
#include <cstdlib>
#include "cspark/master/query_service.hpp"
#include "cspark/executor/executor.hpp"
#include <iostream>
#include <thread>
// Named fault scenarios use typed plans and the same production service/Worker.
int main(int argc,char **argv) {
    if (argc!=3 && argc!=4) return 2;
    try {
        if (argc==3 && std::string(argv[1])=="--prepare-scale-source") {
            const auto file=std::filesystem::path(argv[2]);
            if(std::filesystem::exists(file))throw std::runtime_error("scale source already exists");
            cspark::DuckDBExecutor db((file.parent_path()/"scale-spill").string(),{1,64000000,{}});
            db.query("COPY (SELECT (range+1)::BIGINT user_id,2::BIGINT amount FROM range(10000000)) TO "+cspark::sql_string(file.string())+" (FORMAT PARQUET)");
            return 0;
        }
        if (argc==3 && std::string(argv[1])=="--prepare-source") {
            const auto file=std::filesystem::path(argv[2]);
            if(std::filesystem::exists(file))throw std::runtime_error("remote fixture source already exists");
            cspark::DuckDBExecutor db((file.parent_path()/"fixture-spill").string(),{1,64000000,{}});
            db.query("COPY (SELECT 1::BIGINT user_id,2::BIGINT amount) TO "+cspark::sql_string(file.string())+" (FORMAT PARQUET)");
            return 0;
        }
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
        const bool scale=std::getenv("CSPARK_SCALE_MEMBERSHIP")!=nullptr;
        cspark::NetworkOptions options;
        if(!scale) {options.rpc_timeout_ms=1000; options.admission_timeout_ms=15000;}
        cspark::ClusterQueryService service({host,0},host,argv[1],options,(scale ? 60000 : 1500),
            [file=std::filesystem::path(argv[2]),query](const cspark::NativeQuery &submitted,uint32_t partitions,const std::string &scenario,const cspark::PlanningCheck &) {
                if(cspark::encode_native_query(submitted)!=cspark::encode_native_query(query))throw std::invalid_argument("unknown fixture query");
                if (scenario!="slow" && scenario!="fast" && scenario!="gated" && scenario!="slow-many" && scenario!="many" && scenario!="scale-short" && scenario!="scale-long") throw std::invalid_argument("unknown fixture");
                if (scenario=="gated") {
                    const auto gate = file.parent_path()/"release-gate";
                    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(10);
                    while (!std::filesystem::exists(gate)) {
                        if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("test resolver gate deadline");
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    }
                }
                cspark::ExecutionPlan plan; cspark::PlanStage stage;
                const auto source=scenario=="scale-long" ? file.parent_path()/"scale-long.parquet" : file;
                const cspark::TableDefinition input({source},cspark::raw_schema());
                auto workload=cspark::test::scan_query_fixture("fixture",input);
                if(scenario=="scale-long") {
                    auto &block=workload.native_blocks.front();
                    const auto value=cspark::bind_column(1,"s",cspark::raw_schema(),"user_id");
                    block.filter=cspark::comparison_expression("=",cspark::scalar_expression("mod",{value,cspark::integer_expression(10000000)}),cspark::integer_expression(1));
                }
                if(scenario=="slow" || scenario=="slow-many")
                    workload=cspark::test::delayed_query_fixture(std::move(workload),500000000);
                stage.native_fragment=cspark::test::fixed_task_fragment(workload,{{"fixture",input}});
                uint32_t count=scenario=="slow-many"?8:2;
                if(scenario=="many" || scenario=="scale-short" || scenario=="scale-long") {
                    if (!partitions || partitions>2048) throw std::invalid_argument("remote fixture partitions outside 1..2048");
                    count=partitions;
                }
                for(uint32_t i=0;i<count;++i) {
                    auto task=cspark::test::source_task(i,{{"file://"+source.string(),{}}});
                    task.input_ports[0].port=stage.native_fragment->sources.at(0).port;
                    stage.tasks.push_back(std::move(task));
                }
                if(scenario=="slow" || scenario=="slow-many") {
                    cspark::NativeQuery merged;merged.native_query_version=19;merged.relational=cspark::LogicalPlan{};
                    cspark::TableCatalog tables;cspark::PlanTask result;
                    std::vector<uint32_t> branches;
                    for(uint32_t i=0;i<count;++i) {
                        auto source=stage;source.id=i;source.tasks={stage.tasks[i]};source.tasks[0].id=0;
                        plan.stages.push_back(std::move(source));
                        const auto name="branch_"+std::to_string(i);
                        auto branch=cspark::test::scan_query_fixture(name,input);
                        auto relation=branch.relational->relations.front();relation.id=i+1;
                        merged.relational->relations.push_back(std::move(relation));
                        branch.native_blocks[0].inputs[0].source=i+1;
                        merged.native_blocks.push_back(std::move(branch.native_blocks[0]));
                        branches.push_back(merged.native_blocks.size());tables.emplace(name,input);
                        result.inputs.push_back({{},cspark::ProducerPartition{i,0,0,0}});
                        result.input_ports.push_back({i+1,{i},cspark::PartitionReadKind::Narrow,0});
                    }
                    merged.native_root=branches.front();
                    for(size_t i=1;i<branches.size();++i) {
                        cspark::NativeQueryBlock combined;combined.kind=cspark::NativeQueryKind::UnionAll;
                        combined.left=merged.native_root;combined.right=branches[i];combined.output_schema=cspark::raw_schema();
                        merged.native_blocks.push_back(std::move(combined));merged.native_root=merged.native_blocks.size();
                    }
                    result.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
                    cspark::PlanStage collector;collector.id=count;
                    merged=cspark::test::ordered_dependency_query_fixture(std::move(merged));
                    collector.native_fragment=cspark::test::fixed_task_fragment(merged,tables);
                    if(collector.native_fragment->sources.size()!=count || collector.native_fragment->partitioning.scope!=cspark::NativePartitionScope::Single)
                        throw std::runtime_error("collector complete input contract changed");
                    for(uint32_t i=0;i<count;++i)if(collector.native_fragment->sources[i].port!=i+1)
                        throw std::runtime_error("collector source port changed");
                    collector.tasks={result};
                    plan.stages.push_back(collector);plan.result_stage=count;
                } else plan.stages={stage};
                return plan;
            });
        std::cout<<"coordinator="<<service.endpoint().str()<<std::endl;
        while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
    } catch (const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
}
