#include "cspark/master/coordinator.hpp"
#include "cspark/master/planning.hpp"
#include "typed_graph_fixture.hpp"
#include <chrono>
#include <fstream>
#include <thread>
#include <iostream>

// A coordinator-side test gate stops after durable producer selection and
// before consumer reservation. No production Worker or execution hook is added.
int main(int argc, char **argv) {
    if (argc != 5 && argc != 6) return 2;
    try {
        const std::filesystem::path job = argv[1];
        auto plan = cspark::aggregate_plan({argv[2]}, 3);
        const bool table = argc == 6 && std::string(argv[5]) == "table";
        if(argc == 6 && std::string(argv[5]) == "diamond") {
            cspark::ScanPlanningOptions scan;scan.max_partition_bytes=1;
            plan=cspark::compile_rdd_graph(cspark::plan_rdds(diamond_fixture(argv[2],argv[2],cspark::raw_schema()),3,scan));
        }
        if (table) cspark::plan_table_output(plan,cspark::total_schema());
        const auto consumer = plan.result_stage;
        cspark::SchedulingHooks hooks;
        hooks.reserve = [job,consumer](const cspark::SchedulingWorker &, const cspark::TaskIdentity &id) {
            if (id.stage_id == consumer) {
                { std::ofstream ready(job / "test-consumer-ready"); ready << id.query_id << '\n'; }
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
                while (!std::filesystem::exists(job / "test-release")) {
                    if (std::chrono::steady_clock::now() > deadline) throw std::runtime_error("test gate deadline");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
            }
            return true;
        };
        cspark::NetworkOptions options;
        options.max_attempts = static_cast<uint32_t>(std::stoul(argv[4]));
        cspark::NetworkCoordinator coordinator(job,{cspark::Endpoint::parse(argv[3])},options,hooks);
        if (table) coordinator.execute_table(plan);
        else coordinator.execute(plan);
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
