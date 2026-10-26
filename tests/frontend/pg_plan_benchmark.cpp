#include "cspark/frontend/pg_bridge.h"
#include "cspark/plan/bound_plan.hpp"
#include "../../src/frontend/pg_plan_handle.hpp"
#include <chrono>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <stdexcept>

// Diagnostic only. Alternate the old and new adapter handoff in one process;
// retain the full encoder/decoder gates and compare canonical output each time.
int main(int argc, char **argv) {
    try {
        if (argc != 2) throw std::invalid_argument("expected a captured BoundPlan file");
        std::ifstream in(argv[1]);
        if (!in) throw std::invalid_argument("cannot read BoundPlan");
        const std::string wire((std::istreambuf_iterator<char>(in)), {});
        const auto plan=cspark::decode_bound_plan(wire);
        const auto expected=cspark::encode_bound_plan(plan);
        if (!plan.graph) throw std::invalid_argument("expected graph BoundPlan");
        for (unsigned pair=0;pair<6;++pair) {
            for (unsigned turn=0;turn<2;++turn) {
                const bool optimized=(pair%2==0 ? turn==1 : turn==0);
                CsparkPgError error{};
                const auto start=std::chrono::steady_clock::now();
                std::unique_ptr<void,decltype(&cspark_pg_plan_free)> handle(
                    optimized ? cspark::retain_pg_graph_plan(plan) :
                        cspark_pg_decode_plan(cspark::encode_bound_plan(plan).c_str(),&error),
                    cspark_pg_plan_free);
                const auto ns=std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now()-start).count();
                if (!handle) throw std::runtime_error(error.message);
                if (expected!=cspark_pg_plan_wire(handle.get()))
                    throw std::runtime_error("canonical adapter wire changed");
                std::cout << "{\"pair\":" << pair << ",\"optimized\":" << (optimized?"true":"false")
                          << ",\"ns\":" << ns << ",\"wire_bytes\":" << expected.size() << "}\n";
            }
        }
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';return 1;
    }
}
