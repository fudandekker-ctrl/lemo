#pragma once
#include "lemo/native_planning/physical.hpp"
#include <stdexcept>

namespace lemo::test {
// Caller supplies an owned nested ROLLUP query. This checks the LP-selected
// boundary and its immutable computation, independently of SQL EXPLAIN labels.
inline void verify_private_state_contracts(const NativeQuery &query, const TableCatalog &tables) {
    namespace p = physical;
    const auto check = [](bool value, const char *message) {
        if (!value) throw std::runtime_error(message);
    };
    PhysicalBuildOptions conservative;
    conservative.optimizer.rules[NativeOptimizerRule::DistributedGroupingSets] = false;
    // This fixture exercises the Complete/private-state boundary. Disabling
    // grouping-set decomposition alone still permits ordinary state phases.
    conservative.state_aggregates = false;
    auto built = build_native_physical_query(query,tables,conservative);
    bool states=false;
    for (const auto &entry : built.plan.plan().nodes()) {
        check(entry.second->kind()!=p::PhysicalNodeKind::PartialAggregate,
            "logical state export was incorrectly selected as distributed Partial");
        if(entry.second->kind()==p::PhysicalNodeKind::SingleRegion) {
            const auto &node=dynamic_cast<const p::SingleRegionNode &>(*entry.second);
            check(node.parameters().semantic_families!=std::vector<std::string>{"grouping_sets_state"},
                "grouping states forced a closed Single region");
        }
        for(const auto &output:entry.second->outputs())for(const auto &column:output.columns)
            states |= column.role==p::ValueRole::AggregateState;
    }
    check(states,"nested grouping did not exercise typed state boundaries");
    if (!query.native_blocks.at(query.native_root-1).windows.empty()) {
        bool window = false;
        for (const auto &entry : built.plan.plan().nodes())
            window = window || entry.second->kind() == p::PhysicalNodeKind::Window;
        check(window,"outer Window was absorbed into the private grouping domain");
    }
    auto prepared = p::prepare_physical_plan(std::move(built.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    auto lowered = p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if(!request.node.regions.empty() && std::any_of(request.node.outputs.front().columns.begin(),
                request.node.outputs.front().columns.end(),[](const auto &column){return column.role==p::ValueRole::AggregateState;})) {
            auto forged=request;forged.selected_node.reset();
            bool rejected=false;
            try{(void)encode_native_region(*built.session,forged);}
            catch(const p::InvalidPhysicalPlan &){rejected=true;}
            check(rejected,"state region omitted its selected snapshot");
        }
        auto encoded = encode_native_region(*built.session,request);
        if (request.kind == p::PhysicalNodeKind::SharedBoundary || request.kind == p::PhysicalNodeKind::SharedRead) {
            const bool private_value = std::any_of(request.node.outputs.front().columns.begin(),
                request.node.outputs.front().columns.end(), [](const auto &column) {
                    return column.role == p::ValueRole::AggregateState || column.role == p::ValueRole::NativeValue;
                });
            if (private_value) check(!encoded.fragment.state_codec,
                "shared carrier projection decoded and re-encoded private values");
        }
        return encoded;
    });
    validate_plan(lowered.execution);
}
} // namespace lemo::test
