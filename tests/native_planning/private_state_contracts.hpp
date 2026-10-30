#pragma once
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>

namespace cspark::test {
// Caller supplies an owned nested ROLLUP query. This checks the LP-selected
// boundary and its immutable computation, independently of SQL EXPLAIN labels.
inline void verify_private_state_contracts(const NativeQuery &query, const TableCatalog &tables) {
    namespace p = physical;
    const auto check = [](bool value, const char *message) {
        if (!value) throw std::runtime_error(message);
    };
    auto built = build_native_physical_query(query,tables);
    size_t closures = 0;
    for (const auto &entry : built.plan.plan().nodes()) {
        if (entry.second->kind() != p::PhysicalNodeKind::SingleRegion) continue;
        const auto &node = dynamic_cast<const p::SingleRegionNode &>(*entry.second);
        if (node.parameters().reason != p::SingleRegionReason::ClosedNativeRegion) continue;
        ++closures;
        check(node.parameters().semantic_families == std::vector<std::string>{"grouping_sets_state"},
            "unexpected private state family");
        check(!node.inputs().empty(),"private grouping state has no finite physical input");
        auto changed = node.parameters(); changed.semantic_families = {"unknown_private_state"};
        bool rejected = false;
        try { p::SingleRegionNode invalid(node.description(),changed); }
        catch (const p::InvalidPhysicalPlan &) { rejected = true; }
        check(rejected,"unknown private state family was accepted");
        changed = node.parameters(); changed.closure_reason += " changed";
        p::SingleRegionNode altered(node.description(),changed);
        check(!p::same_region_computation(node,altered),"private state proof was not frozen");
    }
    check(closures != 0,"nested grouping state LP did not select a private boundary");
    if (!query.native_blocks.at(query.native_root-1).windows.empty()) {
        bool window = false;
        for (const auto &entry : built.plan.plan().nodes())
            window = window || entry.second->kind() == p::PhysicalNodeKind::Window;
        check(window,"outer Window was absorbed into the private grouping domain");
    }
    auto prepared = p::prepare_physical_plan(std::move(built.plan));
    auto partitioned = p::lower_physical_partitions(prepared);
    auto lowered = p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.kind == p::PhysicalNodeKind::SingleRegion && request.selected_node) {
            const auto &node = dynamic_cast<const p::SingleRegionNode &>(*request.selected_node);
            if (node.parameters().reason == p::SingleRegionReason::ClosedNativeRegion) {
                check(partitioned.output({node.id(),node.outputs().front().port}).partitions == std::vector<uint32_t>{0},
                    "private grouping-state result is not Single");
                auto forged = request; forged.selected_node.reset();
                bool rejected = false;
                try { (void)encode_native_region(*built.session,forged); }
                catch (const p::InvalidPhysicalPlan &) { rejected = true; }
                check(rejected,"private grouping-state fragment omitted its selected snapshot");
            }
        }
        return encode_native_region(*built.session,request);
    });
    validate_plan(lowered.execution);
}
} // namespace cspark::test
