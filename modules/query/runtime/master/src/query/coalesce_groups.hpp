#pragma once

#include "lemo/adaptive/materialization.hpp"
#include <map>
#include <set>
#include <stdexcept>

namespace lemo::detail {

// Only the sizing pass borrows materializations. The Coordinator must resolve
// each source pair again before preparing a revision against the current graph.
template <class Lookup>
std::map<std::pair<uint32_t, uint32_t>, uint64_t> coalesce_group_bytes(
        const ExecutionPlanSnapshot &snapshot, const PlanStage &stage, Lookup &&materialization) {
    std::map<std::pair<uint32_t, uint32_t>, uint64_t> groups;
    for (const auto &read : stage.shuffle_reads) {
        if (read.revision || read.tasks.size() < 2) continue;

        // Snapshot validation proves a common Shuffle port/Exchange signature
        // and exact coverage of [0, buckets). Each Exchange has a unique producer.
        const auto *task = snapshot.find_task(stage.id, read.tasks.front());
        if (!task) throw std::runtime_error("network coordinator: missing coalesce Task");
        std::map<uint32_t, std::set<uint32_t>> ports;
        for (const auto &port : task->input_ports) {
            if (port.kind != PartitionReadKind::Shuffle) continue;
            const auto &ref = task->inputs.at(port.inputs.front()).producer.value();
            ports[ref.stage_id].insert(ref.port);
        }
        if (ports.empty() || ports.size() > 2) continue;

        const auto secondary = ports.size() == 2 ? ports.rbegin()->first : UINT32_MAX;
        auto &bytes = groups[{ports.begin()->first, secondary}];
        for (const auto &source : ports) {
            const auto *current = materialization(source.first);
            if (!current) continue;
            const auto &partitions = current->statistics.port_partitions;
            for (auto port : source.second) {
                auto it = partitions.lower_bound({port, 0});
                for (uint32_t bucket = 0; bucket < read.buckets; ++bucket, ++it) {
                    if (it == partitions.end() || it->first != std::make_pair(port, bucket))
                        throw std::runtime_error("network coordinator: missing coalesce partition statistics");
                    if (it->second.stored_bytes > UINT64_MAX - bytes)
                        throw std::runtime_error("network coordinator: coalesce group size overflow");
                    bytes += it->second.stored_bytes;
                }
            }
        }
    }
    return groups;
}

} // namespace lemo::detail
