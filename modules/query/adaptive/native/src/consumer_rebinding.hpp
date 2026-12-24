#pragma once
#include "lemo/compilation/adaptive_revision.hpp"

#include <algorithm>
#include <map>
#include <set>
#include <tuple>
#include <utility>

namespace lemo::adaptive_detail {
using ConsumerBlocks = std::set<std::tuple<uint32_t, uint32_t, uint32_t, uint32_t>>;

inline void append_consumer_input(PlanTask &task, PlanInputPort &port, PlanInput &&input) {
    port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
    task.inputs.push_back(std::move(input));
}

// Validated bindings assign each input slot to exactly one port. Rebuild only
// the candidate, consuming the old slots in port order. A refusal discards it.
template <class Rebind>
const char *rebind_consumer_inputs(PlanTask &task, Rebind &&rebind) {
    std::vector<PlanInput> inputs;
    inputs.swap(task.inputs);
    task.inputs.reserve(inputs.size());
    std::vector<uint32_t> slots;
    for (auto &port : task.input_ports) {
        slots.swap(port.inputs);
        port.inputs.clear();
        port.inputs.reserve(slots.size());
        ConsumerBlocks unique;
        for (auto slot : slots) {
            if (const auto *error = rebind(port, inputs.at(slot), unique)) return error;
        }
    }
    return nullptr;
}

struct MapDomain {
    uint32_t count = 0;
    uint32_t first_task = 0;
};

// A complete shared read is anchored at the smallest Task ID, independent
// of reducer order. Zero mappers use the reserved zero anchor.
inline MapDomain map_domain(const PlanStage &stage) {
    if (stage.tasks.empty()) return {};
    const auto first = std::min_element(stage.tasks.begin(), stage.tasks.end(),
        [](const auto &a, const auto &b) { return a.id < b.id; });
    return {static_cast<uint32_t>(stage.tasks.size()), first->id};
}

// Check the old range before scanning any replacement Tasks.
inline bool covers_all_maps(const PlanInput &input, size_t count) {
    return input.shuffle && !input.shuffle->map_begin && input.shuffle->map_end == count;
}

inline void bind_full_map_read(PlanInput &input, const MapDomain &maps) {
    input.shuffle->map_end = maps.count;
    input.producer->task_id = maps.first_task;
}

using TaskReplacements = std::map<uint32_t, std::vector<uint32_t>>;

// Only split candidates with explicit block consumers need per-Task targets.
// Broadcast and propagated Narrow stages use the revised Stage's own Task list.
bool needs_split_mapping(const ExecutionPlan &plan, const PlanStage &producer);

// On refusal the caller discards the partially rebound candidate.
bool rebind_consumers(const ExecutionPlan &original, AdaptiveResultPlan &candidate, const TaskReplacements &splits);
} // namespace lemo::adaptive_detail
