#pragma once
#include "cspark/plan/plan.hpp"
#include <algorithm>
#include <set>

namespace cspark {
// A file selector may use build keys only when this Task consumes the complete
// business broadcast selected for the Join, including after an AQE revision.
inline bool consumes_complete_broadcast(const PlanTask &task, const PlanStage &build,
                                        uint32_t producer_port, uint32_t exchange) {
    if (build.tasks.empty()) return false;
    std::set<uint32_t> expected;
    for (const auto &producer : build.tasks) expected.insert(producer.id);
    return std::any_of(task.input_ports.begin(), task.input_ports.end(), [&](const auto &port) {
        if (port.kind != PartitionReadKind::Broadcast || port.exchange != exchange) return false;
        std::set<uint32_t> producers;
        for (auto index : port.inputs) {
            const auto &input = task.inputs.at(index);
            if (!input.producer || input.producer->stage_id != build.id ||
                input.producer->port != producer_port || input.producer->partition != 0) return false;
            if (input.shuffle) {
                return port.inputs.size() == 1 && input.shuffle->map_begin == 0 &&
                    input.shuffle->map_end == build.tasks.size() && input.shuffle->bucket_end == 1;
            }
            producers.insert(input.producer->task_id);
        }
        return producers == expected;
    });
}
} // namespace cspark
