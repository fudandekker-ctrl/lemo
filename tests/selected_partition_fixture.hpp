#pragma once
#include "cspark/protocol/task.hpp"
#include <set>
#include <stdexcept>

namespace cspark::test {
inline void check_selection(bool condition, const char *reason) {
    if (!condition) throw std::invalid_argument(reason);
}
inline std::vector<TaskInput> selected_partition(const std::vector<ResultManifest> &selected, uint32_t partition) {
    check_selection(!selected.empty(), "no selected producer results");
    std::set<std::pair<uint32_t, uint32_t>> producers;
    const auto &query = selected.front().identity.query_id;
    const auto stage = selected.front().identity.stage_id;
    std::vector<TaskInput> inputs;
    for (const auto &result : selected) {
        check_selection(result.identity.query_id == query && result.identity.stage_id == stage &&
                result.operation == TaskOperation::LocalPlan,
                "incompatible producer result");
        check_selection(producers.insert({result.identity.stage_id, result.identity.task_id}).second,
                "multiple attempts selected for one producer");
        size_t matches = 0;
        for (const auto &file : result.outputs) {
            if (file.port == 0 && file.partition == partition) {
                inputs.push_back({file.path, file.bytes});
                ++matches;
            }
        }
        check_selection(matches == 1, "missing/duplicate selected partition");
    }
    return inputs;
}
} // namespace cspark::test
