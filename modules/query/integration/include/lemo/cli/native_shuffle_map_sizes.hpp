#pragma once
#include "lemo/adaptive/materialization.hpp"
#include "lemo/execution/adaptive/shuffle_partitions_util.hpp"
#include <map>
#include <optional>
#include <stdexcept>
namespace lemo {
// Derived numbers only. No shared manifest/control block, Attempt identity,
// file, lease, graph reference or output-selection capability is retained.
// The observer authenticates the current complete Materialization before
// calling create. Map slots follow the original producer layout, not arrival
// order or sorted Task IDs. Missing records stay distinct from known zeroes.
class NativeShuffleMapSizes final {
public:
    static NativeShuffleMapSizes create(const Materialization &source, const std::vector<uint32_t> &map_tasks,
            uint32_t port, int32_t reducers) {
        if (reducers < 0 || map_tasks.size() > size_t(INT32_MAX)) throw std::invalid_argument("native map-size domain exceeds Spark Int");
        std::map<uint32_t, size_t> indices;
        for (size_t i = 0; i < map_tasks.size(); ++i)
            if (!indices.emplace(map_tasks[i], i).second) throw std::invalid_argument("duplicate producer map slot");
        std::vector<std::optional<std::map<int32_t, int64_t>>> sizes(map_tasks.size());
        for (const auto &manifest : source.blocks.producers) {
            if (!manifest) throw std::invalid_argument("null selected map manifest");
            const auto found = indices.find(manifest->identity.task_id);
            if (found == indices.end() || sizes[found->second]) throw std::invalid_argument("foreign or duplicate selected map");
            auto &values = sizes[found->second].emplace();
            uint64_t count = 0;
            for (const auto &file : manifest->outputs) if (file.port == port) {
                if (file.partition >= uint32_t(reducers) || source.blocks.is_empty(manifest->identity.task_id, port, file.partition))
                    throw std::invalid_argument("selected map block differs from reducer layout");
                if (!values.emplace(static_cast<int32_t>(file.partition), execution::adaptive::spark_long(file.bytes)).second)
                    throw std::invalid_argument("duplicate selected map block");
                ++count;
            }
            if (const auto *empty = source.blocks.empty_buckets(manifest->identity.task_id)) {
                if (const auto p = empty->ports().find(port); p != empty->ports().end()) {
                    if (p->second.buckets != uint32_t(reducers)) throw std::invalid_argument("empty bucket layout differs");
                    count += p->second.count;
                }
            }
            if (count != uint32_t(reducers)) throw std::invalid_argument("incomplete selected map reducer layout");
        }
        return NativeShuffleMapSizes(reducers, std::move(sizes));
    }
    std::vector<int64_t> for_reducer(int32_t reducer) const {
        if (reducer < 0 || reducer >= reducers_) throw std::out_of_range("native Shuffle reducer outside source layout");
        std::vector<int64_t> result;
        for (const auto &map : sizes_) {
            if (!map) result.push_back(-1);
            else { const auto found = map->find(reducer); result.push_back(found == map->end() ? 0 : found->second); }
        }
        return result;
    }
private:
    NativeShuffleMapSizes(int32_t reducers, std::vector<std::optional<std::map<int32_t, int64_t>>> sizes)
        : reducers_(reducers), sizes_(std::move(sizes)) {}
    int32_t reducers_;
    std::vector<std::optional<std::map<int32_t, int64_t>>> sizes_;
};
} // namespace lemo
