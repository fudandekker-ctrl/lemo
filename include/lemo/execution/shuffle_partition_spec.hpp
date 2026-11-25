// Adapted from Spark 4.0.1 ShuffledRowRDD.scala (29434ea766b0fc3c3bf6eaadb43a8f931133649e).
#pragma once
#include <cstdint>
#include <stdexcept>
#include <optional>
#include <memory>
#include <vector>
namespace lemo::execution {
class ShufflePartitionSpec {
public:
    virtual ~ShufflePartitionSpec() = default;
};
class CoalescedPartitionSpec final : public ShufflePartitionSpec {
public:
    CoalescedPartitionSpec(int32_t start, int32_t end, std::optional<int64_t> size = {})
        : start_reducer_index(start), end_reducer_index(end), data_size(size) {}
    bool operator==(const CoalescedPartitionSpec &other) const {
        return start_reducer_index == other.start_reducer_index && end_reducer_index == other.end_reducer_index &&
            data_size == other.data_size;
    }
    bool operator!=(const CoalescedPartitionSpec &other) const { return !(*this == other); }
    const int32_t start_reducer_index;
    const int32_t end_reducer_index;
    const std::optional<int64_t> data_size;
};
class PartialReducerPartitionSpec final : public ShufflePartitionSpec {
public:
    PartialReducerPartitionSpec(int32_t reducer, int32_t start, int32_t end, int64_t size)
        : reducer_index(reducer), start_map_index(start), end_map_index(end), data_size(size) {}
    const int32_t reducer_index, start_map_index, end_map_index;
    const int64_t data_size;
};
class PartialMapperPartitionSpec final : public ShufflePartitionSpec {
public:
    PartialMapperPartitionSpec(int32_t map, int32_t start, int32_t end)
        : map_index(map), start_reducer_index(start), end_reducer_index(end) {}
    const int32_t map_index, start_reducer_index, end_reducer_index;
};
class CoalescedMapperPartitionSpec final : public ShufflePartitionSpec {
public:
    CoalescedMapperPartitionSpec(int32_t start, int32_t end, int32_t reducers)
        : start_map_index(start), end_map_index(end), num_reducers(reducers) {}
    const int32_t start_map_index, end_map_index, num_reducers;
};
using ShufflePartitionSpecPtr = std::shared_ptr<const ShufflePartitionSpec>;
using PartitionSpecs = std::vector<ShufflePartitionSpecPtr>;
// Rebuild all entries from the four exact immutable source value types. No
// foreign shared owner/deleter or extensible polymorphic payload is retained.
class NativePartitionSpecs final {
public:
    static NativePartitionSpecs create(const PartitionSpecs &specs) {
        PartitionSpecs values;
        for (const auto &spec : specs) {
            if (!spec) throw std::invalid_argument("null ShufflePartitionSpec");
            if (auto p = dynamic_cast<const CoalescedPartitionSpec *>(spec.get())) values.push_back(std::make_shared<const CoalescedPartitionSpec>(*p));
            else if (auto p = dynamic_cast<const PartialReducerPartitionSpec *>(spec.get())) values.push_back(std::make_shared<const PartialReducerPartitionSpec>(*p));
            else if (auto p = dynamic_cast<const PartialMapperPartitionSpec *>(spec.get())) values.push_back(std::make_shared<const PartialMapperPartitionSpec>(*p));
            else if (auto p = dynamic_cast<const CoalescedMapperPartitionSpec *>(spec.get())) values.push_back(std::make_shared<const CoalescedMapperPartitionSpec>(*p));
            else throw std::invalid_argument("unknown ShufflePartitionSpec type");
        }
        return NativePartitionSpecs(std::move(values));
    }
    const PartitionSpecs &get() const { return specs_; }
private:
    explicit NativePartitionSpecs(PartitionSpecs values) : specs_(std::move(values)) {}
    PartitionSpecs specs_;
};
inline bool same_partition_spec(const ShufflePartitionSpec &a, const ShufflePartitionSpec &b) {
    if (auto p = dynamic_cast<const CoalescedPartitionSpec *>(&a)) { auto q = dynamic_cast<const CoalescedPartitionSpec *>(&b); return q && *p == *q; }
    if (auto p = dynamic_cast<const PartialReducerPartitionSpec *>(&a)) { auto q = dynamic_cast<const PartialReducerPartitionSpec *>(&b); return q && p->reducer_index == q->reducer_index && p->start_map_index == q->start_map_index && p->end_map_index == q->end_map_index && p->data_size == q->data_size; }
    if (auto p = dynamic_cast<const PartialMapperPartitionSpec *>(&a)) { auto q = dynamic_cast<const PartialMapperPartitionSpec *>(&b); return q && p->map_index == q->map_index && p->start_reducer_index == q->start_reducer_index && p->end_reducer_index == q->end_reducer_index; }
    if (auto p = dynamic_cast<const CoalescedMapperPartitionSpec *>(&a)) { auto q = dynamic_cast<const CoalescedMapperPartitionSpec *>(&b); return q && p->start_map_index == q->start_map_index && p->end_map_index == q->end_map_index && p->num_reducers == q->num_reducers; }
    return false;
}
inline void require_single_coalesced_spec(const ShufflePartitionSpec &spec) {
    const auto *range = dynamic_cast<const CoalescedPartitionSpec *>(&spec);
    if (!range || range->start_reducer_index != 0 || range->end_reducer_index != 1)
        throw std::invalid_argument("native Gather requires ordinary CoalescedPartitionSpec [0,1)");
}
} // namespace lemo::execution
