// Adapted from Spark 4.0.1 ShuffledRowRDD.scala (29434ea766b0fc3c3bf6eaadb43a8f931133649e).
#pragma once
#include <cstdint>
#include <stdexcept>
#include <optional>
namespace cspark::execution {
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
inline void require_single_coalesced_spec(const ShufflePartitionSpec &spec) {
    const auto *range = dynamic_cast<const CoalescedPartitionSpec *>(&spec);
    if (!range || range->start_reducer_index != 0 || range->end_reducer_index != 1)
        throw std::invalid_argument("native Gather requires ordinary CoalescedPartitionSpec [0,1)");
}
} // namespace cspark::execution
