#include "cspark/common/partition_rows.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
PartitionRowSplitter::PartitionRowSplitter(uint32_t partitions, uint32_t max_rows)
    : partitions_(partitions), max_rows_(max_rows) {
    if (!partitions || !max_rows) throw std::invalid_argument("partition splitter requires positive capacities");
    row_partitions_.resize(max_rows);
    rows_.resize(max_rows);
    offsets_.resize(static_cast<size_t>(partitions) + 1);
    positions_.resize(partitions);
}
void PartitionRowSplitter::begin(const void *input, uint32_t count) {
    ready_ = false;
    if (count > max_rows_ || (count && !input)) throw std::invalid_argument("invalid partition batch");
    std::fill(offsets_.begin(), offsets_.end(), 0);
}
void PartitionRowSplitter::split_hashes(const uint64_t *hashes, uint32_t count) {
    begin(hashes, count);
    for (uint32_t row = 0; row < count; ++row) {
        const auto partition = static_cast<uint32_t>(hashes[row] % partitions_);
        row_partitions_[row] = partition;
        ++offsets_[partition + 1];
    }
    group(count);
}
void PartitionRowSplitter::split_partitions(const int64_t *partitions, uint32_t count,const uint32_t *selection) {
    begin(partitions, count);
    for (uint32_t row = 0; row < count; ++row) {
        const auto value=partitions[selection?selection[row]:row];
        if (value < 0 || static_cast<uint64_t>(value) >= partitions_)
            throw std::invalid_argument("partition ID outside layout");
        const auto partition = static_cast<uint32_t>(value);
        row_partitions_[row] = partition;
        ++offsets_[partition + 1];
    }
    group(count);
}
void PartitionRowSplitter::group(uint32_t count) {
    // Adapt DuckDB v2.0.0 PartitionedColumnData::BuildPartitionSel: count,
    // prefix offsets, then one stable selection vector. No payload copies.
    for (uint32_t partition = 0; partition < partitions_; ++partition) {
        offsets_[partition + 1] += offsets_[partition];
        positions_[partition] = offsets_[partition];
    }
    for (uint32_t row = 0; row < count; ++row)
        rows_[positions_[row_partitions_[row]]++] = row;
    ready_ = true;
}
PartitionRowSelection PartitionRowSplitter::selection(uint32_t partition) {
    if (!ready_) throw std::logic_error("partition selection requires a successful split");
    if (partition >= partitions_) throw std::out_of_range("partition selection outside layout");
    return {rows_.data() + offsets_[partition], offsets_[partition + 1] - offsets_[partition]};
}
} // namespace cspark
