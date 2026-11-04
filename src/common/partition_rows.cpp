#include "cspark/common/partition_rows.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
PartitionRowSplitter::PartitionRowSplitter(uint32_t partitions, uint32_t max_rows, bool dense_fallback)
    : partitions_(partitions), max_rows_(max_rows), dense_fallback_(dense_fallback) {
    if (!partitions || !max_rows) throw std::invalid_argument("partition splitter requires positive capacities");
    row_partitions_.resize(max_rows);
    rows_.resize(max_rows);
    offsets_.resize(static_cast<size_t>(partitions) + 1);
    positions_.resize(partitions);
    counts_.resize(partitions);
}
void PartitionRowSplitter::begin(const void *input, uint32_t count) {
    ready_ = false;
    if (count > max_rows_ || (count && !input)) throw std::invalid_argument("invalid partition batch");
    for(auto partition:active_)counts_[partition]=0;
    active_.clear();
}
void PartitionRowSplitter::split_hashes(const uint64_t *hashes, uint32_t count) {
    begin(hashes, count);
    for (uint32_t row = 0; row < count; ++row) {
        const auto partition = static_cast<uint32_t>(hashes[row] % partitions_);
        row_partitions_[row] = partition;
        if(!counts_[partition]++)active_.push_back(partition);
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
        if(!counts_[partition]++)active_.push_back(partition);
    }
    group(count);
}
void PartitionRowSplitter::group(uint32_t count) {
    // Adapt DuckDB v2.0.0 PartitionedColumnData::BuildPartitionSel: count,
    // prefix offsets, then one stable selection vector. No payload copies.
    bool ordered=true;
    const auto used=active_.size();
    if(dense_fallback_) {
        const auto *ids=active_.data();
        for(size_t i=1;i<used;++i)if(ids[i-1]>ids[i]){ordered=false;break;}
    }
    if(dense_fallback_ && ordered) {
        // No sort or full-domain scan for already ordered first-touch buckets.
    } else if(dense_fallback_ && used>partitions_/4) {
        // offsets_ is scratch until prefix construction below. Fill plain row
        // IDs without per-entry vector growth, then copy the stable sequence.
        auto *begin=offsets_.data(),*out=begin;
        const auto *counts=counts_.data();
        for(uint32_t partition=0;partition<partitions_;++partition)
            if(counts[partition])*out++=partition;
        active_.assign(begin,out);
    } else std::sort(active_.begin(),active_.end());
    uint32_t offset=0;
    for(auto partition:active_) {
        offsets_[partition]=offset;positions_[partition]=offset;
        offset+=counts_[partition];
    }
    for (uint32_t row = 0; row < count; ++row)
        rows_[positions_[row_partitions_[row]]++] = row;
    ready_ = true;
}
PartitionRowSelection PartitionRowSplitter::selection(uint32_t partition) {
    if (!ready_) throw std::logic_error("partition selection requires a successful split");
    if (partition >= partitions_) throw std::out_of_range("partition selection outside layout");
    return {rows_.data() + (counts_[partition]?offsets_[partition]:0), counts_[partition]};
}
} // namespace cspark
