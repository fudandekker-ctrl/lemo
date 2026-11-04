#pragma once
#include <cstdint>
#include <vector>

namespace cspark {
enum class PartitionWriteMode { Immediate, Buffered };
struct PartitionRowSelection {
    // Borrowed until the next split or destruction. Consumers must not modify
    // indices; mutable pointer permits zero-copy selection API adapters.
    uint32_t *rows = nullptr;
    uint32_t count = 0;
};
// Batch-local routing of row references, not an RDD partition or data buffer.
// Hash values are supplied by the value-semantic adapter; this class never
// interprets values, NULLs, engine vectors, storage formats or task identities.
class PartitionRowSplitter {
public:
    PartitionRowSplitter(uint32_t partitions, uint32_t max_rows, bool dense_fallback = true);
    void split_hashes(const uint64_t *hashes, uint32_t count);
    // Already planned Range bucket IDs; optional borrowed source selection.
    // No sampling or range-bound computation; selected indices must be valid.
    void split_partitions(const int64_t *partitions, uint32_t count, const uint32_t *selection = nullptr);
    PartitionRowSelection selection(uint32_t partition);
    const std::vector<uint32_t> &active_partitions() const {return active_;}
private:
    void begin(const void *input, uint32_t count);
    void group(uint32_t count);
    uint32_t partitions_, max_rows_;
    bool ready_ = false, dense_fallback_;
    std::vector<uint32_t> row_partitions_, rows_, offsets_, positions_, counts_, active_;
};
} // namespace cspark
