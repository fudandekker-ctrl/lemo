#pragma once
#include <duckdb/common/types.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <vector>
#include "lemo/common/native_batch_iterator.hpp"

namespace duckdb { class Connection; }
namespace lemo {
class NativePlanningConnection;
// Native backing for the fixed Spark LocalRelation.data contract. Immutable
// after construction; owned buffers and scans remain DuckDB implementations.
// This is a local collection boundary, not an operator-to-operator Task codec.
class NativeLocalRelationData final {
public:
    NativeLocalRelationData(std::shared_ptr<duckdb::Connection> owner,
        duckdb::vector<duckdb::LogicalType> types,
        const std::vector<std::reference_wrapper<duckdb::DataChunk>> &chunks = {});
    NativeLocalRelationData(NativePlanningConnection owner,
        duckdb::vector<duckdb::LogicalType> types,
        const std::vector<std::reference_wrapper<duckdb::DataChunk>> &chunks = {});
    bool has_controlled_native_owner() const noexcept;
    bool shares_backing(const NativeLocalRelationData &) const noexcept;
    const duckdb::vector<duckdb::LogicalType> &types() const;
    duckdb::idx_t row_count() const;
    bool equals(const NativeLocalRelationData &) const;
    std::shared_ptr<const NativeLocalRelationData> slice(uint64_t offset, uint64_t count) const;
    NativeBatchIteratorPtr to_iterator() const;
    // Borrowed chunks are only valid during their callback. Keeping a reference
    // or modifying the chunk/storage is outside this read-only interface.
    // Stop before scanning further batches once this row prefix is covered.
    // The final borrowed view is clipped to the requested row prefix.
    void for_each_chunk(const std::function<void(const duckdb::DataChunk &)> &,
                        std::optional<duckdb::idx_t> row_limit = {}) const;
private:
    struct Impl;
    class Cursor;
    NativeLocalRelationData(std::shared_ptr<const Impl>, uint64_t, uint64_t);
    const std::shared_ptr<const Impl> impl_;
    const uint64_t offset_ = 0;
    const uint64_t count_;
};
} // namespace lemo
