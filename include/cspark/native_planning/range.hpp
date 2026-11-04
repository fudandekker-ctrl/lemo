#pragma once
#include <duckdb/common/types/data_chunk.hpp>

namespace cspark {
bool native_range_type(const duckdb::LogicalType &type);
// Shuffle boundary only: borrowed key/bounds vectors to a batch of partition
// IDs. No scalar-function factory, Value extraction, or row serialization.
void route_native_range_batch(duckdb::DataChunk &input, size_t key, size_t bounds,
    uint32_t buckets, bool descending, bool nulls_first, duckdb::Vector &partitions);
} // namespace cspark
