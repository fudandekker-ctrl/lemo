#pragma once
#include <duckdb/common/types/data_chunk.hpp>
#include "cspark/native_planning/fragment.hpp"

namespace cspark {
constexpr uint32_t native_range_sample_size = 1024;
duckdb::LogicalType native_range_bounds_type(uint32_t buckets);
NativeLogicalPlan native_sampled_range_plan(duckdb::Connection &, const NativeRangeContract &,
    const std::vector<NativeFragmentSource> &);
void route_native_sampled_range_batch(duckdb::DataChunk &, size_t width, uint32_t buckets, duckdb::Vector &);
bool native_range_type(const duckdb::LogicalType &type);
// Shuffle boundary only: borrowed key/bounds vectors to a batch of partition
// IDs. No scalar-function factory, Value extraction, or row serialization.
void route_native_range_batch(duckdb::DataChunk &input, size_t key, size_t bounds,
    uint32_t buckets, bool descending, bool nulls_first, duckdb::Vector &partitions);
} // namespace cspark
