#pragma once
#include <duckdb/common/types/data_chunk.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"

namespace lemo {
uint64_t native_range_sample_seed(const NativeRangeSampleSpec &, uint32_t partition);
// A batch adapter around DuckDB's own bounded ReservoirSample. The engine
// owns selection, storage and the tuples-seen counter; this adapter only adds
// the fixed partition/count metadata required by the RangePartitioner action.
class NativeRangeSampleState {
public:
    NativeRangeSampleState(duckdb::ClientContext &, const NativeRangeSampleSpec &, uint32_t partition);
    ~NativeRangeSampleState();
    void append(duckdb::DataChunk &keys);
    duckdb::unique_ptr<duckdb::DataChunk> next();
    duckdb::unique_ptr<duckdb::DataChunk> decorate(duckdb::DataChunk &keys) const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
constexpr uint32_t native_range_sample_size = 1024;
duckdb::LogicalType native_range_bounds_type(uint32_t buckets);
NativeLogicalPlan native_sampled_range_plan(duckdb::Connection &, const NativeRangeContract &,
    const std::vector<NativeFragmentSource> &);
void route_native_sampled_range_batch(duckdb::DataChunk &, size_t width, uint32_t buckets, duckdb::Vector &);
void route_native_range_map_batch(duckdb::DataChunk &, size_t width, const NativeRangeMapSpec &, duckdb::Vector &);
bool native_range_type(const duckdb::LogicalType &type);
// Shuffle boundary only: borrowed key/bounds vectors to a batch of partition
// IDs. No scalar-function factory, Value extraction, or row serialization.
void route_native_range_batch(duckdb::DataChunk &input, size_t key, size_t bounds,
    uint32_t buckets, bool descending, bool nulls_first, duckdb::Vector &partitions);
} // namespace lemo
