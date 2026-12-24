#pragma once
#include "lemo/plan/source_partitions.hpp"
#include "lemo/plan/plan.hpp"

namespace lemo::physical {
std::string fixed_source_uri(const std::string &location);
// Append the already selected fixed partition to existing input vectors.
// The caller owns the domain and has validated the complete split set. This
// preserves its occurrence order and original slices; it never resolves files,
// splits a domain, assigns a port/ID, or constructs a Task/Stage. Existing vector
// offsets are retained. Exceptions and partial mutation follow Stage lowering's
// original append behavior; failed compilation must not publish that Task.
void append_fixed_source_inputs(std::vector<PlanInput> &inputs, std::vector<PlanInputPort> &ports,
    SourcePartitionDomain source, const PhysicalSourcePartition &split,
    const StorageSchema &parquet_read_schema, uint32_t native_port);
} // namespace lemo::physical
