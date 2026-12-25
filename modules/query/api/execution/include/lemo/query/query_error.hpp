#pragma once
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo {
struct CachePartitionUnavailable final : std::runtime_error {
    uint64_t generation;
    uint32_t partition;
    bool dispatched;
    CachePartitionUnavailable(uint64_t generation, uint32_t partition, bool dispatched = false)
        : std::runtime_error("cache partition unavailable"), generation(generation), partition(partition),
          dispatched(dispatched) {}
};
struct ClusterQueryError : std::runtime_error {
    std::string sqlstate;
    ClusterQueryError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
// The metadata RPC can describe this plan without running a sampling job.
struct RangeSamplingRequired final : ClusterQueryError {
    std::string physical_plan;
    explicit RangeSamplingRequired(std::string plan)
        : ClusterQueryError("0A000", "Range Exchange requires the query's preparation Job executor"),
          physical_plan(std::move(plan)) {}
};
// Only ExplainPlan can present this tree instead of requiring a prepared result.
struct SubqueryPreparationRequired final : ClusterQueryError {
    std::string physical_plan;
    explicit SubqueryPreparationRequired(std::string plan)
        : ClusterQueryError("0A000", "subquery requires the query's preparation Job executor"),
          physical_plan(std::move(plan)) {}
};
} // namespace lemo
