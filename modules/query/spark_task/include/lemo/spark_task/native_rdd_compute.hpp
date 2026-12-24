#pragma once
#include "lemo/common/schema.hpp"
#include "lemo/rdd/iterator.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include <memory>
#include <optional>

namespace duckdb { class DataChunk; }
namespace lemo {
class TaskContext;
class NativeRDDTaskServices;

// A direct-RDD Task consumes this already checked native computation. No plan,
// expression, Root, Borrow, owner callback or compilation session is retained.
// Input location resolution and Task lifetime remain with the existing services.
class NativeRDDSealedCompute final {
public:
    enum class Input { None, FixedSource };
    static std::shared_ptr<const NativeRDDSealedCompute> prepare(
        std::shared_ptr<const TaskComputationBase>, Input, uint32_t source_port, StorageSchema,
        std::optional<uint32_t> region_recipe_partitions = {});
    const std::shared_ptr<const TaskComputationBase> &computation() const noexcept { return computation_; }
    Input input() const noexcept { return input_; }
    uint32_t source_port() const noexcept { return source_port_; }
    const StorageSchema &output_schema() const noexcept { return output_schema_; }
    std::optional<uint32_t> region_recipe_partitions() const noexcept { return region_recipe_partitions_; }

    // Partition identity and the original direct-compute support domain are
    // checked by the real RDD core before entering this native-only body.
    std::shared_ptr<Iterator<duckdb::DataChunk>> execute(TaskContext &,
        std::shared_ptr<const NativeRDDTaskServices>,
        std::optional<NativeFixedInputUris> selected = {},
        std::optional<uint32_t> collection_partition = {}, std::optional<uint32_t> range_partition = {},
        std::optional<uint32_t> input_partition = {}, std::optional<uint32_t> region_partition = {}) const;
private:
    NativeRDDSealedCompute(std::shared_ptr<const TaskComputationBase>, Input, uint32_t, StorageSchema,
        std::optional<uint32_t>, uint32_t) noexcept;
    const std::shared_ptr<const TaskComputationBase> computation_;
    const Input input_;
    const uint32_t source_port_;
    const StorageSchema output_schema_;
    const std::optional<uint32_t> region_recipe_partitions_;
    const uint32_t region_recipe_identity_;
};
} // namespace lemo
