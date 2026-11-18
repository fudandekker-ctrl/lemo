#pragma once
#include "cspark/master/execution_preparation.hpp"
#include "cspark/plan/physical_lowering.hpp"

namespace cspark::runtime_filter {
struct Binding {
    uint32_t producer_stage=0, producer_port=0, key_column=0;
    uint32_t target_stage=0, target_port=0, target_column=0;
    std::optional<PartitionFileSelector> partition_files;
    uint32_t exchange=0;
};
struct SourceBinding {
    physical::SourceId source;
    NativeTaskSource proxy;
    std::vector<uint32_t> output_to_source_column;
};
ExecutionPreparationFactory compile_preparation(const physical::PhysicalPlan &, const physical::LoweringResult &,
    const std::vector<physical::RuntimeFilterCandidate> &, const std::vector<SourceBinding> &, const PartitionFileSelectors & = {}, bool row_filters = true);
// Constructed by the compiler after native proof, Stage mapping and cycle
// checks. It is query-local and does not replace the fixed execution graph.
ExecutionPreparationFactory make_preparation(std::vector<Binding>, std::chrono::milliseconds wait = std::chrono::milliseconds(100));
} // namespace cspark::runtime_filter
