#pragma once
#include "lemo/protocol/remote_task.hpp"
#include "lemo/plan/logical.hpp"
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
using PreparationClock = std::chrono::steady_clock;
using PreparationTime = PreparationClock::time_point;
// An optional extension receives read-only selected-domain snapshots. It has no
// scheduler, OutputTracker mutation, Worker reservation or recovery interface.
// The reader is borrowed for this control turn; it must not be retained or
// invoked from another thread. After adaptive installation the coordinator
// must revalidate the producer and target contracts before using its values.
using SelectedDomainReader = std::function<std::optional<ScanKeyDomain>(uint32_t,uint32_t)>;
struct PartitionScanInput {
    uint32_t producer_stage;
    std::optional<ScanKeyDomain> domain;
    PartitionFileSelector files;
    uint32_t exchange = 0;
};
class ExecutionPreparation {
public:
    virtual ~ExecutionPreparation() = default;
    virtual std::optional<PreparationTime> before_stage(uint32_t,
        const SelectedDomainReader &) = 0;
    virtual std::vector<PartitionScanInput> partition_inputs(uint32_t, const SelectedDomainReader &) const { return {}; }
    virtual std::vector<ScanKeyDomain> scan_inputs(uint32_t, const SelectedDomainReader &) const = 0;
};
using ExecutionPreparationFactory = std::function<std::unique_ptr<ExecutionPreparation>()>;
} // namespace lemo
