#pragma once
#include "cspark/protocol/remote_task.hpp"
#include "cspark/master/optional_preparation.hpp"
#include <functional>
#include <memory>

namespace cspark {
// An optional extension receives read-only selected-domain snapshots. It has no
// scheduler, OutputTracker mutation, Worker reservation or recovery interface.
// The reader is borrowed for this control turn; it must not be retained or
// invoked from another thread or after an adaptive plan installation.
using SelectedDomainReader = std::function<std::optional<ScanKeyDomain>(uint32_t,uint32_t)>;
class ExecutionPreparation {
public:
    virtual ~ExecutionPreparation() = default;
    virtual std::optional<OptionalPreparation::Time> before_stage(uint32_t,
        const SelectedDomainReader &) = 0;
    virtual std::vector<ScanKeyDomain> scan_inputs(uint32_t, const SelectedDomainReader &) const = 0;
};
using ExecutionPreparationFactory = std::function<std::unique_ptr<ExecutionPreparation>()>;
} // namespace cspark
