#pragma once
#include "lemo/common/cancellation.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/master/stage_outputs.hpp"

namespace lemo::master_detail {
class DiskCacheFill {
public:
    DiskCacheFill(DiskCacheGeneration &, const PlanStage &, uint32_t port, int timeout_ms);
    bool eligible() const;
    // Uses only the current results of the completed coordinator Stage.
    bool publish(const std::vector<SelectedStageOutput> &, const CancellationContext &);
    // Called only after the original coordinator cancellation fence.
    void complete();
private:
    DiskCacheGeneration &cache_;
    const PlanStage &stage_;
    uint32_t port_;
    int timeout_ms_;
};
} // namespace lemo::master_detail
