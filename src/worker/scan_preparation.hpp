#pragma once
#include "cspark/worker/shuffle_io.hpp"
#include "shuffle_inputs.hpp"

namespace cspark::worker_detail {
void prepare_optional_scan_inputs(const RemoteTask &, BroadcastInputCache &, ShuffleReadBudget &,
    const std::shared_ptr<ShuffleTaskInputs> &, const std::function<void()> &,
    const LogContext &, const LocalShuffleInputResolver & = {});
} // namespace cspark::worker_detail
