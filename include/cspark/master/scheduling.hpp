#pragma once
#include "cspark/protocol/remote_task.hpp"
#include <functional>

namespace cspark {
// A registration is a membership generation, distinct from a process incarnation.
struct SchedulingWorker {
    Endpoint endpoint;
    std::string incarnation, registration;
    uint32_t slots = 0;
};
struct SchedulingHooks {
    std::function<std::vector<SchedulingWorker>()> discover;
    std::function<bool(const SchedulingWorker &, const TaskIdentity &)> reserve;
    std::function<void(const SchedulingWorker &, const TaskIdentity &)> release;
    std::function<bool(const SchedulingWorker &)> valid;
    std::function<bool(const SchedulingWorker &, const std::function<void()> &)> accept;
    std::function<void(const SchedulingWorker &, const std::string &, bool)> finish_query;
};

} // namespace cspark
