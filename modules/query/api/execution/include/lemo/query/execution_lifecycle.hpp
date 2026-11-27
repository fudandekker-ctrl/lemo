#pragma once
#include <string>

namespace lemo {
struct SchedulingWorker;
// Opaque resource lifecycle attachment: no table/transaction identity enters plans.
class ExecutionLifecycle {
public:
    virtual ~ExecutionLifecycle() = default;
    virtual void bind(const std::string &query) = 0;
    virtual void before_dispatch(const SchedulingWorker &) = 0;
    virtual void execution_started() = 0;
    virtual void local_drained() = 0;
    virtual void finish(bool success) = 0;
};
} // namespace lemo
