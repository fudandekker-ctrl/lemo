#pragma once
#include "lemo/worker/server.hpp"

namespace lemo {
class WorkerRegistration {
public:
    WorkerRegistration(Endpoint coordinator, WorkerServer &worker, int interval_ms = 10000);
    ~WorkerRegistration();
    WorkerRegistration(const WorkerRegistration &) = delete;
    WorkerRegistration &operator=(const WorkerRegistration &) = delete;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
