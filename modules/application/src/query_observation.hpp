#pragma once

#include "lemo/transport/endpoint.hpp"
#include <chrono>
#include <thread>

namespace lemo::application_detail {
// The accepted query keeps its identity; only an admission-rejected observation
// is repeated. Other failures and an exhausted busy budget remain visible.
template<class Observe>
auto observe_query(Observe observe, std::chrono::steady_clock::duration busy_budget =
    std::chrono::seconds(10)) -> decltype(observe()) {
    const auto deadline = std::chrono::steady_clock::now() + busy_budget;
    for (;;) {
        try {
            return observe();
        } catch (const WorkerBusy &) {
            if (std::chrono::steady_clock::now() >= deadline) throw;
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
}
}
