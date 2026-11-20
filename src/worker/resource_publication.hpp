#pragma once
#include "lemo/protocol/worker_resources.hpp"
#include <type_traits>
#include <utility>

namespace lemo::worker_detail {
// Keep the last confirmed view until all persistence steps succeed. The caller
// serializes management updates; persisting must not mutate the current view.
template <class Persist>
void publish_resource_status(WorkerResourceStatus &current, WorkerResourceStatus candidate, Persist &&persist) {
    static_assert(std::is_nothrow_move_assignable<WorkerResourceStatus>::value,
        "resource publication cannot fail after persistence");
    persist(candidate);
    current = std::move(candidate);
}
} // namespace lemo::worker_detail
