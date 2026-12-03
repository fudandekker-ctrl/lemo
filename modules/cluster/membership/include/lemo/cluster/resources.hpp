#pragma once
#include "lemo/protocol/remote_task.hpp"
#include <functional>
#include <optional>
#include <memory>

namespace lemo {
class SchedulingOfferBatch;
// A registration is a membership generation, distinct from a process incarnation.
struct SchedulingWorker {
    Endpoint endpoint;
    std::string incarnation, registration;
    uint32_t slots = 0;
    bool task_status_updates = false;
    // Immutable within an incarnation; zero means capability is unknown.
    uint32_t task_protocol = 0;
    std::string worker_id = {}; // Diagnostic identity from Registry, not a reservation key.
    uint32_t scan_preparation_protocol = 0;
    uint32_t task_result_protocol = 0;
    uint32_t task_definition_protocol = 0;
    uint32_t broadcast_metadata_protocol = 0;
    uint32_t remote_protocol = 0;
    std::string root_lock_identity = {}, boot_sequence_id = {};
    uint64_t boot_generation = 0;
    // Raw registration capability; immutable within this incarnation.
    // Zero remains unknown/unsupported and never implies lease support.
    uint32_t result_lease_protocol = 0;
};
// Query-local scheduling view; membership authority remains in ClusterRegistry.
struct SchedulingCandidate {
    SchedulingWorker worker;
    bool available = false;
    uint32_t occupied = 0;
};

// Cluster-owned resource boundary. Callbacks must outlive the coordinator.
// reserve/release are identity-based and idempotent; accept fences publication
// against registration replacement. Unknown completion retains its reservation.
struct SchedulingHooks {
    std::function<std::vector<SchedulingWorker>()> discover;
    std::function<bool(const SchedulingWorker &, const TaskIdentity &)> reserve;
    std::function<void(const SchedulingWorker &, const TaskIdentity &)> release;
    std::function<bool(const SchedulingWorker &)> valid;
    std::function<bool(const SchedulingWorker &, const std::function<void()> &)> accept;
    std::function<void(const SchedulingWorker &, const std::string &, bool)> finish_query;
    std::function<bool(const SchedulingWorker &, const TaskIdentity &)> can_reserve = {};
    // TaskSet summaries and grant diagnostics contain no per-Task candidate copies.
    std::function<void(uint32_t, uint64_t, size_t)> task_set_pending = {};
    std::function<void(const TaskIdentity &, const SchedulingWorker &, uint64_t, uint64_t)> dispatched = {};
    std::function<std::optional<size_t>(SchedulingOfferBatch &, size_t, const TaskIdentity &)> place_offers = {};
    // Spark FIFO priority: query admission ticket, then Stage ID.
    uint64_t priority = 0;
    // Shared resource domain: one offer snapshot per central scheduling round.
    // The token is only compared, never dereferenced; its owner must outlive hooks.
    const void *resource_domain = nullptr;
    std::function<std::vector<SchedulingCandidate>()> offers = {};
    // Versioned, atomic membership view. A missing value means unchanged; the
    // caller owns its version. Includes draining/updating registrations as
    // unavailable so their live output ownership is not mistaken for loss.
    std::function<std::optional<std::vector<SchedulingCandidate>>(uint64_t &)> membership_snapshot = {};
    // Subscribe before the initial snapshot. Wake only; token owns registration.
    std::function<std::shared_ptr<void>(std::function<void()>)> subscribe_changes = {};
    // Confirmed remote termination, unlike abandoning a local reservation.
    // The sequence fences inventory captured before termination; zero is legacy.
    // Does not select output or renew membership. Optional for static backends.
    std::function<void(const SchedulingWorker &, const TaskIdentity &, uint64_t)> completed = {};
    std::string request_id = {}, master_session = {}; // Advisory correlation only.
    std::string trace_parent = {}; // Observation only, retained across query dispatch.
};

} // namespace lemo
