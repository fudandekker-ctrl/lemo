#pragma once
#include "cspark/protocol/remote_task.hpp"
#include <functional>
#include <optional>

namespace cspark {
class SchedulingOfferBatch;
// A registration is a membership generation, distinct from a process incarnation.
struct SchedulingWorker {
    Endpoint endpoint;
    std::string incarnation, registration;
    uint32_t slots = 0;
    bool task_status_updates = false;
};
// Query-local scheduling view; membership authority remains in ClusterRegistry.
struct SchedulingCandidate {
    SchedulingWorker worker;
    bool available = false;
    uint32_t occupied = 0;
};

// FIFO precedence is decided with capacity under the ledger lock. Failed
// registrations are excluded; newly joined generations are eligible by default.
struct SchedulingPredecessor {
    TaskIdentity identity;
    std::vector<SchedulingWorker> unavailable;
};
// Borrowed synchronous traversal: false stops at the first rejected predecessor.
// The resource owner calls the view while holding its reservation lock. Neither
// callback may retain references, perform I/O, or re-enter the queue/ledger.
using SchedulingPredecessorCheck = std::function<bool(const TaskIdentity &, const std::vector<SchedulingWorker> &)>;
using SchedulingPredecessorView = std::function<bool(const SchedulingPredecessorCheck &)>;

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
    // Optional shared-queue boundary, installed by the persistent query service.
    std::function<void(const TaskIdentity &, const std::vector<SchedulingCandidate> &)> ready = {};
    std::function<void(const TaskIdentity &)> withdraw = {};
    std::function<std::optional<size_t>(const std::vector<SchedulingCandidate> &, size_t, const TaskIdentity &)> place = {};
    std::function<bool(const SchedulingWorker &, const TaskIdentity &, const std::vector<SchedulingPredecessor> &)> reserve_prioritized = {};
    // Publish one immutable resource view for a batch of ready tasks. The
    // per-task hook remains available to independent/compatibility callers.
    std::function<void(const std::vector<TaskIdentity> &, const std::vector<SchedulingCandidate> &)> ready_batch = {};
    // Reuse one control turn's resource offers; the queue still reserves only
    // the exact Attempt being admitted, through the authoritative ledger.
    std::function<std::optional<size_t>(SchedulingOfferBatch &, size_t, const TaskIdentity &)> place_offers = {};
    // Prefer short-circuit traversal over materializing every predecessor.
    // Precedence and reservation still share the same authoritative lock.
    std::function<bool(const SchedulingWorker &, const TaskIdentity &, const SchedulingPredecessorView &)> reserve_prioritized_view = {};
    // Versioned, atomic membership view. A missing value means unchanged; the
    // caller owns its version. Includes draining/updating registrations as
    // unavailable so their live output ownership is not mistaken for loss.
    std::function<std::optional<std::vector<SchedulingCandidate>>(uint64_t &)> membership_snapshot = {};
};

} // namespace cspark
