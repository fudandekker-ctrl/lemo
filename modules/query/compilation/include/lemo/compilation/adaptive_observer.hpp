#pragma once
#include "lemo/compilation/adaptive_revision.hpp"
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace lemo {
// Borrowed numeric view produced by the concrete query-stage observer. The
// actual current selected snapshot remains the only validity authority.
struct AdaptiveShuffleStatistics {
    std::shared_ptr<const Materialization> source;
    uint32_t port = 0;
    std::shared_ptr<const std::vector<uint64_t>> bucket_bytes;
};
// Calls are serialized, synchronous, nonblocking and nonreentrant. Notifications
// are hints; consumers must request statistics from a fresh current snapshot.
class AdaptiveMaterializationObserver {
public:
    virtual ~AdaptiveMaterializationObserver() = default;
    virtual void completed(uint32_t stage, std::shared_ptr<const Materialization>) = 0;
    virtual void invalidated(const TaskIdentity &, const std::string &) = 0;
    virtual std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
        std::shared_ptr<const Materialization> current, uint32_t port) = 0;
    // A source controller owns decisions for its query as a whole. None means
    // keep the current plan, never fall through to native rule selection.
    virtual bool source_controls_replanning() const noexcept { return false; }
    // A resolved receipt can release queued completions and expose another
    // source candidate at this same unstarted Stage fence. No readiness or
    // output selection is inferred by this owner-local observation.
    virtual bool source_revision_pending(uint32_t) { return false; }
    virtual bool validate_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const ExecutionPlanSnapshot>,
        SourceProposalReview * = nullptr) { return true; }
    virtual std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(
        std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t, uint32_t) {
        throw std::logic_error("source adaptive revision provider unavailable");
    }
    // Candidate preparation is provisional. Source adapters keep their last
    // admitted plan until this outcome; Worker rejection is not source adoption.
    // Called after native commit on success, so errors cannot undo installation.
    virtual void finish_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const ExecutionPlanSnapshot>, bool) {
        throw std::logic_error("source adaptive revision outcome provider unavailable");
    }
    virtual void close(std::exception_ptr error) = 0;
};
} // namespace lemo
