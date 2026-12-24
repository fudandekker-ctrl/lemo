#pragma once
#include "lemo/common/cancelled.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/compilation/adaptive_diagnostics.hpp"

namespace lemo::detail {
// Stack-local evidence for one returned SourceReplan. Never hold the proposal
// or any planning roots past the coordinator's existing admission turn.
struct SourceProposalTrace {
    uint64_t sequence;
    AdaptiveDecisionDiagnostic admission;
    SourceProposalReview review;
    bool adds_broadcast = false;
    const char *step = "prepare";
    const char *reason = nullptr;
    const char *installation = "not_installed";
    bool receipt = false;

    template<class WorkerCheck, class SourceCheck>
    bool check_admission(WorkerCheck worker, SourceCheck source) {
        step = "worker_check";
        const bool supported = worker();
        step = "source_check";
        const bool valid = supported && source();
        step = "recheck";
        if (!supported) reason = "worker-capability-rejected";
        else if (!valid) reason = "source-validation-rejected";
        return valid;
    }

    void begin_receipt(bool prepared, bool installed) noexcept {
        if (installed) installation = "installed";
        else if (prepared) reason = "aborted-before-write";
        else if (!reason) reason = admission.outcome;
        step = "receipt";
    }
};

// A failing diagnostic sink must not replace either the receipt or the
// exception that caused this proposal to leave the coordinator.
template<class Apply, class Emit>
bool observe_source_proposal(bool enabled, uint64_t &sequence, Apply &&apply, Emit &&emit) {
    if (!enabled) return apply(static_cast<SourceProposalTrace *>(nullptr));
    SourceProposalTrace trace{};
    trace.sequence = ++sequence;
    auto report = [&](const char *status) noexcept {
        capture_log([&] { emit(trace, status); });
    };
    try {
        const bool installed = apply(&trace);
        report("completed");
        return installed;
    } catch (const Cancelled &) {
        report("cancelled");
        throw;
    } catch (...) {
        report("failed");
        throw;
    }
}
} // namespace lemo::detail
