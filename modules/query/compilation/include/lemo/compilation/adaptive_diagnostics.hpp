#pragma once
#include <array>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <optional>
#include <ostream>
#include <vector>
#include <string>
#include <iomanip>

namespace lemo {
struct SourceProposalReview {
    struct Side {
        uint64_t stage = 0, port = 0, generation = 0, nonempty = 0, buckets = 0;
    };
    const char *decision = "not_run";
    const char *reason = "validation_not_completed";
    uint64_t elapsed_us = 0;
    double threshold = 0;
    Side probe, build;
};

enum class AdaptiveRule { None, Coalesce, Broadcast, Skew, NonEquiSplit, SourceReplan, LocalRead };
enum class AdaptiveCandidateResult { Disabled, NoCandidate, Selected, NotReached };
struct AdaptiveDecisionDiagnostic {
    uint32_t stage = 0;
    bool paired = false;
    std::string coalesce_reason;
    AdaptiveCandidateResult coalesce = AdaptiveCandidateResult::NotReached;
    const char *broadcast_reason = "not-reached";
    const char *skew_reason = "not-reached";
    const char *outcome = "no-candidate";
    AdaptiveRule candidate = AdaptiveRule::None;
    std::optional<uint32_t> build_port;
    std::optional<std::array<uint64_t,2>> join_input_bytes, skew_thresholds;
    std::array<uint32_t,2> join_input_stages{}, join_output_ports{};
    std::optional<uint64_t> probe_tasks, broadcast_replication_bytes, skew_extra_replication_bytes;
};
} // namespace lemo
