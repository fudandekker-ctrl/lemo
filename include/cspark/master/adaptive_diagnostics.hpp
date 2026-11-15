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

namespace cspark {
enum class AdaptiveRule { None, Coalesce, Broadcast, Skew, NonEquiSplit };
enum class AdaptiveCandidateResult { Disabled, NoCandidate, Selected, NotReached };
struct AdaptiveDecisionDiagnostic {
    uint32_t stage = 0;
    bool paired = false;
    std::string coalesce_reason;
    AdaptiveCandidateResult coalesce = AdaptiveCandidateResult::NotReached;
};
} // namespace cspark
