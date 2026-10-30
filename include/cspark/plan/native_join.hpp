#pragma once
#include "cspark/plan/logical.hpp"
#include <array>
#include <functional>
#include <optional>
#include <string>

namespace cspark {
struct NativeJoinSideFacts {
    uint32_t port = 0;
    std::optional<TableStatistics> statistics;
    bool build_allowed = false;
};
// Actual bound child order, not SQL aliases. Statistics describe the complete
// fixed source bag; they do not claim predicate selectivity or in-memory size.
struct NativeJoinFacts {
    std::array<NativeJoinSideFacts, 2> sides;
    uint32_t buckets = 1;
};
struct NativeJoinDecision {
    uint32_t build_port = 0;
    std::string reason;
};
// Pure and deterministic for identical facts; planners may repeat an
// inspection while copying/cutting a graph. Never depend on invocation count.
using NativeJoinSelector = std::function<std::optional<NativeJoinDecision>(const NativeJoinFacts &)>;
} // namespace cspark
