#pragma once
#include <map>

namespace lemo {
enum class NativeOptimizerRule { WindowGroupLimit, DistributedTopN, RuntimeFilter };
// Per-query candidates are independent of the fixed planning database configuration.
struct NativeOptimizerOptions {
    std::map<NativeOptimizerRule, bool> rules;
};
} // namespace lemo
