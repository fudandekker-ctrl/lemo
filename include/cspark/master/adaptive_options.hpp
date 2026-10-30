#pragma once
#include <stdexcept>
#include <string>

namespace cspark {
// Submission policy only. Live candidate and selected-output validation remain
// mandatory regardless of which optional optimization rules are enabled.
struct AdaptiveOptimizationOptions {
    bool coalesce = true, broadcast = true, skew = true;
    bool avoid_sparse_broadcast = false;
};
inline void set_adaptive_rule(AdaptiveOptimizationOptions &options, const std::string &name, bool enabled) {
    if (name == "coalesce") options.coalesce = enabled;
    else if (name == "broadcast") options.broadcast = enabled;
    else if (name == "skew") options.skew = enabled;
    else if (name == "avoid-sparse-broadcast") options.avoid_sparse_broadcast = enabled;
    else throw std::invalid_argument("unknown AQE rule: " + name);
}
} // namespace cspark
