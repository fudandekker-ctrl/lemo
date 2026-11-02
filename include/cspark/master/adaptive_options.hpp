#pragma once
#include <stdexcept>
#include <string>

namespace cspark {
// Submission policy only. Live candidate and selected-output validation remain
// mandatory regardless of which optional optimization rules are enabled.
struct AdaptiveOptimizationOptions {
    bool coalesce = true;
};
inline void set_adaptive_rule(AdaptiveOptimizationOptions &options, const std::string &name, bool enabled) {
    if (name == "coalesce") options.coalesce = enabled;
    else throw std::invalid_argument("unknown AQE rule: " + name);
}
} // namespace cspark
