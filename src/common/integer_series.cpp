#include "cspark/common/integer_series.hpp"
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    // Preserve diagnostics for saved-plan and native-query callers.
    if (!ok) throw std::invalid_argument(std::string("local plan: ") + message);
}
} // namespace
std::optional<uint64_t> integer_series_cardinality(const std::vector<Expression> &arguments) {
    require(arguments.size() == 3, "integer series argument dimensions");
    for (const auto &value : arguments) {
        require(value && (value->kind == ExpressionKind::Integer || value->kind == ExpressionKind::Null),
            "integer series requires bound literal arguments");
    }
    for (const auto &value : arguments)
        if (value->kind == ExpressionKind::Null) return uint64_t(0);
    const auto start = arguments[0]->integer, end = arguments[1]->integer, step = arguments[2]->integer;
    if (!step) return {};
    if ((step > 0 && start > end) || (step < 0 && start < end)) return uint64_t(0);
    const uint64_t distance = step > 0 ? uint64_t(end) - uint64_t(start) : uint64_t(start) - uint64_t(end);
    const uint64_t stride = step > 0 ? uint64_t(step) : uint64_t(0) - uint64_t(step);
    const auto last = distance / stride;
    // Preserve the existing signed row-index admission boundary.
    // Reject an unrepresentable complete domain instead of silently truncating.
    require(last < uint64_t(INT64_MAX), "integer series exceeds native signed row-index contract");
    return last + 1;
}
} // namespace cspark
