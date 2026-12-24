#pragma once
#include "lemo/common/result_batch.hpp"
#include "lemo/common/table_types.hpp"
#include <stdexcept>
#include <utility>

namespace lemo {
class ResultFetchError : public std::runtime_error {
public:
    std::string sqlstate;
    ResultFetchError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
struct ResultDescriptor {
    std::string token;
    LogicalSchema schema;
    ResultLimits limits;
};
// The final physical result may conservatively widen bind-time nullability.
// Every other layout property, and already-nullable columns, stays fixed.
inline bool result_schema_matches_binding(const LogicalSchema &actual, const LogicalSchema &bound) {
    if (actual.size() != bound.size()) return false;
    for (size_t i = 0; i < actual.size(); ++i) {
        if (bound[i].nullable && !actual[i].nullable) return false;
        auto field = actual[i];
        field.nullable = bound[i].nullable;
        if (!(field == bound[i])) return false;
    }
    return true;
}
} // namespace lemo
