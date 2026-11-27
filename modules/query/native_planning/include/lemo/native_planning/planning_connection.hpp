#pragma once
#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/catalyst/trees/planning_native.hpp"
#include <stdexcept>

namespace lemo::catalyst {
template<> struct NativeQualification<NativePlanningConnection> {
    static NativePlanningConnection prepare(NativePlanningConnection value) { validate(value); return value; }
    static void validate(const NativePlanningConnection &value) {
        if (!value) throw std::invalid_argument("missing controlled Connection attachment");
    }
};
} // namespace lemo::catalyst
