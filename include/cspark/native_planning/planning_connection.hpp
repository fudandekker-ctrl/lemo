#pragma once
#include "cspark/duckdb/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_native.hpp"

namespace cspark::catalyst {
template<> struct NativeQualification<NativePlanningConnection> {
    static NativePlanningConnection prepare(NativePlanningConnection value) { validate(value); return value; }
    static void validate(const NativePlanningConnection &value) {
        if (!value) throw std::invalid_argument("missing controlled Connection attachment");
    }
};
} // namespace cspark::catalyst
