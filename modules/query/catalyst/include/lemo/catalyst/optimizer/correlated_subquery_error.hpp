// Spark 4.0.1 QueryExecutionErrors.unexpectedOperatorInCorrelatedSubquery,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include <map>
#include <string>
namespace lemo::catalyst {
// Narrow source runtime-error facade. Uses the existing exact native-error
// adapter, without adding a failure-kind enum, wire protocol or plan capture.
// Only rendered diagnostics cross the native error boundary.
class CorrelatedSubqueryOperatorError final : public std::runtime_error,
        public PlanningNativeError<CorrelatedSubqueryOperatorError> {
public:
    CorrelatedSubqueryOperatorError(std::string op, std::string pos = {})
        : std::runtime_error("Unexpected operator " + op + " in correlated subquery" + pos + "."),
          parameters{{"op", std::move(op)}, {"pos", std::move(pos)}} {}
    const std::string condition = "_LEGACY_ERROR_TEMP_2027";
    const std::string sql_state;
    const std::map<std::string, std::string> parameters;
};
template<> struct NativeQualification<CorrelatedSubqueryOperatorError> {
    static CorrelatedSubqueryOperatorError prepare(CorrelatedSubqueryOperatorError value) { return value; }
    // This exact final type owns only standard native diagnostic strings/map.
    static void validate(const CorrelatedSubqueryOperatorError &) {}
};
} // namespace lemo::catalyst
