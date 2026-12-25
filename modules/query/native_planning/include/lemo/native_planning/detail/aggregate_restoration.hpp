#pragma once
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>

namespace lemo::aggregate_detail {
// Diagnostic only. The caller authenticates the definition before reporting it.
const char *statistic_logical_name(const catalyst::NativeAggregateFunction &);
struct AggregateInspection {
    std::string identity;
    bool intrinsic_filter;
};
AggregateInspection inspect_definition(duckdb::Connection &, const catalyst::NativeAggregateFunction &);

// Owned only for one qualification. Never retain the expressions in a planning certificate.
struct RestoredAggregate {
    duckdb::unique_ptr<duckdb::BoundAggregateExpression> call;
    duckdb::unique_ptr<duckdb::BoundAggregateExpression> state;
    std::string identity;
};
RestoredAggregate restore_for_qualification(duckdb::Connection &, const catalyst::NativeAggregateFunction &);
}
