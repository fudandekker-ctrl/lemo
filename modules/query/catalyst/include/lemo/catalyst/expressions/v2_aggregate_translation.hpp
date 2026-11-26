// Native adaptation boundary for Spark 4.0.1 V2ExpressionBuilder.generateAggregateFunc.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/connector/expressions/aggregate/aggregate_func.hpp"
namespace lemo::catalyst {
// C++ uses DuckDB-bound aggregate definitions rather than JVM aggregate classes.
// Providers must establish intrinsic/function identity, not a pretty-name match.
// Returning no descriptor is an optional optimization refusal, never execution.
class V2AggregateTranslation : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const V2AggregateTranslation>;
    virtual connector::aggregate::AggregateFunc::Ptr translate(
        PlanningBorrow<const AggregateFunction>, bool is_distinct) const = 0;
protected:
    explicit V2AggregateTranslation(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst
