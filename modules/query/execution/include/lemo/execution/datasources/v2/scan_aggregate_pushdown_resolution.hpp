// DuckDB binding boundary for Spark 4.0.1 V2ScanRelationPushDown aggregate rewrites.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/v2_aggregate_translation.hpp"
namespace lemo::execution::datasources::v2 {
class ScanAggregatePushdownResolution : public catalyst::V2AggregateTranslation {
public:
    using Ptr = PlanningBorrow<const ScanAggregatePushdownResolution>;
    struct AverageParts {
        catalyst::Expression::Ptr evaluation;
        catalyst::AttributePtr sum_attribute, count_attribute;
        PlanningBorrow<const catalyst::AggregateFunction> sum, count;
    };
    // The source rule substitutes SUM/COUNT into Average.evaluateExpression.
    // The backend supplies the actual bound functions, expression and slots.
    virtual AverageParts average_parts(PlanningBorrow<const catalyst::AggregateFunction>) const = 0;
    virtual PlanningBorrow<const catalyst::AggregateFunction> rebind(
        PlanningBorrow<const catalyst::AggregateFunction>, catalyst::Expression::Ptr) const = 0;
    virtual PlanningBorrow<const catalyst::AggregateFunction> bind_sum(catalyst::Expression::Ptr) const = 0;
    virtual catalyst::Expression::Ptr bind_cast(catalyst::Expression::Ptr, const catalyst::AnnotatedType &) const = 0;
protected:
    explicit ScanAggregatePushdownResolution(PlanningOwnerAccess &access) noexcept : V2AggregateTranslation(access) {}
};
} // namespace lemo::execution::datasources::v2
