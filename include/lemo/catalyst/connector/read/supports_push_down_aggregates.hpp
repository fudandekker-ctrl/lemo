// Spark 4.0.1 SupportsPushDownAggregates.java, fixed 29434ea; Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/read/scan_builder.hpp"
#include "lemo/catalyst/connector/expressions/aggregate/aggregation.hpp"
namespace lemo::catalyst {
class SupportsPushDownAggregates : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    // Complete grouping is an explicit provider capability. Partial grouping
    // may return repeated keys or multiple rows even without GROUP BY.
    virtual bool support_complete_push_down(connector::aggregate::Aggregation::Ptr) const { return false; }
    virtual bool push_aggregation(connector::aggregate::Aggregation::Ptr) const = 0;
};
} // namespace lemo::catalyst
