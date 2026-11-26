// Spark 4.0.1 SupportsReportOrdering.java; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"

namespace lemo::catalyst {

class SupportsReportOrdering : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~SupportsReportOrdering() = default;
    virtual std::vector<PlanningBorrow<const connector::SortOrder>> output_ordering() const = 0;
};

} // namespace lemo::catalyst
