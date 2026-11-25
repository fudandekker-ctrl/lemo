// Spark 4.0.1 SupportsReportPartitioning.java; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/read/partitioning.hpp"

namespace lemo::catalyst {

// Independent mixin: one concrete Scan owns its actual query descriptions.
class SupportsReportPartitioning : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~SupportsReportPartitioning() = default;
    virtual connector::Partitioning::Ptr output_partitioning() const = 0;
};

} // namespace lemo::catalyst
