// Apache Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// Logical write metadata. Execution roles are forward declarations, not Task implementations.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector {
class BatchWrite;
class StreamingWrite;
class CustomMetric;
class CustomTaskMetric;
class Write : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const Write>;
    virtual std::string description() const { return "Write"; }
    virtual PlanningBorrow<const BatchWrite> to_batch() const {
        throw std::logic_error("Write.toBatch is unsupported: " + description());
    }
    virtual PlanningBorrow<const StreamingWrite> to_streaming() const {
        throw std::logic_error("Write.toStreaming is unsupported: " + description());
    }
    virtual std::vector<PlanningBorrow<const CustomMetric>> supported_custom_metrics() const { return {}; }
    virtual std::vector<PlanningBorrow<const CustomTaskMetric>> report_driver_metrics() const { return {}; }
protected:
    explicit Write(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst::connector
