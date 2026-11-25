// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// WriteBuilder.java. Actual mutable connector builders are query-owned managed objects.
#pragma once
#include "lemo/catalyst/connector/write/write.hpp"
namespace lemo::catalyst::connector {
class WriteBuilder : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const WriteBuilder>;
    virtual Write::Ptr build() const;
    virtual PlanningBorrow<const BatchWrite> build_for_batch() const {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3135: buildForBatch is unsupported");
    }
    virtual PlanningBorrow<const StreamingWrite> build_for_streaming() const {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3136: buildForStreaming is unsupported");
    }
protected:
    explicit WriteBuilder(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst::connector
