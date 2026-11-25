// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// DeltaWrite.java; delta execution remains with its actual connector.
#pragma once
#include "lemo/catalyst/connector/write/write.hpp"
namespace lemo::catalyst::connector {
class DeltaWrite : public Write {
public:
    using Ptr = PlanningBorrow<const DeltaWrite>;
    PlanningBorrow<const BatchWrite> to_batch() const override {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3139: DeltaWrite.toBatch is unsupported: " + description());
    }
protected:
    explicit DeltaWrite(PlanningOwnerAccess &access) noexcept : Write(access) {}
};
} // namespace lemo::catalyst::connector
