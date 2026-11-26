// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// DeltaWriteBuilder.java. build_delta is the C++ typed covariance boundary.
#pragma once
#include "lemo/catalyst/connector/write/write_builder.hpp"
#include "lemo/catalyst/connector/write/delta_write.hpp"
namespace lemo::catalyst::connector {
class DeltaWriteBuilder : public WriteBuilder {
public:
    using Ptr = PlanningBorrow<const DeltaWriteBuilder>;
    virtual DeltaWrite::Ptr build_delta() const {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3140: DeltaWriteBuilder.build is unsupported");
    }
    Write::Ptr build() const final { return build_delta(); }
protected:
    explicit DeltaWriteBuilder(PlanningOwnerAccess &access) noexcept : WriteBuilder(access) {}
};
} // namespace lemo::catalyst::connector
