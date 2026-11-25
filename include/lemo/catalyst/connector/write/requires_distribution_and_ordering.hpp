// Apache Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/write/write.hpp"
#include "lemo/catalyst/connector/distributions/distribution.hpp"
namespace lemo::catalyst::connector {
// JVM interface inheritance is a traced C++ mixin on the actual Write object.
class RequiresDistributionAndOrdering : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual Distribution::Ptr required_distribution() const = 0;
    virtual bool distribution_strictly_required() const { return true; }
    virtual int32_t required_num_partitions() const { return 0; }
    virtual int64_t advisory_partition_size_in_bytes() const { return 0; }
    virtual OrderedDistribution::Ordering required_ordering() const = 0;
};
} // namespace lemo::catalyst::connector
