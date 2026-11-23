// Native declaration adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// ShuffleDriverComponents.java optional registerShuffle; BaseShuffleHandle.scala.
#pragma once
#include "cspark/rdd/shuffle_services.hpp"
#include <variant>
namespace cspark {
class NativeSparkContext;
class NativeShuffleRegistration;
struct NoExternalDriverRegistration {};
struct ExternalShuffleDriver {
    explicit ExternalShuffleDriver(std::shared_ptr<shuffle::api::ShuffleDriverComponents>);
    const std::shared_ptr<shuffle::api::ShuffleDriverComponents> driver;
};
using NativeShuffleDriverRegistration = std::variant<NoExternalDriverRegistration, ExternalShuffleDriver>;
struct NativeShuffleHostOptions {
    NativeShuffleHostOptions(bool push_based_shuffle_enabled, NativeShuffleDriverRegistration,
        std::shared_ptr<ContextCleaner> cleaner);
    const bool push_based_shuffle_enabled;
    const NativeShuffleDriverRegistration driver_registration;
    const std::shared_ptr<ContextCleaner> cleaner;
};
// A registration declaration only: no runtime-layout, Attempt, location, codec
// or storage ledger. The weak source dependency prevents a handle/parent cycle.
class NativeShuffleHandle final : public shuffle::ShuffleHandle {
public:
    NativeShuffleHandle(const NativeShuffleHandle &) = delete;
    NativeShuffleHandle(NativeShuffleHandle &&) = delete;
    NativeShuffleHandle &operator=(const NativeShuffleHandle &) = delete;
    NativeShuffleHandle &operator=(NativeShuffleHandle &&) = delete;
    int32_t num_partitions() const { return num_partitions_; }
    const std::shared_ptr<const rdd::Partitioner> &partitioner() const { return partitioner_; }
    std::shared_ptr<const rdd::ShuffleDependencyNode> dependency() const { return dependency_.lock(); }
    // Called after dependency publication by the RDD/EP consumer. Qualifying
    // Gather/Hash and binding actual native IO remain that consumer's duty.
    void validate(const std::shared_ptr<const rdd::ShuffleDependencyNode> &) const;
private:
    friend class NativeSparkContext;
    friend class NativeShuffleRegistration;
    struct Identity {};
    NativeShuffleHandle(int32_t, std::shared_ptr<const Identity>,
        const std::shared_ptr<const rdd::ShuffleDependencyNode> &);
    const std::shared_ptr<const Identity> identity_;
    const std::weak_ptr<const rdd::ShuffleDependencyNode> dependency_;
    const std::shared_ptr<const rdd::Partitioner> partitioner_;
    const int32_t num_partitions_;
};
} // namespace cspark
