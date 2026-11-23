// Native declaration adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/rdd/native_shuffle_host.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
#include <stdexcept>
namespace cspark {
ExternalShuffleDriver::ExternalShuffleDriver(std::shared_ptr<shuffle::api::ShuffleDriverComponents> value)
    : driver(std::move(value)) {
    if (!driver) throw std::invalid_argument("ExternalShuffleDriver requires actual driver components");
}
NativeShuffleHostOptions::NativeShuffleHostOptions(bool push, NativeShuffleDriverRegistration driver,
    std::shared_ptr<ContextCleaner> cleanup)
    : push_based_shuffle_enabled(push), driver_registration(std::move(driver)), cleaner(std::move(cleanup)) {}
NativeShuffleHandle::NativeShuffleHandle(int32_t id, std::shared_ptr<const Identity> identity,
    const std::shared_ptr<const rdd::ShuffleDependencyNode> &dependency)
    : ShuffleHandle(id), identity_(std::move(identity)), dependency_(dependency),
      partitioner_(dependency->partitioner()), num_partitions_(partitioner_->num_partitions()) {}
void NativeShuffleHandle::validate(const std::shared_ptr<const rdd::ShuffleDependencyNode> &dependency) const {
    if (!dependency || dependency_.lock()!=dependency || dependency->shuffle_id()!=shuffle_id() ||
        dependency->shuffle_handle().get()!=this || dependency->partitioner()!=partitioner_ ||
        partitioner_->num_partitions()!=num_partitions_)
        throw std::invalid_argument("Native Shuffle handle does not match its published dependency");
    const auto parent=dependency->shuffle_rdd();
    const auto context=parent ? std::dynamic_pointer_cast<NativeSparkContext>(parent->context()) : nullptr;
    if (!context || context->shuffle_identity_!=identity_)
        throw std::invalid_argument("Native Shuffle handle belongs to another Context");
}
} // namespace cspark
