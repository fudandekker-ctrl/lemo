#include "lemo/execution/aggregating_accumulator.hpp"
#include <set>
namespace lemo::execution {
AggregatingAccumulator::NativePtr AggregatingAccumulator::create_native(MetricsAggregateKernelAttachment kernel) {
    auto result = NativePtr(new AggregatingAccumulator(std::move(kernel)));
    result->canonical_ = result;
    return result;
}
AggregatingAccumulator::NativePtr AggregatingAccumulator::sealed_handle() const {
    auto result = canonical_.lock();
    if (!result || result.get() != this) throw std::logic_error("metrics accumulator has no native canonical owner");
    return result;
}
bool AggregatingAccumulator::is_zero() const { std::lock_guard<std::recursive_mutex> lock(mutex_); return !buffer_; }
void AggregatingAccumulator::reset() { std::lock_guard<std::recursive_mutex> lock(mutex_); buffer_.reset(); ++version_; }
AggregatingAccumulator::Ptr AggregatingAccumulator::copy_and_reset() const { return create_native(kernel_); }
AggregatingAccumulator::Ptr AggregatingAccumulator::copy() const {
    auto result = create_native(kernel_);
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (buffer_) result->buffer_ = kernel_.get()->copy_buffer(buffer_);
    return result;
}
void AggregatingAccumulator::add(const duckdb::DataChunk &batch) {
    // A zero-row native batch does not represent a source InternalRow update.
    if (!batch.size()) return;
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (!buffer_) buffer_ = kernel_.get()->create_buffer();
    kernel_.get()->update(buffer_, batch); ++version_;
}
void AggregatingAccumulator::merge(const util::AccumulatorV2<const duckdb::DataChunk &, Row> &other) {
    const auto *source = dynamic_cast<const AggregatingAccumulator *>(&other);
    if (!source) throw std::invalid_argument("Cannot merge AggregatingAccumulator with a different accumulator class");
    if (source->definition_identity() != definition_identity()) throw std::invalid_argument("metric aggregate definition mismatch");
    // Lock both accumulators together; self merge must still append once.
    if (source == this) {
        std::lock_guard<std::recursive_mutex> lock(mutex_);
        if (buffer_) { auto snapshot = kernel_.get()->copy_buffer(buffer_); kernel_.get()->merge(buffer_, snapshot); ++version_; }
    } else {
        std::scoped_lock lock(mutex_, source->mutex_);
        if (!source->buffer_) return;
        if (!buffer_) buffer_ = kernel_.get()->create_buffer();
        kernel_.get()->merge(buffer_, source->buffer_); ++version_;
    }
}
AggregatingAccumulator::Row AggregatingAccumulator::value() const {
    if (!is_at_driver_side()) {
        auto empty = std::make_shared<duckdb::DataChunk>();
        empty->InitializeEmpty({}); empty->SetCardinality(1); return empty;
    }
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    return kernel_.get()->value(buffer_); // Empty defaults do not create stored state.
}
AggregatingAccumulator::Row AggregatingAccumulator::exported_state() const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    return buffer_ ? kernel_.get()->export_state(buffer_) : Row{};
}
void AggregatingAccumulator::merge_exported_state(const std::string &definition, const duckdb::DataChunk &state) {
    if (definition != definition_identity()) throw std::invalid_argument("metric receipt definition mismatch");
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    auto incoming = kernel_.get()->import_state(state);
    if (!incoming) throw std::logic_error("native metric kernel returned no imported state");
    if (!buffer_) buffer_ = kernel_.get()->create_buffer();
    kernel_.get()->merge(buffer_, incoming); ++version_;
}
void AggregatingAccumulator::set_state(const AggregatingAccumulator &other) {
    if (&other == this) return;
    std::scoped_lock lock(mutex_, other.mutex_);
    if (definition_identity() != other.definition_identity() || (buffer_ && buffer_ != other.buffer_))
        throw std::logic_error("metric setState requires an empty target or the same state");
    buffer_ = other.buffer_; ++version_;
}
util::AccumulatorV2Node::Ptr AggregatingAccumulator::with_buffer_serialized() {
    if (is_at_driver_side()) throw std::logic_error("driver metric accumulator cannot serialize an executor buffer");
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (buffer_) buffer_ = kernel_.get()->import_state(*kernel_.get()->export_state(buffer_));
    return shared_from_this();
}
util::AccumulatorV2Node::Ptr AggregatingAccumulator::native_metric_update(const std::string &definition,
        const std::shared_ptr<const NativeMetricsStateData> &state) const {
    if (definition != definition_identity()) throw std::invalid_argument("native Task metric definition mismatch");
    auto result = create_native(kernel_); result->set_metadata(metadata()); result->mark_native_executor_update();
    if (state) result->buffer_ = kernel_.get()->import_state(state->batch());
    return result;
}
AggregatingAccumulator::PreparedMerge AggregatingAccumulator::prepare_merge(const std::string &definition,
        const std::vector<Row> &states) const {
    if (definition != definition_identity()) throw std::invalid_argument("metric completion definition mismatch");
    PreparedMerge result; result.target = sealed_handle();
    {
        std::lock_guard<std::recursive_mutex> lock(mutex_); result.version = version_;
        if (buffer_) result.next = kernel_.get()->copy_buffer(buffer_);
    }
    for (const auto &state : states) if (state) {
        auto imported = kernel_.get()->import_state(*state);
        if (!result.next) result.next = kernel_.get()->create_buffer();
        kernel_.get()->merge(result.next, imported);
    }
    return result;
}
bool AggregatingAccumulator::try_commit(const std::vector<PreparedMerge> &prepared) {
    std::vector<std::unique_lock<std::recursive_mutex>> locks; locks.reserve(prepared.size());
    std::set<const AggregatingAccumulator *> targets;
    for (const auto &value : prepared) {
        if (!value.target || !targets.insert(value.target.get()).second) throw std::logic_error("duplicate metric completion target");
        locks.emplace_back(value.target->mutex_, std::try_to_lock);
        if (!locks.back().owns_lock() || value.target->version_ != value.version) return false;
    }
    for (const auto &value : prepared) { value.target->buffer_ = value.next; ++value.target->version_; }
    return true;
}
} // namespace lemo::execution
