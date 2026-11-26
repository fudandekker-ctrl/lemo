// Apache Spark 4.0.1 AggregatingAccumulator.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/rdd/accumulator.hpp"
#include "lemo/catalyst/trees/planning_native.hpp"
#include <duckdb.hpp>
#include <mutex>
#include <type_traits>

namespace lemo::execution {
// Implementations belong to the native engine adapter. Buffers contain engine
// state only; neither interface may retain a planning graph or TaskContext.
class MetricsAggregateBuffer {
public:
    virtual ~MetricsAggregateBuffer() = default;
};
class MetricsAggregateKernel {
public:
    using Buffer = std::shared_ptr<MetricsAggregateBuffer>;
    using Row = std::shared_ptr<const duckdb::DataChunk>;
    virtual ~MetricsAggregateKernel() = default;
    virtual const std::string &identity() const = 0;
    virtual Buffer create_buffer() const = 0;
    virtual Buffer copy_buffer(const Buffer &) const = 0;
    virtual void update(Buffer &, const duckdb::DataChunk &) const = 0;
    virtual void merge(Buffer &, const Buffer &) const = 0;
    virtual Row value(const Buffer &) const = 0;
    // This exports engine state, not the final result (e.g. AVG needs sum/count).
    virtual Row export_state(const Buffer &) const = 0;
    virtual Buffer import_state(const duckdb::DataChunk &) const = 0;
    virtual Row read_state_file(const std::string &) const = 0;
};
class MetricsAggregateKernelAttachment final {
public:
    template<class Concrete> static MetricsAggregateKernelAttachment from(
            catalyst::QualifiedNative<std::shared_ptr<Concrete>> kernel) {
        static_assert(std::is_final_v<Concrete> && std::is_base_of_v<MetricsAggregateKernel, Concrete>,
            "metric kernels require a reviewed final graph-free native provider");
        if (!kernel.get() || kernel.get()->identity().empty()) throw std::invalid_argument("missing native metric kernel");
        return MetricsAggregateKernelAttachment(kernel.get());
    }
    const std::shared_ptr<const MetricsAggregateKernel> &get() const { return kernel_; }
private:
    explicit MetricsAggregateKernelAttachment(std::shared_ptr<const MetricsAggregateKernel> value) : kernel_(std::move(value)) {}
    std::shared_ptr<const MetricsAggregateKernel> kernel_;
};
class AggregatingAccumulator final : public util::AccumulatorV2<const duckdb::DataChunk &, MetricsAggregateKernel::Row> {
public:
    using NativePtr = std::shared_ptr<AggregatingAccumulator>;
    using Row = MetricsAggregateKernel::Row;
    static NativePtr create_native(MetricsAggregateKernelAttachment);
    NativePtr sealed_handle() const;
    const std::string &definition_identity() const { return kernel_.get()->identity(); }
    bool exclude_from_heartbeat() const override { return true; }
    bool is_zero() const override;
    Ptr copy() const override;
    Ptr copy_and_reset() const override;
    void reset() override;
    void add(const duckdb::DataChunk &) override;
    void merge(const util::AccumulatorV2<const duckdb::DataChunk &, Row> &) override;
    Row value() const override;
    Row exported_state() const;
    Row read_state_file(const std::string &path) const { return kernel_.get()->read_state_file(path); }
    // A completed native Task supplies an authenticated engine state to the
    // scheduler adapter; this method does no Attempt selection or deduplication.
    void merge_exported_state(const std::string &definition, const duckdb::DataChunk &);
    void set_state(const AggregatingAccumulator &);
    util::AccumulatorV2Node::Ptr native_metric_update(const std::string &,
        const std::shared_ptr<const NativeMetricsStateData> &) const override;
    class PreparedMerge {
        friend class AggregatingAccumulator;
        PreparedMerge() = default;
        NativePtr target;
        uint64_t version = 0;
        MetricsAggregateKernel::Buffer next;
    public:
        PreparedMerge(const PreparedMerge &) = default;
        PreparedMerge(PreparedMerge &&) noexcept = default;
        PreparedMerge &operator=(const PreparedMerge &) = default;
        PreparedMerge &operator=(PreparedMerge &&) noexcept = default;
    };
    PreparedMerge prepare_merge(const std::string &, const std::vector<Row> &) const;
    // Control-thread commit: no engine work or blocking locks. A false result
    // requires fresh preparation on the existing result I/O pool.
    static bool try_commit(const std::vector<PreparedMerge> &);

protected:
    util::AccumulatorV2Node::Ptr with_buffer_serialized() override;
private:
    explicit AggregatingAccumulator(MetricsAggregateKernelAttachment kernel) : kernel_(std::move(kernel)) {}
    MetricsAggregateKernelAttachment kernel_;
    mutable std::recursive_mutex mutex_;
    MetricsAggregateKernel::Buffer buffer_;
    uint64_t version_ = 0;
    std::weak_ptr<AggregatingAccumulator> canonical_;
};
// Strip caller control blocks before a managed plan retains this native role.
class AggregatingAccumulatorLease final {
public:
    static AggregatingAccumulatorLease acquire(const AggregatingAccumulator::NativePtr &value) {
        if (!value) throw std::invalid_argument("missing metrics accumulator");
        return AggregatingAccumulatorLease(value->sealed_handle());
    }
    const AggregatingAccumulator::NativePtr &get() const { return value_; }
private:
    explicit AggregatingAccumulatorLease(AggregatingAccumulator::NativePtr value) : value_(std::move(value)) {}
    AggregatingAccumulator::NativePtr value_;
};
} // namespace lemo::execution
namespace lemo::catalyst {
template<> struct NativeQualification<execution::AggregatingAccumulatorLease> {
    static execution::AggregatingAccumulatorLease prepare(execution::AggregatingAccumulatorLease value) { return value; }
    static void validate(const execution::AggregatingAccumulatorLease &value) { (void)value.get()->sealed_handle(); }
};
} // namespace lemo::catalyst
