#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/rdd/iterator.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include <algorithm>

namespace lemo::completed_result_detail {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
class Partition final : public rdd::Partition {
public:
    Partition(int32_t rdd, int32_t index, uint64_t offset, uint64_t count)
        : rdd_(rdd), index_(index), offset_(offset), count_(count) {}
    int32_t index() const override { return index_; }
    int32_t rdd_id() const { return rdd_; }
    uint64_t offset() const { return offset_; }
    uint64_t count() const { return count_; }
private:
    const int32_t rdd_, index_;
    const uint64_t offset_, count_;
};
class BatchCursor final : public Iterator<d::DataChunk> {
public:
    explicit BatchCursor(NativeBatchIteratorPtr cursor, e::metric::SQLMetric::Ptr metric = {})
        : cursor_(std::move(cursor)), metric_(std::move(metric)) {
        if (!cursor_) throw std::invalid_argument("completed result requires its real native batch cursor");
    }
    bool has_next() override { return cursor_->has_next(); }
    std::shared_ptr<d::DataChunk> next() override {
        auto batch = cursor_->next();
        if (metric_) metric_->add(int64_t(batch->size()));
        return batch;
    }
private:
    NativeBatchIteratorPtr cursor_;
    e::metric::SQLMetric::Ptr metric_;
};
// SparkContext.parallelize(sideEffectResult, slices), adapted to immutable
// native row ranges. This core owns no plan, Borrow, Root or planning callback.
class Core final : public rdd::RDD<d::DataChunk> {
public:
    static std::shared_ptr<Core> create(NativePlanningServicesAttachment services,
            NativeLocalRelationSnapshot data, int32_t slices, std::optional<e::metric::SQLMetricMapLease> metrics) {
        return std::shared_ptr<Core>(new Core(std::move(services), std::move(data), slices, std::move(metrics)));
    }
    IteratorPtr compute(const rdd::Partition &partition, TaskContext &context) const override {
        context.kill_task_if_interrupted();
        const auto *actual = dynamic_cast<const Partition *>(&partition);
        if (!actual || actual->rdd_id() != id() || actual->index() < 0 || size_t(actual->index()) >= partitions_.size() ||
                &*partitions_[size_t(actual->index())] != &partition)
            throw std::invalid_argument("completed result RDD received a foreign partition");
        e::metric::SQLMetric::Ptr metric;
        if (metrics_) {
            // Source closure transport: keep the registered ID, reset a new
            // task value and register it in this actual TaskContext. Never
            // mutate the driver accumulator from Task compute.
            const auto driver = metrics_->get().at("numOutputRows");
            metric = std::dynamic_pointer_cast<e::metric::SQLMetric>(driver->write_replace());
            if (!metric || metric == driver || !metric->is_zero() || metric->id() != driver->id())
                throw std::logic_error("completed result metric task copy lost source identity or reset");
            TaskContextScope active(context.shared_from_this());
            metric->read_object();
        }
        auto cursor = std::make_shared<BatchCursor>(data_.get()->slice(actual->offset(), actual->count())->to_iterator(), std::move(metric));
        return std::make_shared<InterruptibleIterator<d::DataChunk>>(context.shared_from_this(), std::move(cursor));
    }
    std::string formatted_class_name() const override { return "NativeCompletedResultRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
private:
    Core(NativePlanningServicesAttachment services, NativeLocalRelationSnapshot data, int32_t slices,
            std::optional<e::metric::SQLMetricMapLease> metrics)
        : RDD(services.context(), {}), services_(std::move(services)), data_(std::move(data)), metrics_(std::move(metrics)) {
        if (slices < 0 || (slices == 0 && data_.get()->row_count() != 0))
            throw std::invalid_argument("completed result parallel collection requires a legal slice count");
        const uint64_t rows = data_.get()->row_count();
        for (int32_t i = 0; i < slices; ++i) {
            const auto boundary = [&](uint64_t index) {
                // floor(index * rows / slices), avoiding a 64-bit product.
                return (rows / uint64_t(slices)) * index + ((rows % uint64_t(slices)) * index) / uint64_t(slices);
            };
            const auto start = boundary(uint64_t(i)), end = boundary(uint64_t(i) + 1);
            partitions_.push_back(std::make_shared<Partition>(id(), i, start, end - start));
        }
    }
    const NativePlanningServicesAttachment services_;
    const NativeLocalRelationSnapshot data_;
    const std::optional<e::metric::SQLMetricMapLease> metrics_;
    Partitions partitions_;
};
// Only the reviewed final native Core factory can create this attachment.
class Attachment final {
public:
    static Attachment create(NativePlanningServicesAttachment services, NativeLocalRelationSnapshot data, int32_t slices,
            std::optional<e::metric::SQLMetricMapLease> metrics) {
        return Attachment(Core::create(std::move(services), std::move(data), slices, std::move(metrics)));
    }
    const std::shared_ptr<Core> &get() const { return value_; }
private:
    explicit Attachment(std::shared_ptr<Core> core) : value_(std::move(core)) {}
    std::shared_ptr<Core> value_;
};
} // namespace lemo::completed_result_detail
namespace lemo::catalyst {
template<> struct NativeQualification<completed_result_detail::Attachment> {
    static completed_result_detail::Attachment prepare(completed_result_detail::Attachment value) { validate(value); return value; }
    static void validate(const completed_result_detail::Attachment &value) {
        if (!value.get()) throw std::invalid_argument("completed result native RDD attachment unavailable");
    }
};
} // namespace lemo::catalyst
namespace lemo::completed_result_detail {
class View final : public e::PlanningRDD {
    using Fields = std::tuple<cppgc::Member<const e::SparkPlan>, c::QualifiedNative<Attachment>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<View>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr region,
            e::CollectedPlanResult::Ptr result, NativePlanningServicesAttachment services, int32_t slices) {
        if (!region || !result) throw std::invalid_argument("completed result RDD requires its actual region and native rows");
        const auto attrs = region->output();
        if (attrs.size() != result->types().size()) throw std::invalid_argument("completed result RDD output width differs");
        for (size_t i = 0; i < attrs.size(); ++i)
            if (!attrs[i]->data_type().EqualsIncludingCollation(result->types()[i]))
                throw std::invalid_argument("completed result RDD output native type differs");
        std::optional<e::metric::SQLMetricMapLease> metrics;
        if (const auto command = access.cast<const e::CommandResultExec>(region))
            metrics = e::metric::SQLMetricMapLease::acquire({{"numOutputRows", command->num_output_rows_metric()}});
        return {{access.member(region), c::qualify_native(Attachment::create(std::move(services),
            NativeLocalRelationSnapshot::acquire(native_local_relation_data(*result->data())), slices, std::move(metrics)))}};
    }
public:
    View(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningRDD(access), fields_(std::move(args.fields)) {}
    e::SparkPlan::Ptr region() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    BatchRDDPtr core() const override { return fields_.get<1>().get().get(); }
    c::PlanningChildrenView<const e::PlanningRDD> inputs() const override { return member_view(inputs_); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningRDD::Trace(visitor); fields_.Trace(visitor); }
protected:
    void seal_for_execution() const override {
        // Construction already bound an immutable native snapshot. There is
        // no computation to compile, no pending PP edge and no owner callback.
        c::NativeQualification<Attachment>::validate(fields_.get<1>().get());
    }
private:
    const c::PlanningFields<cppgc::Member<const e::SparkPlan>, c::QualifiedNative<Attachment>> fields_;
    const std::vector<cppgc::Member<const e::PlanningRDD>> inputs_;
};
} // namespace lemo::completed_result_detail
namespace lemo {
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::completed_result_rdd(
        execution::SparkPlan::Ptr region, execution::CollectedPlanResult::Ptr result, int32_t slices) const {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<completed_result_detail::View>::make(access, region, result, services_attachment(), slices);
}
} // namespace lemo
