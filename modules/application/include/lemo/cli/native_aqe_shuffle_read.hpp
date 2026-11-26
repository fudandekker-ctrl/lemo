#pragma once
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/master/materialization.hpp"
#include <atomic>

namespace lemo::native_aqe_detail { class Submission; }
namespace lemo {
struct NativeAQEShuffleReadRange {
    int32_t first_map, end_map, first_reducer, end_reducer;
};
// A complete authenticated selected mapper, restricted to the requested reducer
// interval. Within this interval absent payloads are certified empty, not a
// missing producer. Empty coordinates remain compact, never expanded per cell.
struct NativeAQEShuffleReadSlice {
    TaskIdentity producer;
    uint32_t port, first_reducer, end_reducer;
    std::vector<OutputFile> payloads;
};
class NativeAQEShuffleReadGeneration final {
    friend class native_aqe_detail::Submission;
    struct Mapper { TaskIdentity producer; std::map<uint32_t, OutputFile> payloads; };
    static std::shared_ptr<NativeAQEShuffleReadGeneration> from_authenticated(
        const std::shared_ptr<const Materialization> &, const std::vector<uint32_t> &, uint32_t port, int32_t reducers, int32_t lowering_mappers);
    NativeAQEShuffleReadGeneration(uint64_t, uint32_t, int32_t, int32_t, std::vector<Mapper>);
public:
    bool matches_source(const std::shared_ptr<const Materialization> &) const;
    void assert_current() const;
    void revoke() noexcept;
    uint64_t generation() const { return generation_; }
    int32_t num_mappers() const { return mappers_count_; }
    int32_t num_reducers() const { return reducers_; }
    int32_t lowering_mappers() const { return lowering_mappers_; }
    std::vector<NativeAQEShuffleReadSlice> select(const NativeAQEShuffleReadRange &) const;
private:
    std::weak_ptr<const Materialization> source_;
    const uint64_t generation_;
    const uint32_t port_;
    const int32_t reducers_;
    const int32_t mappers_count_, lowering_mappers_;
    std::shared_ptr<const std::vector<Mapper>> mappers_;
    std::atomic<bool> current_{true};
};
class NativeAQEShuffleReadPartition final : public rdd::Partition {
public:
    NativeAQEShuffleReadPartition(int32_t index, execution::ShufflePartitionSpecPtr spec, NativeAQEShuffleReadRange range)
        : index_(index), spec_(std::move(spec)), range_(range) {}
    int32_t index() const override { return index_; }
    const execution::ShufflePartitionSpecPtr &spec() const { return spec_; }
    const NativeAQEShuffleReadRange &range() const { return range_; }
private:
    const int32_t index_;
    const execution::ShufflePartitionSpecPtr spec_;
    const NativeAQEShuffleReadRange range_;
};
class NativeAQEShuffleReadPlanningRDD;
// Native RDD declaration for the existing Worker EP Shuffle path. No planning
// graph, callback/Root, materialization snapshot or output-selection authority.
// selected_inputs is consumed by subsequent candidate lowering, which must
// retain/recheck the original OutputTracker source fence before EP install.
class NativeAQEShuffleReadRDD final : public rdd::RDD<duckdb::DataChunk> {
    friend class NativeAQEShuffleReadPlanningRDD;
    static std::shared_ptr<NativeAQEShuffleReadRDD> create(std::shared_ptr<NativeShuffledRDD>,
        std::shared_ptr<NativeAQEShuffleReadGeneration>, const execution::PartitionSpecs &);
    NativeAQEShuffleReadRDD(std::shared_ptr<NativeShuffledRDD>, std::shared_ptr<NativeAQEShuffleReadGeneration>, execution::PartitionSpecs);
public:
    static bool is_issued(const std::shared_ptr<NativeAQEShuffleReadRDD> &);
    void assert_current() const { generation_->assert_current(); }
    uint64_t generation() const { return generation_->generation(); }
    bool matches_source(const std::shared_ptr<const Materialization> &source) const { return generation_->matches_source(source); }
    const execution::PartitionSpecs &partition_specs() const { return specs_; }
    const std::shared_ptr<NativeShuffledRDD> &original() const { return original_; }
    std::vector<NativeAQEShuffleReadSlice> selected_inputs(const rdd::Partition &) const;
    rdd::Partitioner::Ptr partitioner() const override { return partitioner_; }
    IteratorPtr compute(const rdd::Partition &, TaskContext &) const override;
    std::string formatted_class_name() const override { return "NativeAQEShuffleReadRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    const std::shared_ptr<NativeShuffledRDD> original_;
    const std::shared_ptr<NativeAQEShuffleReadGeneration> generation_;
    const execution::PartitionSpecs specs_;
    Partitions partitions_;
    rdd::Partitioner::Ptr partitioner_;
    std::weak_ptr<NativeAQEShuffleReadRDD> issued_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<NativeAQEShuffleReadRDD>> {
    static std::shared_ptr<NativeAQEShuffleReadRDD> prepare(std::shared_ptr<NativeAQEShuffleReadRDD> value) { return value; }
    static void validate(const std::shared_ptr<NativeAQEShuffleReadRDD> &value) {
        if (!NativeAQEShuffleReadRDD::is_issued(value)) throw std::invalid_argument("foreign AQE Shuffle RDD backing");
    }
};
}
namespace lemo {
class NativeAQEShuffleReadPlanningRDD final : public execution::PlanningRDD {
    friend class native_aqe_detail::Submission;
    using Core = catalyst::QualifiedNative<std::shared_ptr<NativeAQEShuffleReadRDD>>;
    using GCArgs = std::tuple<cppgc::Member<const NativeShuffledPlanningRDD>,
        std::vector<cppgc::Member<const execution::PlanningRDD>>, Core>;
    friend struct catalyst::NodeFactory<NativeAQEShuffleReadPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const NativeShuffledPlanningRDD>,
        std::shared_ptr<NativeAQEShuffleReadGeneration>, const execution::PartitionSpecs &);
    static execution::PlanningRDD::Ptr create(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const NativeShuffledPlanningRDD>,
        std::shared_ptr<NativeAQEShuffleReadGeneration>, const execution::PartitionSpecs &);
public:
    NativeAQEShuffleReadPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningRDD(access), fields_(std::move(args)) {}
    execution::SparkPlan::Ptr region() const override;
    BatchRDDPtr core() const override;
    std::shared_ptr<NativeAQEShuffleReadRDD> read_core() const;
    catalyst::PlanningChildrenView<const execution::PlanningRDD> inputs() const override { return member_view(fields_.get<1>()); }
    void Trace(cppgc::Visitor *v) const override { PlanningRDD::Trace(v); fields_.Trace(v); }
protected:
    void seal_for_execution() const override { read_core()->assert_current(); }
private:
    catalyst::PlanningFields<cppgc::Member<const NativeShuffledPlanningRDD>,
        std::vector<cppgc::Member<const execution::PlanningRDD>>, Core> fields_;
};
// Validate explicit owner-local lineage. Registry/Stage Members retain it;
// the native runtime never retains or recovers a managed graph object.
void validate_native_aqe_shuffle_reader(execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike>,
    execution::PlanningBorrow<const NativeShuffledPlanningRDD>, int32_t shuffle, int32_t mappers, int32_t reducers);
}
