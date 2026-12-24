#pragma once
#include "lemo/execution/joins/native_broadcast_join.hpp"
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/spark_task/native_rdd_core.hpp"
#include <variant>

namespace lemo::execution::window { class WindowGroupLimitExec; }
namespace lemo::execution { class LocalTableScanExec; }
namespace lemo::execution::adaptive { class AQEShuffleReadExec; }
namespace lemo::execution::exchange { class BroadcastExchangeExec; }
namespace lemo::execution::columnar { class InMemoryTableScanExec; }
namespace lemo {
// Preserve actual observation owners while detaching ordinary native PP regions.
execution::SparkPlan::Ptr clone_native_region(execution::SparkPlan::Ptr);
execution::PlanningBorrow<const execution::exchange::BroadcastExchangeExec> native_broadcast_exchange(execution::SparkPlan::Ptr);
class NativeLocalRelationData;
// Fragment budgets/leaf parallelism apply to partition execution only. Direct
// collection shares the same immutable native data and schema/NULL proof.
std::shared_ptr<const NativeLocalRelationData> qualified_native_local_table_data(
    execution::PlanningBorrow<const execution::LocalTableScanExec>, bool for_partition_execution);
class NativeBatchRDD;
class NativeDataSourcePlanningRDD;
class NativeRangePlanningRDD;
class NativeLocalTablePlanningRDD;
class NativeNarrowPlanningRDD;
class NativeAggregatePlanningRDD;
class NativeWindowPlanningRDD;
class NativeCollectLimitPlanningRDD;
class NativeCollectTailPlanningRDD;
class NativeTakeOrderedPlanningRDD;
class NativeShuffledPlanningRDD;
class NativeJoinPlanningRDD;
class NativeCoalescedPlanningRDD;
class NativeUnionPlanningRDD;
struct NativeRDDTaskInput;
struct NativeRDDCompiledRegion;

class NativeRDDCoreAttachment final {
public:
    const std::shared_ptr<NativeBatchRDD> &get() const noexcept { return core_; }
private:
    friend class NativeEmptyPlanningRDD;
    friend class NativeOneRowPlanningRDD;
    friend class NativeRangePlanningRDD;
    friend class NativeLocalTablePlanningRDD;
    friend class NativeDataSourcePlanningRDD;
    friend class NativeNarrowPlanningRDD;
    friend class NativeAggregatePlanningRDD;
    friend class NativeWindowPlanningRDD;
    friend class NativeWindowGroupLimitPlanningRDD;
    friend class NativeCollectLimitPlanningRDD;
    friend class NativeCollectTailPlanningRDD;
    friend class NativeTakeOrderedPlanningRDD;
    friend class NativeCartesianMapPlanningRDD;
    friend class NativeCartesianPlanningRDD;
    friend class NativeShuffledPlanningRDD;
    friend class NativeJoinPlanningRDD;
    friend class NativeBroadcastJoinPlanningRDD;
    friend class NativeCoalescedPlanningRDD;
    friend class NativeUnionPlanningRDD;
    explicit NativeRDDCoreAttachment(std::shared_ptr<NativeBatchRDD> core) noexcept : core_(std::move(core)) {}
    std::shared_ptr<NativeBatchRDD> core_;
};
} // namespace lemo
namespace lemo::catalyst {
template<> struct NativeQualification<NativeRDDCoreAttachment> {
    static NativeRDDCoreAttachment prepare(NativeRDDCoreAttachment value) { return value; }
    static void validate(const NativeRDDCoreAttachment &value) {
        if (!value.get()) throw std::invalid_argument("missing native RDD core from its actual planning source");
    }
};
} // namespace lemo::catalyst
namespace lemo {

// The graph-owning role is separate from the actual native RDD. These
// forwarding operations read the same native core; they do not assign IDs,
// generate partitions, mirror dependencies or establish another DAG authority.
class NativeBatchPlanningRDD : public execution::PlanningRDD {
public:
    using Ptr = execution::PlanningBorrow<const NativeBatchPlanningRDD>;
    using Partitions = rdd::RDDNode::Partitions;
    using Dependencies = rdd::RDDNode::Dependencies;
    using PartitionSnapshot = rdd::RDDNode::PartitionSnapshot;
    using DependencySnapshot = rdd::RDDNode::DependencySnapshot;
    std::shared_ptr<NativeBatchRDD> native_core() const;
    execution::SparkPlan::Ptr region() const final;
    catalyst::PlanningChildrenView<const execution::PlanningRDD> inputs() const final;
    BatchRDDPtr core() const final;
    int32_t id() const;
    const std::shared_ptr<SparkContext> &context() const;
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const;
    const std::shared_ptr<const NativeRDDPlanningServices> &planning_services() const { return services(); }
    PartitionSnapshot partitions() const;
    DependencySnapshot dependencies() const;
    int32_t get_num_partitions() const;
    std::vector<std::string> preferred_locations(const rdd::Partition &) const;
    std::shared_ptr<const rdd::Partitioner> partitioner() const;
    execution::SparkPlan::Ptr input_boundary() const;
    execution::PlanningBorrow<const execution::datasources::v2::BatchScanExec> scan_boundary() const;
    virtual std::vector<NativeRDDTaskInput> task_inputs() const;
    Ptr self() const { return local_self<NativeBatchPlanningRDD>(); }
    virtual Ptr boundary_rdd() const = 0;
    virtual execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const = 0;
protected:
    using StoredInputs = std::vector<cppgc::Member<const execution::PlanningRDD>>;
    using Core = catalyst::QualifiedNative<NativeRDDCoreAttachment>;
    using StoredBoundaries = std::vector<cppgc::Member<const execution::SparkPlan>>;
    using BaseGCArgs = std::tuple<cppgc::Member<const execution::SparkPlan>, StoredInputs, Core, StoredBoundaries>;
    static BaseGCArgs prepare_base(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr,
        std::vector<Ptr>, NativeRDDCoreAttachment);
    NativeBatchPlanningRDD(execution::PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
        : PlanningRDD(access), base_fields_(std::move(args)) {}
public:
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningRDD::Trace(visitor); base_fields_.Trace(visitor); visitor->Trace(seal_failure_);
    }
private:
    friend struct NativeRDDGraphCompiler;
    // Same-call handoff from the encoder, after full EP validation. Never
    // stored on the planning object or accepted by the generic export API.
    void seal_for_execution(const NativeRDDCompiledRegion *prepared_inputless) const;
    void seal_for_execution() const final;
    const catalyst::PlanningFields<cppgc::Member<const execution::SparkPlan>, StoredInputs, Core, StoredBoundaries> base_fields_;
    enum class SealState { Uninitialized, Sealing, Sealed, Failed };
    mutable SealState seal_state_ = SealState::Uninitialized;
    mutable cppgc::Member<const catalyst::PlanningFailure> seal_failure_;
};
} // namespace lemo
#include "lemo/common/schema.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/native_planning/fixed_scan.hpp"

namespace lemo {
class NativeRangePlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeRangePlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::RangeExec>,
        NativePlanningServicesAttachment);
public:
    NativeRangePlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    execution::PlanningBorrow<const execution::RangeExec> range() const;
    std::shared_ptr<NativeRangeRDD> typed_core() const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeOneRowPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeOneRowPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, NativePlanningServicesAttachment);
public:
    NativeOneRowPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override {
        throw std::logic_error("OneRowRelation has no external file source");
    }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
execution::PlanningBorrow<const NativeOneRowPlanningRDD> find_native_one_row_input(const NativeBatchPlanningRDD &);
// Traverse actual Project/Filter OneToOne owners only; returns LocalTable or Range.
NativeBatchPlanningRDD::Ptr find_native_partition_input(const NativeBatchPlanningRDD &);
class NativeEmptyPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeEmptyPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr,
        NativePlanningServicesAttachment, NativeBatchPlanningRDD::Ptr = {}, NativeBatchPlanningRDD::Ptr = {});
public:
    NativeEmptyPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override {
        throw std::logic_error("native empty RDD has no fixed file source");
    }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeLocalTablePlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeLocalTablePlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::LocalTableScanExec>,
        NativePlanningServicesAttachment);
public:
    NativeLocalTablePlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    execution::PlanningBorrow<const execution::LocalTableScanExec> scan() const;
    std::shared_ptr<NativeLocalTableRDD> typed_core() const;
    const std::shared_ptr<const NativeLocalRelationData> &native_data() const;
    uint64_t slice_offset() const { return 0; }
    uint64_t slice_count() const;
    int32_t leaf_node_default_parallelism() const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeDataSourcePlanningRDD final : public NativeBatchPlanningRDD {
    using StoredPartitions = std::vector<cppgc::Member<const NativeFixedInputPartition>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const NativeFixedInput>, StoredPartitions,
        catalyst::QualifiedNative<StorageSchema>, uint64_t>;
    struct GCArgs { BaseGCArgs base; Fields fields; };
    friend struct catalyst::NodeFactory<NativeDataSourcePlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const execution::datasources::v2::BatchScanExec>, NativePlanningServicesAttachment);
    static GCArgs prepare(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const execution::columnar::InMemoryTableScanExec>, NativePlanningServicesAttachment,
        StorageSchema, uint64_t generation, uint32_t partitions);
public:
    NativeDataSourcePlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    std::shared_ptr<NativeDataSourceRDD> typed_core() const;
    const std::vector<uint32_t> &output_to_source_column() const;
    execution::PlanningBorrow<const NativeFixedInput> input() const;
    uint64_t cache_generation() const { return fields_.get<3>(); }
    const StorageSchema &source_schema() const;
    std::string source_identity() const;
    execution::SparkPlan::Attributes source_attributes() const;
    catalyst::PlanningChildrenView<const NativeFixedInputPartition> source_partitions() const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override { return local_self<NativeDataSourcePlanningRDD>(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
class NativeNarrowPlanningRDD final : public NativeBatchPlanningRDD {
    using OrderedMapping = std::optional<std::vector<std::optional<uint32_t>>>;
    friend OrderedMapping native_ordered_local_input_mapping(const NativeNarrowPlanningRDD &);
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const NativeSortBinding>, cppgc::Member<const NativeLimitBinding>,
        cppgc::Member<const NativeBatchPlanningRDD>> fields; };
    friend struct catalyst::NodeFactory<NativeNarrowPlanningRDD>;
    friend class NativeSparkPlanRDDBackend;
    static void validate_input(execution::SparkPlan::Ptr, Ptr, NativeSortBinding::Ptr, NativeLimitBinding::Ptr,
        const std::shared_ptr<const NativeRDDPlanningServices> &, const std::shared_ptr<SparkContext> &);
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr,
        NativePlanningServicesAttachment, NativeSortBinding::Ptr = {}, NativeLimitBinding::Ptr = {});
public:
    NativeNarrowPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void validate() const;
    Ptr parent() const;
    // First ancestor outside a Project/Filter chain, empty for other operators.
    Ptr projection_filter_input() const;
    std::shared_ptr<NativeNarrowRDD> typed_core() const;
    NativeSortBinding::Ptr sort_binding() const;
    NativeLimitBinding::Ptr limit_binding() const;
    Ptr boundary_rdd() const override { return parent()->boundary_rdd(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override { return parent()->source_rdd(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); mapping_.Trace(visitor); }
private:
    // Outer optional records whether the mapping has been evaluated.
    mutable catalyst::PlanningFields<std::optional<OrderedMapping>> mapping_{std::make_tuple(std::optional<OrderedMapping>{})};
    catalyst::PlanningFields<cppgc::Member<const NativeSortBinding>, cppgc::Member<const NativeLimitBinding>,
        cppgc::Member<const NativeBatchPlanningRDD>> fields_;
};
#define LEMO_NATIVE_BOUND_PLANNING_RDD(Name, Binding, BoundarySelf) \
class Name##PlanningRDD final : public NativeBatchPlanningRDD { \
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const Binding>> fields; }; \
    friend struct catalyst::NodeFactory<Name##PlanningRDD>; \
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr, NativePlanningServicesAttachment, Binding::Ptr); \
public: \
    Name##PlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept \
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {} \
    Ptr parent() const; \
    std::shared_ptr<Name##RDD> typed_core() const; \
    Binding::Ptr phase_binding() const; \
    std::vector<NativeRDDTaskInput> task_inputs() const override; \
    Ptr boundary_rdd() const override; \
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override; \
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); } \
private: catalyst::PlanningFields<cppgc::Member<const Binding>> fields_; \
};
LEMO_NATIVE_BOUND_PLANNING_RDD(NativeAggregate, NativeAggregatePhaseBinding, false)
LEMO_NATIVE_BOUND_PLANNING_RDD(NativeCollectLimit, NativeCollectLimitBinding, true)
LEMO_NATIVE_BOUND_PLANNING_RDD(NativeCollectTail, NativeCollectTailBinding, true)
LEMO_NATIVE_BOUND_PLANNING_RDD(NativeTakeOrdered, NativeTakeOrderedBinding, true)
#undef LEMO_NATIVE_BOUND_PLANNING_RDD
class NativeShuffledPlanningRDD;
class NativeWindowGroupLimitPlanningRDD final : public NativeBatchPlanningRDD {
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const NativeHashShuffleBinding>> fields; };
    friend struct catalyst::NodeFactory<NativeWindowGroupLimitPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr, NativePlanningServicesAttachment);
public:
    NativeWindowGroupLimitPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Ptr parent() const;
    std::shared_ptr<NativeWindowGroupLimitRDD> typed_core() const;
    execution::PlanningBorrow<const execution::window::WindowGroupLimitExec> actual() const;
    execution::PlanningBorrow<const NativeShuffledPlanningRDD> hash_reader() const;
    NativeHashShuffleBinding::Ptr hash_binding() const;
    void validate() const;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); }
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override {
        throw std::logic_error("WindowGroupLimit has a computed candidate boundary");
    }
private:
    catalyst::PlanningFields<cppgc::Member<const NativeHashShuffleBinding>> fields_;
};
class NativeWindowPlanningRDD final : public NativeBatchPlanningRDD {
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const NativeWindowBinding>> fields; };
    friend struct catalyst::NodeFactory<NativeWindowPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr,
        NativePlanningServicesAttachment, NativeWindowBinding::Ptr);
public:
    NativeWindowPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Ptr parent() const;
    NativeWindowBinding::Ptr window_binding() const;
    std::shared_ptr<NativeWindowRDD> typed_core() const;
    std::shared_ptr<NativeBroadcastJoinRDD> global_ntile_apply() const;
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    Ptr boundary_rdd() const override { return parent()->boundary_rdd(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override { return parent()->source_rdd(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<cppgc::Member<const NativeWindowBinding>> fields_;
};
class NativeCartesianMapPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeCartesianMapPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, Ptr, std::shared_ptr<NativeBatchShuffleDependency>);
public:
    NativeCartesianMapPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    Ptr parent() const;
    std::shared_ptr<NativeCartesianMapRDD> typed_core() const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeCartesianPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeCartesianPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr, Ptr);
public:
    NativeCartesianPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    execution::PlanningBorrow<const NativeCartesianMapPlanningRDD> input(size_t side) const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeShuffledPlanningRDD final : public NativeBatchPlanningRDD {
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const NativeHashShuffleBinding>,
        cppgc::Member<const execution::CollectLimitExec>, cppgc::Member<const execution::TakeOrderedAndProjectExec>,
        cppgc::Member<const NativeRangeShuffleBinding>, cppgc::Member<const execution::CollectTailExec>,
        cppgc::Member<const execution::exchange::ShuffleExchangeLike>> fields; };
    friend struct catalyst::NodeFactory<NativeShuffledPlanningRDD>;
    using InternalOrigin = std::variant<std::monostate, execution::PlanningBorrow<const execution::CollectLimitExec>,
        execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec>, execution::PlanningBorrow<const execution::CollectTailExec>>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr,
        std::shared_ptr<NativeBatchShuffleDependency>, NativePlanningServicesAttachment,
        NativeHashShuffleBinding::Ptr, InternalOrigin = {}, NativeRangeShuffleBinding::Ptr = {});
    static GCArgs prepare(execution::PlanningOwnerAccess &,
        execution::PlanningBorrow<const execution::adaptive::AQEShuffleReadExec>,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD>);
public:
    NativeShuffledPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Ptr parent() const;
    std::shared_ptr<NativeShuffledRDD> typed_core() const;
    NativeHashShuffleBinding::Ptr hash_binding() const;
    NativeRangeShuffleBinding::Ptr range_binding() const;
    execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike> actual_exchange() const;
    execution::PlanningBorrow<const catalyst::Partitioning> routing_partitioning() const;
    execution::PlanningBorrow<const execution::CollectLimitExec> collect_origin() const;
    execution::PlanningBorrow<const execution::CollectTailExec> tail_origin() const;
    execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec> take_ordered_origin() const;
    const std::shared_ptr<NativeBatchShuffleDependency> &dependency() const;
    const std::shared_ptr<const NativeShuffleHandle> &handle() const;
    const StorageSchema &input_schema() const;
    const std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> &partition_specs() const;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<cppgc::Member<const NativeHashShuffleBinding>, cppgc::Member<const execution::CollectLimitExec>,
        cppgc::Member<const execution::TakeOrderedAndProjectExec>, cppgc::Member<const NativeRangeShuffleBinding>,
        cppgc::Member<const execution::CollectTailExec>, cppgc::Member<const execution::exchange::ShuffleExchangeLike>> fields_;
};
class NativeBroadcastJoinPlanningRDD final : public NativeBatchPlanningRDD {
    struct GCArgs { BaseGCArgs base; std::tuple<cppgc::Member<const NativeBatchPlanningRDD>,
        catalyst::QualifiedNative<NativeBroadcastBuild>> fields; };
    friend struct catalyst::NodeFactory<NativeBroadcastJoinPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr, Ptr,
        NativeBroadcastBuild, NativePlanningServicesAttachment);
public:
    NativeBroadcastJoinPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Ptr stream() const;
    Ptr build() const;
    bool is_nested_loop() const;
    bool has_computed_keys() const;
    execution::joins::NativeBroadcastJoinSides sides() const;
    bool build_left() const;
    // Logical left/right order is independent of the streamed/build roles.
    Ptr logical_input(bool right) const;
    std::vector<uint32_t> key_ordinals(bool build_side) const;
    const NativeBroadcastBuild &declaration() const { return fields_.get<1>().get(); }
    void validate() const;
    Ptr boundary_rdd() const override;
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<cppgc::Member<const NativeBatchPlanningRDD>,
        catalyst::QualifiedNative<NativeBroadcastBuild>> fields_;
};
class NativeJoinPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeJoinPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr,
        Ptr, Ptr, NativePlanningServicesAttachment);
public:
    NativeJoinPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    Ptr left_input() const;
    Ptr right_input() const;
    execution::PlanningBorrow<const NativeShuffledPlanningRDD> left() const;
    execution::PlanningBorrow<const NativeShuffledPlanningRDD> right() const;
    // Derived from immutable actual parents; no new stored domain authority.
    bool computed_input(bool right) const;
    bool single_input_domain() const;
    NativeHashShuffleBinding::Ptr input_hash_binding(bool right) const;
    std::vector<uint32_t> input_key_ordinals(bool right) const;
    void validate_inputs() const;
    static bool matches_hash_input_key(Ptr, execution::PlanningBorrow<const NativeShuffledPlanningRDD>,
        size_t, catalyst::Expression::Ptr);
    std::shared_ptr<NativeJoinRDD> typed_core() const;
    Ptr boundary_rdd() const override;
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeCoalescedPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeCoalescedPlanningRDD>;
    friend class NativeSparkPlanRDDBackend;
    static void validate_input(const execution::CoalesceExec &, Ptr,
        const std::shared_ptr<const NativeRDDPlanningServices> &, const std::shared_ptr<SparkContext> &);
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, Ptr,
        NativePlanningServicesAttachment, NativePartitionGroups);
public:
    NativeCoalescedPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    Ptr parent() const;
    std::shared_ptr<NativeCoalescedRDD> typed_core() const;
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    Ptr boundary_rdd() const override { return self(); }
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override { return parent()->source_rdd(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
class NativeUnionPlanningRDD final : public NativeBatchPlanningRDD {
    using GCArgs = BaseGCArgs;
    friend struct catalyst::NodeFactory<NativeUnionPlanningRDD>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::SparkPlan::Ptr, std::vector<Ptr>, NativePlanningServicesAttachment);
public:
    NativeUnionPlanningRDD(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeBatchPlanningRDD(access, std::move(args)) {}
    std::vector<Ptr> parents() const;
    std::shared_ptr<NativeUnionRDD> typed_core() const;
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    Ptr boundary_rdd() const override;
    execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const override;
    void Trace(cppgc::Visitor *visitor) const override { NativeBatchPlanningRDD::Trace(visitor); }
};
} // namespace lemo

namespace lemo {
struct NativeRDDTaskPortBinding { uint32_t physical_port = 0, native_port = 0; };
struct NativeRDDTaskInput {
    execution::SparkPlan::Ptr boundary;
    NativeBatchPlanningRDD::Ptr owner;
};
enum class NativeRDDRegionInputRole { Boundary, SourceComputationOutput, OrderedLocalInput };
struct NativeRDDRegionInput {
    execution::SparkPlan::Ptr boundary;
    NativeBatchPlanningRDD::Ptr owner;
    std::optional<StorageSchema> storage_schema;
    NativeRDDRegionInputRole role = NativeRDDRegionInputRole::Boundary;
    // Producer-prepared business layout, when already available. The schema
    // above remains the independent boundary declaration and is checked.
    execution::PlanningBorrow<const NativeRDDOutputLayout> prepared_layout;
};
execution::PlanningBorrow<const NativeRDDOutputLayout> prepare_native_rdd_input_layout(const NativeRDDRegionInput &);
struct NativeRDDRegionSelection {
    NativeBatchPlanningRDD::Ptr root;
    std::vector<NativeRDDRegionInput> inputs;
};
struct NativeRDDCompiledRegion {
    std::shared_ptr<const TaskComputationBase> computation;
    uint32_t source_port = 0;
    std::vector<NativeRDDTaskPortBinding> ports;
    NativeRDDOutputLayout::Ptr output_layout;
};
// Explicit owned-value preparation for protocol/core handoffs. If a layout is
// already available, read its schema instead of preparing another output.
StorageSchema prepare_native_rdd_output_schema(const NativeBatchPlanningRDD &, const std::optional<StorageSchema> & = {});
// Keep lossless payload projections out of the scalar partition recipe.
execution::PlanningBorrow<const NativeRangePlanningRDD> native_range_value_input(const NativeBatchPlanningRDD &);
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchPlanningRDD &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_rdd_region(const NativeRDDRegionSelection &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_full_outer_stage_body(const NativeNarrowPlanningRDD &,
    const NativeRDDRegionInput &input, const std::optional<StorageSchema> &output_storage = {});
execution::PlanningBorrow<const NativeNarrowPlanningRDD> native_full_outer_input(const NativeBatchPlanningRDD &);
// The body always retains Format82's single typed-input/nonempty STRUCT proof.
// A zero-business-output body exposes only a private marker schema and has no
// public output_layout; only its ordinary output consumer signs that layout.
NativeRDDCompiledRegion compile_native_expand_body(const NativeNarrowPlanningRDD &, const NativeRDDRegionInput &input,
    const std::optional<StorageSchema> &output_storage = {});
NativeRDDCompiledRegion compile_native_expand_output(const NativeNarrowPlanningRDD &,
    const std::optional<StorageSchema> &output_storage = {});
NativeRDDCompiledRegion compile_native_local_sort_lineage(const NativeRDDRegionSelection &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_keyed_chain_lineage(const NativeRDDRegionSelection &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_sample_body(const NativeNarrowPlanningRDD &, const NativeRDDRegionInput &,
    const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_aggregate_core(const NativeAggregatePlanningRDD &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_aggregate_output_sort(const NativeAggregatePlanningRDD &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_ordered_join_core(const NativeRDDRegionSelection &, const StorageSchema &, bool hash_lineage);
NativeRDDCompiledRegion compile_native_join_output_sort(const NativeBatchPlanningRDD &, const StorageSchema &, bool hash_lineage);
NativeRDDCompiledRegion compile_native_union_branch(const NativeUnionPlanningRDD &, size_t, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_union_concat(const NativeUnionPlanningRDD &, const std::optional<StorageSchema> & = {});
NativeRDDCompiledRegion compile_native_coalesced_region(const NativeBatchPlanningRDD &, const std::optional<StorageSchema> & = {});
// True only for deterministic row-local source pipelines that can be regrouped without materialization.
bool native_coalesced_source_input(const NativeCoalescedPlanningRDD &);
NativeRDDCompiledRegion compile_native_coalesced_output(const NativeCoalescedPlanningRDD &, const std::optional<StorageSchema> & = {});
execution::PlanningBorrow<const NativeCoalescedPlanningRDD> native_coalesced_input(const NativeBatchPlanningRDD &);
execution::PlanningBorrow<const NativeUnionPlanningRDD> native_union_input(const NativeBatchPlanningRDD &);
execution::PlanningBorrow<const NativeWindowPlanningRDD> native_window_input(const NativeBatchPlanningRDD &);
// Public computed consumers may read a collection Final, never its map Candidate.
void qualify_native_collection_final_output(const NativeBatchPlanningRDD &);
// Complete-input cutoff for Expand and the set-only ReplicateRows consumer.
execution::PlanningBorrow<const NativeNarrowPlanningRDD> native_expand_input(const NativeBatchPlanningRDD &);
execution::PlanningBorrow<const NativeNarrowPlanningRDD> native_sample_input(const NativeBatchPlanningRDD &);
// Semantic lineage, distinct from the P/F-only compilation cutoff lookup.
bool native_expand_in_local_lineage(const NativeBatchPlanningRDD &);
std::optional<std::vector<std::optional<uint32_t>>> native_ordered_local_input_mapping(const NativeNarrowPlanningRDD &);
// A zero-business-column input needs an owning index for the public output
// projection, so row-domain retention cannot expose its private witness.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_window(duckdb::Connection &, const execution::window::WindowExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator>, duckdb::TableIndex,
    std::optional<duckdb::TableIndex> zero_input_projection = {},
    std::optional<duckdb::TableIndex> value_input_projection = {});
} // namespace lemo

namespace lemo::execution::window { class WindowGroupLimitExec; }
namespace lemo {
// Build the candidate computation only; the RDD owner proves Partial/Final domains.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_window_group_limit(duckdb::Connection &,
    const execution::window::WindowGroupLimitExec &, duckdb::unique_ptr<duckdb::LogicalOperator>,
    duckdb::TableIndex, duckdb::TableIndex);
}
