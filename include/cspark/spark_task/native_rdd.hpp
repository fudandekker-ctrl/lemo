#pragma once
#include "cspark/spark_task/unary.hpp"
#include "cspark/execution/range_exec.hpp"
#include "cspark/native_planning/row_domain_binding.hpp"
#include "cspark/execution/local_table_scan_exec.hpp"
#include "cspark/duckdb/local_relation_data.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/native_planning/aggregate_state_binding.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include "cspark/execution/spark_plan.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/native_planning/hash_contract.hpp"
#include "cspark/rdd/rdd.hpp"
#include <optional>
#include <variant>
#include <limits>
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/execution/shuffle_partition_spec.hpp"
#include "cspark/execution/joins/shuffled_hash_join_exec.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
#include "cspark/rdd/native_shuffle_host.hpp"
namespace duckdb { class Connection; }
namespace cspark {
class DuckDBExecutor;
// A real compilation connection with an exclusively owned session/catalog
// scope. Services must supply the query's actual binding environment.
class NativeRDDCompileSession {
public:
    virtual ~NativeRDDCompileSession() = default;
    virtual duckdb::Connection &connection() = 0;
};
// Every returned location remains valid for this typed lease's whole lifetime.
// A provider may locate only the supplied selected URIs, never resolve latest,
// resplit, substitute another snapshot, or discover additional input files.
class NativeRDDInputLease {
public:
    virtual ~NativeRDDInputLease() = default;
    virtual std::string resolve_selected_uri(const std::string &) = 0;
};
// Services/leases must not retain a TaskContext strongly: Context completion
// listeners retain input lifetime, so a Task back-reference would form a cycle.
class NativeRDDPlanningServices {
public:
    virtual ~NativeRDDPlanningServices() = default;
    virtual std::shared_ptr<SparkContext> spark_context() const = 0;
    virtual std::unique_ptr<NativeRDDCompileSession> open_compile_session() const = 0;
};
// Only task-local computation installs these services. Master EP compilation
// needs the planning base, never a dummy executor/lease provider.
class NativeRDDTaskServices : public NativeRDDPlanningServices {
public:
    // Unique ownership makes each compute attempt's executor independent.
    // TaskContext is borrowed only for this call; retain weak/token cancellation
    // associations, never a strong Context in services/executor/lease callbacks.
    virtual std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const = 0;
    // selected_uris is borrowed for the call; the returned lease owns all
    // required locator values/resources until native stream closure.
    virtual std::unique_ptr<NativeRDDInputLease> open_input_lease(
        const std::vector<std::string> &selected_uris, std::shared_ptr<DuckDBExecutor>) const = 0;
};
class NativeBatchRDD;
class NativeNarrowRDD;
class NativeUnionRDD;
class NativeCoalescedRDD;
class NativeWindowRDD;
class NativeAggregateRDD;
// Expected storage layout for one actual RDD owner. It is not native execution
// qualification: validate_native requires the independently issued lifting proof.
class NativeRDDOutputLayout final {
public:
    NativeRDDOutputLayout(const NativeRDDOutputLayout &) = default;
    const std::shared_ptr<const NativeBatchRDD> &owner() const { return owner_; }
    const execution::SparkPlan::Attributes &business_attributes() const { return attributes_; }
    const Schema &storage_schema() const { return schema_; }
    const std::vector<uint32_t> &business_to_storage() const { return mapping_; }
    const std::optional<uint32_t> &row_carrier_ordinal() const { return row_carrier_; }
    void validate(const NativeBatchRDD &, const Schema &) const;
    void validate_native(const NativeBatchRDD &, duckdb::LogicalOperator &, const NativeRowDomainBinding &) const;
private:
    NativeRDDOutputLayout(std::shared_ptr<const NativeBatchRDD>,std::optional<Schema>);
    static execution::SparkPlan::Attributes actual_attributes(const NativeBatchRDD &);
    std::shared_ptr<const NativeBatchRDD> owner_;
    execution::SparkPlan::Attributes attributes_;
    Schema schema_;
    std::vector<uint32_t> mapping_;
    std::optional<uint32_t> row_carrier_;
    friend NativeRDDOutputLayout native_rdd_output_layout(const NativeBatchRDD &,const std::optional<Schema> &);
};
NativeRDDOutputLayout native_rdd_output_layout(const NativeBatchRDD &,const std::optional<Schema> & = {});
// Metadata qualification only. Every inherited order key must remain an
// unchanged direct input occurrence; no native execution proof is issued here.
std::optional<std::vector<std::optional<uint32_t>>> native_ordered_local_input_mapping(const NativeNarrowRDD &);

class TaskComputationBase;
struct NativeRDDTaskPortBinding { uint32_t physical_port = 0, native_port = 0; };
// Temporary strong owners: never store a self entry on its RDD.
struct NativeRDDTaskInput {
    execution::SparkPlan::Ptr boundary;
    std::shared_ptr<const NativeBatchRDD> owner;
};
enum class NativeRDDRegionInputRole { Boundary, SourceComputationOutput, OrderedLocalInput };
struct NativeRDDRegionInput {
    execution::SparkPlan::Ptr boundary;
    std::shared_ptr<const NativeBatchRDD> owner;
    // Boundary-role Source/Shuffle schemas must equal their fixed/sealed
    // physical input. Computed Join/Sort/Aggregate/Limit cuts use complete outputs.
    std::optional<Schema> storage_schema;
    // A selected Sort/Aggregate/Limit may consume its real immediate Source RDD's
    // computed output. This is a distinct, fully sealed positional layout.
    NativeRDDRegionInputRole role = NativeRDDRegionInputRole::Boundary;
};
struct NativeRDDRegionSelection {
    std::shared_ptr<const NativeBatchRDD> root;
    std::vector<NativeRDDRegionInput> inputs;
};
struct NativeRDDCompiledRegion {
    std::shared_ptr<const TaskComputationBase> computation;
    uint32_t source_port = 0; // Single-input compatibility only; zero for multi-input.
    std::vector<NativeRDDTaskPortBinding> ports;
    std::shared_ptr<const NativeRDDOutputLayout> output_layout; // Description returned after the compiler validates actual lifting and seals its computation.
};
// Pure synchronous whole-region compilation. Opens only the mandatory binding
// session; never requests partitions, opens input leases, executes or caches.
Schema native_rdd_task_output_schema(const NativeBatchRDD &, const std::optional<Schema> & = {});
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchRDD &, const std::optional<Schema> & = {});
NativeRDDCompiledRegion compile_native_rdd_region(const NativeRDDRegionSelection &, const std::optional<Schema> & = {});
// Selected actual local Sort with native bound-slot lineage. Ordinary Sort
// compilation retains its existing 39/40 capability.
NativeRDDCompiledRegion compile_native_local_sort_lineage(const NativeRDDRegionSelection &, const std::optional<Schema> & = {});
// Exact selected Hash reader/grouped Final chain, using existing certified
// lineage codecs. No arbitrary RDD or map Partial receives this capability.
NativeRDDCompiledRegion compile_native_keyed_chain_lineage(const NativeRDDRegionSelection &, const std::optional<Schema> & = {});
// Exact actual SortAggregate phase split; no generic deferred-order capability.
NativeRDDCompiledRegion compile_native_aggregate_core(const NativeAggregateRDD &, const std::optional<Schema> & = {});
NativeRDDCompiledRegion compile_native_aggregate_output_sort(const NativeAggregateRDD &, const std::optional<Schema> & = {});
// Actual Union phases: branch index is an occurrence, not a deduplicated parent.
// Recheck frozen partition owners without source discovery or iterator execution.
NativeRDDCompiledRegion compile_native_union_branch(const NativeUnionRDD &, size_t branch, const std::optional<Schema> & = {});
NativeRDDCompiledRegion compile_native_union_concat(const NativeUnionRDD &, const std::optional<Schema> & = {});
// Actual grouped-source scope, optionally below deterministic Project/Filter.
// A borrowed result remains owned by the supplied immutable RDD lineage.
const NativeCoalescedRDD *native_coalesced_input(const NativeBatchRDD &);
NativeRDDCompiledRegion compile_native_coalesced_region(const NativeBatchRDD &, const std::optional<Schema> & = {});
// Actual ordinary Union scope, optionally below deterministic Project/Filter.
// Computed consumers bind its complete common output through an explicit cut.
const NativeUnionRDD *native_union_input(const NativeBatchRDD &);
// Actual global Window scope, optionally below deterministic Project/Filter.
// Upper consumers require its complete common output through an explicit cut.
const NativeWindowRDD *native_window_input(const NativeBatchRDD &);
class NativeDataSourceRDD;
// Genuine RDD metadata and execution, not an alias to PhysicalRDDGraph. The
// region is a detached clone so SparkPlan's cached RDD cannot retain itself.
class NativeBatchRDD : public rdd::RDD<duckdb::DataChunk> {
public:
    const execution::SparkPlan::Ptr &region() const { return region_; }
    const execution::SparkPlan::Ptr &input_boundary() const;
    virtual std::vector<NativeRDDTaskInput> task_inputs() const;
    std::shared_ptr<const execution::datasources::v2::BatchScanExec> scan_boundary() const;
    virtual const NativeBatchRDD &boundary_rdd() const = 0;
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const { return services_; }
    virtual const NativeDataSourceRDD &source_rdd() const = 0;
    IteratorPtr compute(const rdd::Partition &, TaskContext &) const final;
    std::string formatted_class_name() const override { return "NativeBatchRDD"; }
protected:
    NativeBatchRDD(std::shared_ptr<SparkContext>, Dependencies,
        execution::SparkPlan::Ptr detached, std::shared_ptr<const NativeRDDPlanningServices>);
private:
    const execution::SparkPlan::Ptr region_;
    const std::vector<execution::SparkPlan::Ptr> boundaries_;

    const std::shared_ptr<const NativeRDDPlanningServices> services_;
};
// Spark UnionRDD concatenates actual parent partition domains. It owns no rows,
// local operator, Shuffle or TaskContext. Direct iterator execution remains
// refused until native parent RDD/Task partition identities are separately bound.
class NativeUnionRDDPartition final : public rdd::Partition {
public:
    NativeUnionRDDPartition(int32_t index, size_t parent_index, std::shared_ptr<const rdd::Partition> parent_partition)
        : index_(index), parent_index_(parent_index), parent_partition_(std::move(parent_partition)) {
        if(index_<0 || !parent_partition_)throw std::invalid_argument("native Union partition requires its actual parent partition");
    }
    int32_t index() const override { return index_; }
    size_t parent_index() const { return parent_index_; }
    const std::shared_ptr<const rdd::Partition> &parent_partition() const { return parent_partition_; }
private:
    const int32_t index_;
    const size_t parent_index_;
    const std::shared_ptr<const rdd::Partition> parent_partition_;
};
class NativeUnionRDD final : public NativeBatchRDD {
public:
    const std::vector<std::shared_ptr<NativeBatchRDD>> &parents() const { return parents_; }
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    const NativeBatchRDD &boundary_rdd() const override;
    const NativeDataSourceRDD &source_rdd() const override;
    std::string formatted_class_name() const override { return "NativeUnionRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    friend class NativeBatchRDD;
    NativeUnionRDD(std::vector<std::shared_ptr<NativeBatchRDD>>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const NativeUnionRDDPartition &actual_partition(const rdd::Partition &) const;
    const std::vector<std::shared_ptr<NativeBatchRDD>> parents_;
    Partitions partitions_;
};
// Pure partition metadata strategy. The caller independently validates the
// returned ownership/coverage. It cannot execute, rediscover or rewrite inputs.
class NativePartitionCoalescer {
public:
    using Group = std::vector<std::shared_ptr<const rdd::Partition>>;
    using Groups = std::vector<Group>;
    virtual ~NativePartitionCoalescer() = default;
    virtual Groups coalesce(int32_t requested, const rdd::RDDNode::Partitions &) const = 0;
};
class NativeContiguousPartitionCoalescer final : public NativePartitionCoalescer {
public:
    Groups coalesce(int32_t requested, const rdd::RDDNode::Partitions &) const override;
};
class NativeCoalescedRDDPartition final : public rdd::Partition {
public:
    NativeCoalescedRDDPartition(int32_t, NativePartitionCoalescer::Group);
    int32_t index() const override { return index_; }
    const NativePartitionCoalescer::Group &parent_partitions() const { return parents_; }
    const std::vector<int32_t> &parent_indices() const { return indices_; }
private:
    const int32_t index_;
    const NativePartitionCoalescer::Group parents_;
    std::vector<int32_t> indices_;
};
// One many-to-one narrow dependency, no Shuffle or parent materialization.
class NativeCoalescedRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    void validate() const;
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    std::string formatted_class_name() const override { return "NativeCoalescedRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    friend class NativeBatchRDD;
    NativeCoalescedRDD(std::shared_ptr<NativeBatchRDD>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>, NativePartitionCoalescer::Groups);
    const NativeCoalescedRDDPartition &actual_partition(const rdd::Partition &) const;
    const std::shared_ptr<NativeBatchRDD> parent_;
    Partitions partitions_;
};
// First actual Range slice domain: explicit numSlices=1 only. Bounds remain
// owned by RangeExec and the existing native compiler; no stored row values.
class NativeRangeRDDPartition final : public rdd::Partition {
public:
    int32_t index() const override { return 0; }
};
class NativeRangeRDD final : public NativeBatchRDD {
public:
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    const std::shared_ptr<const execution::RangeExec> &range() const { return range_; }
    std::string formatted_class_name() const override { return "NativeRangeRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override { return {}; }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeRangeRDD(std::shared_ptr<SparkContext>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<const execution::RangeExec> range_;
    Partitions partitions_;
};
// The actual Spark local collection slice, not a file source or external port.
class NativeLocalTableRDDPartition final : public rdd::Partition {
public:
    explicit NativeLocalTableRDDPartition(uint64_t count) : count_(count) {
        if (!count_) throw std::invalid_argument("native LocalTableScan requires a nonempty slice");
    }
    int32_t index() const override { return 0; }
    uint64_t offset() const { return 0; }
    uint64_t count() const { return count_; }
private:
    const uint64_t count_;
};
class NativeLocalTableRDD final : public NativeBatchRDD {
public:
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    const std::shared_ptr<const execution::LocalTableScanExec> &scan() const { return scan_; }
    const std::shared_ptr<const NativeLocalRelationData> &native_data() const { return data_; }
    uint64_t slice_offset() const { return 0; }
    uint64_t slice_count() const { return count_; }
    int32_t leaf_node_default_parallelism() const { return parallelism_; }
    std::string formatted_class_name() const override { return "NativeLocalTableRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override { return {}; }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeLocalTableRDD(std::shared_ptr<SparkContext>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<const execution::LocalTableScanExec> scan_;
    const std::shared_ptr<const NativeLocalRelationData> data_;
    const uint64_t count_;
    const int32_t parallelism_;
    Partitions partitions_;
};
class NativeSourceRDDPartition final : public rdd::Partition {
public:
    NativeSourceRDDPartition(int32_t index, std::shared_ptr<const NativeFixedInputPartition> input)
        : index_(index), input_(std::move(input)) {
        if (index_ < 0 || !input_) throw std::invalid_argument("native source RDD partition requires index and input");
    }
    int32_t index() const override { return index_; }
    const std::shared_ptr<const NativeFixedInputPartition> &input() const { return input_; }
private:
    const int32_t index_;
    const std::shared_ptr<const NativeFixedInputPartition> input_;
};
class NativeDataSourceRDD final : public NativeBatchRDD {
public:
    const NativeDataSourceRDD &source_rdd() const override { return *this; }
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const std::vector<uint32_t> &output_to_source_column() const { return mapping_; }
    const std::shared_ptr<const NativeFixedInput> &input() const { return input_; }
    std::string formatted_class_name() const override { return "NativeDataSourceRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeDataSourceRDD(std::shared_ptr<SparkContext>, execution::SparkPlan::Ptr detached,
        catalyst::Batch::Partitions, std::shared_ptr<const NativeRDDPlanningServices>);
    Partitions partitions_;
    std::vector<uint32_t> mapping_;
    std::shared_ptr<const NativeFixedInput> input_;
};
using NativeBatchShuffleDependency = rdd::ShuffleDependency<int32_t, duckdb::DataChunk, void, duckdb::DataChunk>;
class NativeShuffledRDDPartition final : public rdd::Partition {
public:
    NativeShuffledRDDPartition(int32_t index, std::shared_ptr<const execution::ShufflePartitionSpec> spec)
        : index_(index), spec_(std::move(spec)) {
        const auto range=std::dynamic_pointer_cast<const execution::CoalescedPartitionSpec>(spec_);
        if (index_ < 0 || index_ == std::numeric_limits<int32_t>::max() || !range ||
            range->start_reducer_index != index_ || range->end_reducer_index != index_ + 1)
            throw std::invalid_argument("native Shuffle partition requires ordinary CoalescedPartitionSpec [i,i+1)");
    }
    int32_t index() const override { return index_; }
    const std::shared_ptr<const execution::ShufflePartitionSpec> &spec() const { return spec_; }
private:
    const int32_t index_;
    const std::shared_ptr<const execution::ShufflePartitionSpec> spec_;
};
// Immutable qualification for the native batch hash family. Ordinals refer
// to the sealed producer storage schema, preserving key order and repetitions.
class NativeHashShuffleBinding final {
public:
    const native_physical::NativeHashContract &hash() const { return hash_; }
    const std::vector<uint32_t> &input_ordinals() const { return input_ordinals_; }
    const std::vector<catalyst::ExprId> &key_expr_ids() const { return key_expr_ids_; }
    void validate(const catalyst::HashPartitioning &, const execution::SparkPlan::Attributes &, const Schema &) const;
    bool matches_key(size_t, const catalyst::AttributeReference &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeHashShuffleBinding(const catalyst::HashPartitioning &, execution::SparkPlan::Attributes, Schema);
    const int32_t buckets_;
    const execution::SparkPlan::Attributes input_;
    const Schema schema_;
    const std::vector<uint32_t> input_ordinals_;
    const std::vector<catalyst::ExprId> key_expr_ids_;
    const native_physical::NativeHashContract hash_;
};
class NativeShuffledRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<NativeBatchShuffleDependency> &dependency() const { return dependency_; }
    const std::shared_ptr<const NativeShuffleHandle> &handle() const { return handle_; }
    const Schema &input_schema() const { return input_schema_; }
    const std::shared_ptr<const execution::CollectLimitExec> &collect_origin() const;
    const std::shared_ptr<const execution::TakeOrderedAndProjectExec> &take_ordered_origin() const;
    const std::shared_ptr<const NativeHashShuffleBinding> &hash_binding() const { return hash_binding_; }
    const std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> &partition_specs() const { return specs_; }
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    rdd::Partitioner::Ptr partitioner() const override { return partitioner_; }
    std::string formatted_class_name() const override { return "NativeShuffledRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    using InternalOrigin = std::variant<std::monostate, std::shared_ptr<const execution::CollectLimitExec>,
        std::shared_ptr<const execution::TakeOrderedAndProjectExec>>;
    NativeShuffledRDD(std::shared_ptr<NativeBatchRDD>, execution::SparkPlan::Ptr,
        std::shared_ptr<NativeBatchShuffleDependency>, std::shared_ptr<const NativeRDDPlanningServices>,
        std::shared_ptr<const NativeHashShuffleBinding>, InternalOrigin = {});
    const std::shared_ptr<NativeBatchRDD> parent_;
    const InternalOrigin internal_origin_;
    const std::shared_ptr<NativeBatchShuffleDependency> dependency_;
    const std::shared_ptr<const NativeShuffleHandle> handle_;
    const Schema input_schema_;
    const std::shared_ptr<const NativeHashShuffleBinding> hash_binding_;
    const std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> specs_;
    const rdd::Partitioner::Ptr partitioner_;
    Partitions partitions_;
};
class NativeJoinRDDPartition final : public rdd::Partition {
public:
    NativeJoinRDDPartition(int32_t index, std::shared_ptr<const rdd::Partition> left,
        std::shared_ptr<const rdd::Partition> right);
    int32_t index() const override { return index_; }
    const std::shared_ptr<const rdd::Partition> &left() const { return left_; }
    const std::shared_ptr<const rdd::Partition> &right() const { return right_; }
private:
    const int32_t index_;
    const std::shared_ptr<const rdd::Partition> left_, right_;
};
// Source SHJ zipPartitions control semantics; native DuckDB compiles the whole
// selected two-input region. No callback evaluates Join rows or child iterators.
class NativeJoinRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeShuffledRDD> &left() const { return left_; }
    const std::shared_ptr<NativeShuffledRDD> &right() const { return right_; }
    const NativeBatchRDD &boundary_rdd() const override;
    const NativeDataSourceRDD &source_rdd() const override;
    std::string formatted_class_name() const override { return "NativeJoinRDD"; }
protected:
    Partitions get_partitions() const override;
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeJoinRDD(std::shared_ptr<NativeShuffledRDD>, std::shared_ptr<NativeShuffledRDD>,
        execution::SparkPlan::Ptr, std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<NativeShuffledRDD> left_, right_;
};
// Frozen native ordering facts for the actual unchanged prepared Sort. This
// certificate owns descriptions only, never a Connection, Binder or evaluator.
class NativeSortBinding final {
public:
    const catalyst::SortOrder::Ordering &orders() const { return orders_; }
    const std::vector<std::optional<uint32_t>> &input_ordinals() const { return ordinals_; }
    void validate(const execution::SortExec &, const execution::SparkPlan::Attributes &, const Schema &) const;
    void revalidate(duckdb::Connection &, const execution::SortExec &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeSortBinding(duckdb::Connection &, const execution::SortExec &, Schema);
    const execution::SparkPlan::Attributes input_;
    const Schema schema_;
    const catalyst::SortOrder::Ordering original_orders_, orders_;
    const std::vector<std::optional<uint32_t>> ordinals_;
    const bool global_;
    const int32_t spill_frequency_;
};
// These are actual CollectLimit internal RDD phases, never synthetic physical
// LocalLimit/GlobalLimit or Exchange nodes. Bounds belong to the selected Collect.
enum class NativeCollectLimitScope { Candidate, Final };
class NativeCollectLimitBinding final {
public:
    NativeCollectLimitScope scope() const { return scope_; }
    int32_t upper_bound() const { return actual_->limit(); }
    int32_t offset() const { return actual_->offset(); }
    const std::optional<uint64_t> &count() const { return bounds_.count; }
    uint64_t skip() const { return bounds_.skip; }
    const std::shared_ptr<const execution::CollectLimitExec> &actual() const { return actual_; }
    const std::shared_ptr<const NativeRDDOutputLayout> &input_layout() const { return input_layout_; }
    void validate(const execution::CollectLimitExec &,const NativeBatchRDD &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeCollectLimitBinding(const execution::CollectLimitExec &,NativeCollectLimitScope,std::shared_ptr<const NativeBatchRDD>);
    const std::shared_ptr<const execution::CollectLimitExec> actual_;
    const NativeCollectLimitScope scope_;
    const NativeLimitBounds bounds_;
    const std::shared_ptr<const NativeRDDOutputLayout> input_layout_;
};
class NativeCollectLimitRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<const NativeCollectLimitBinding> &phase_binding() const { return binding_; }
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    std::string formatted_class_name() const override { return "NativeCollectLimitRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeCollectLimitRDD(std::shared_ptr<NativeBatchRDD>,execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>,std::shared_ptr<const NativeCollectLimitBinding>);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<const NativeCollectLimitBinding> binding_;
};
// Actual TakeOrdered internal phases preserve the original PP region. Candidate
// retains every child column and never evaluates the selected projection.
enum class NativeTakeOrderedScope { Candidate, Final };
class NativeTakeOrderedBinding final {
public:
    NativeTakeOrderedScope scope() const { return scope_; }
    const std::shared_ptr<const execution::TakeOrderedAndProjectExec> &actual() const { return actual_; }
    const catalyst::SortOrder::Ordering &orders() const { return orders_; }
    const std::vector<uint32_t> &input_ordinals() const { return ordinals_; }
    int32_t upper_bound() const { return actual_->limit(); }
    int32_t offset() const { return actual_->offset(); }
    const std::optional<uint64_t> &count() const { return bounds_.count; }
    uint64_t skip() const { return bounds_.skip; }
    const std::shared_ptr<const NativeRDDOutputLayout> &input_layout() const { return input_layout_; }
    execution::SparkPlan::Attributes output_attributes() const;
    void validate(const execution::TakeOrderedAndProjectExec &, const NativeBatchRDD &) const;
    void revalidate(duckdb::Connection &, const execution::TakeOrderedAndProjectExec &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeTakeOrderedBinding(duckdb::Connection &,const execution::TakeOrderedAndProjectExec &,
        NativeTakeOrderedScope,std::shared_ptr<const NativeBatchRDD>);
    const std::shared_ptr<const execution::TakeOrderedAndProjectExec> actual_;
    const NativeTakeOrderedScope scope_;
    const NativeLimitBounds bounds_;
    const std::shared_ptr<const NativeRDDOutputLayout> input_layout_;
    const catalyst::SortOrder::Ordering orders_;
    const std::vector<uint32_t> ordinals_;
};
class NativeTakeOrderedRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<const NativeTakeOrderedBinding> &phase_binding() const { return binding_; }
    std::vector<NativeRDDTaskInput> task_inputs() const override;
    const NativeBatchRDD &boundary_rdd() const override { return *this; }
    const NativeDataSourceRDD &source_rdd() const override;
    std::string formatted_class_name() const override { return "NativeTakeOrderedRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeTakeOrderedRDD(std::shared_ptr<NativeBatchRDD>,execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>,std::shared_ptr<const NativeTakeOrderedBinding>);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<const NativeTakeOrderedBinding> binding_;
};
enum class NativeLimitScope { Local, Global };
// Original BaseLimit phase facts for an actual same-query parent. No row
// computation, reader, Stage identity or implicit shuffle is owned here.
class NativeLimitBinding final {
public:
    NativeLimitScope scope() const { return scope_; }
    int32_t upper_bound() const { return upper_; }
    int32_t offset() const { return offset_; }
    const std::optional<uint64_t> &count() const { return bounds_.count; }
    uint64_t skip() const { return bounds_.skip; }
    const std::shared_ptr<const NativeRDDOutputLayout> &input_layout() const { return input_layout_; }
    const catalyst::SortOrder::Ordering &required_input_ordering() const { return ordering_; }
    void validate(const execution::BaseLimitExec &,const NativeBatchRDD &) const;
private:
    friend class NativeSparkPlanRDDBackend;
    NativeLimitBinding(const execution::BaseLimitExec &,std::shared_ptr<const NativeBatchRDD>);
    const std::shared_ptr<const execution::BaseLimitExec> actual_;
    const NativeLimitScope scope_;
    const int32_t upper_,offset_;
    const NativeLimitBounds bounds_;
    const std::shared_ptr<const NativeRDDOutputLayout> input_layout_;
    const catalyst::SortOrder::Ordering ordering_;
};
class NativeNarrowRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<const NativeSortBinding> &sort_binding() const { return sort_binding_; }
    const std::shared_ptr<const NativeLimitBinding> &limit_binding() const { return limit_binding_; }
    const NativeDataSourceRDD &source_rdd() const override { return parent_->source_rdd(); }
    const NativeBatchRDD &boundary_rdd() const override { return parent_->boundary_rdd(); }
    std::string formatted_class_name() const override { return "NativeNarrowRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeNarrowRDD(std::shared_ptr<NativeBatchRDD> parent, execution::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices>, std::shared_ptr<const NativeSortBinding>, std::shared_ptr<const NativeLimitBinding>);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<const NativeSortBinding> sort_binding_;
    const std::shared_ptr<const NativeLimitBinding> limit_binding_;
};
// Immutable phase proof for an actual original AggUtils HashAggregate request.
// State definitions remain native owner-issued facts; no live state or IO.
class NativeAggregatePhaseBinding final {
public:
    const execution::aggregate::AggregateExecRequest &request() const { return request_; }
    const std::shared_ptr<const NativeRDDOutputLayout> &input_layout() const { return input_layout_; }
    const std::vector<std::shared_ptr<const NativeAggregateStateBinding>> &states() const { return states_; }
    const std::vector<uint32_t> &group_input_ordinals() const { return groups_; }
    const std::vector<uint32_t> &buffer_input_ordinals() const { return inputs_; }
    const std::vector<uint32_t> &buffer_output_ordinals() const { return outputs_; }
    catalyst::AggregateMode phase() const { return phase_; }
    void validate(const execution::aggregate::HashAggregateExec &, const execution::SparkPlan::Attributes &, const Schema &) const;
    void revalidate(duckdb::Connection &, const execution::aggregate::HashAggregateExec &) const;
    void validate(const execution::aggregate::SortAggregateExec &, const execution::SparkPlan::Attributes &, const Schema &) const;
    void revalidate(duckdb::Connection &, const execution::aggregate::SortAggregateExec &) const;
    bool is_sort_aggregate() const { return std::holds_alternative<std::shared_ptr<const execution::aggregate::SortAggregateExec>>(actual_); }
    const catalyst::SortOrder::Ordering &required_input_ordering() const { return input_ordering_; }
    const catalyst::SortOrder::Ordering &output_ordering() const { return output_ordering_; }
    // Non-null only for the authenticated original Single narrow Partial→Final path.
    const std::shared_ptr<const NativeAggregateRDD> &local_partial_producer() const { return local_partial_; }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeAggregatePhaseBinding(duckdb::Connection &, const execution::aggregate::HashAggregateExec &,
        const std::shared_ptr<NativeBatchRDD> &, Schema);
    NativeAggregatePhaseBinding(duckdb::Connection &, const execution::aggregate::SortAggregateExec &,
        const std::shared_ptr<NativeBatchRDD> &, Schema);
    using ActualNode = std::variant<std::shared_ptr<const execution::aggregate::HashAggregateExec>,
        std::shared_ptr<const execution::aggregate::SortAggregateExec>>;
    NativeAggregatePhaseBinding(duckdb::Connection &, ActualNode, const std::shared_ptr<NativeBatchRDD> &, Schema);
    const execution::SparkPlan &actual_plan() const;
    void validate_actual(const execution::SparkPlan &, const execution::SparkPlan::Attributes &, const Schema &) const;
    void revalidate_actual(duckdb::Connection &, const execution::SparkPlan &) const;
    const ActualNode actual_;
    const catalyst::SortOrder::Ordering input_ordering_, output_ordering_;
    const execution::aggregate::AggregateExecRequest request_;
    const execution::SparkPlan::Attributes input_;
    const Schema schema_;
    const std::shared_ptr<const NativeRDDOutputLayout> input_layout_;
    catalyst::AggregateMode phase_;
    std::vector<uint32_t> groups_, inputs_, outputs_;
    // Consumer function input-buffer identities are distinct from the actual
    // producer output identities. Source BaseAggregateExec rebinds the former.
    execution::SparkPlan::Attributes function_input_buffers_, producer_buffers_;
    std::vector<std::shared_ptr<const NativeAggregateStateBinding>> states_;
    std::shared_ptr<const NativeAggregateRDD> local_partial_;
};
class NativeAggregateRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<const NativeAggregatePhaseBinding> &phase_binding() const { return binding_; }
    const NativeBatchRDD &boundary_rdd() const override { return parent_->boundary_rdd(); }
    const NativeDataSourceRDD &source_rdd() const override { return parent_->source_rdd(); }
    std::string formatted_class_name() const override { return "NativeAggregateRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeSparkPlanRDDBackend;
    NativeAggregateRDD(std::shared_ptr<NativeBatchRDD>, execution::SparkPlan::Ptr,
        std::shared_ptr<const NativeRDDPlanningServices>, std::shared_ptr<const NativeAggregatePhaseBinding>);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<const NativeAggregatePhaseBinding> binding_;
};
class NativeSparkPlanRDDBackend final : public execution::SparkPlanRDDBackend {
public:
    explicit NativeSparkPlanRDDBackend(std::shared_ptr<const NativeRDDPlanningServices>,
        std::shared_ptr<const NativePartitionCoalescer> = {});
    BatchRDDPtr coalesce(std::shared_ptr<const execution::CoalesceExec>, BatchRDDPtr) const override;
    BatchRDDPtr union_all(std::shared_ptr<const execution::UnionExec>, std::vector<BatchRDDPtr>) const override;
    BatchRDDPtr range(std::shared_ptr<const execution::RangeExec>) const override;
    BatchRDDPtr local_table_scan(std::shared_ptr<const execution::LocalTableScanExec>) const override;
    BatchRDDPtr data_source(std::shared_ptr<const execution::datasources::v2::BatchScanExec>) const override;
    BatchRDDPtr project(std::shared_ptr<const execution::ProjectExec>, BatchRDDPtr) const override;
    BatchRDDPtr filter(std::shared_ptr<const execution::FilterExec>, BatchRDDPtr) const override;
    BatchRDDPtr window(std::shared_ptr<const execution::window::WindowExec>, BatchRDDPtr) const override;
    BatchRDDPtr hash_aggregate(std::shared_ptr<const execution::aggregate::HashAggregateExec>, BatchRDDPtr) const override;
    BatchRDDPtr sort_aggregate(std::shared_ptr<const execution::aggregate::SortAggregateExec>, BatchRDDPtr) const override;
    BatchRDDPtr limit(std::shared_ptr<const execution::BaseLimitExec>, BatchRDDPtr) const override;
    BatchRDDPtr sort(std::shared_ptr<const execution::SortExec>, BatchRDDPtr) const override;
    BatchRDDPtr collect_limit(std::shared_ptr<const execution::CollectLimitExec>, BatchRDDPtr) const override;
    BatchRDDPtr take_ordered(std::shared_ptr<const execution::TakeOrderedAndProjectExec>, BatchRDDPtr) const override;
    BatchRDDPtr shuffle_exchange(std::shared_ptr<const execution::exchange::ShuffleExchangeExec>, BatchRDDPtr) const override;
    BatchRDDPtr shuffled_hash_join(std::shared_ptr<const execution::joins::ShuffledHashJoinExec>, BatchRDDPtr, BatchRDDPtr) const override;
private:
    BatchRDDPtr narrow(const execution::SparkPlan::Ptr &, BatchRDDPtr, std::shared_ptr<const NativeSortBinding> = {}, std::shared_ptr<const NativeLimitBinding> = {}) const;
    const std::shared_ptr<const NativeRDDPlanningServices> services_;
    const std::shared_ptr<SparkContext> context_;
    const std::shared_ptr<const NativePartitionCoalescer> coalescer_;
};
} // namespace cspark
