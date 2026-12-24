#pragma once
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include "lemo/rdd/native_shuffle_host.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/spark_task/native_rdd_compute.hpp"
#include "lemo/execution/shuffle_partition_spec.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include <mutex>
#include <optional>

namespace lemo {
class NativeBatchPlanningRDD;
class NativeRangePlanningRDD;
class NativeLocalTablePlanningRDD;
class NativeDataSourcePlanningRDD;
class NativeNarrowPlanningRDD;
class NativeAggregatePlanningRDD;
class NativeWindowPlanningRDD;
class NativeCollectLimitPlanningRDD;
class NativeTakeOrderedPlanningRDD;
class NativeShuffledPlanningRDD;
class NativeJoinPlanningRDD;
class NativeCoalescedPlanningRDD;
class NativeUnionPlanningRDD;

// These are the actual RDDs. The only graph they retain is the original native
// dependency DAG. No planning view, plan, expression, owner lease or GC handle
// is a field of these objects or their direct-compute publication.
class NativeBatchRDD : public rdd::RDD<duckdb::DataChunk> {
public:
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const noexcept { return services_; }
    IteratorPtr compute(const rdd::Partition &, TaskContext &) const final;
    std::string formatted_class_name() const override { return "NativeBatchRDD"; }
protected:
    NativeBatchRDD(std::shared_ptr<SparkContext>, Dependencies, std::shared_ptr<const NativeRDDPlanningServices>);
private:
    friend class NativeBatchPlanningRDD;
    enum class DirectDomain { Inputless, LocalCollection, Range, RegionRecipe, FixedSource, Window, Coalesced, Union, Shuffle };
    struct DirectCompute {
        DirectDomain domain;
        std::shared_ptr<const NativeRDDSealedCompute> computation;
        std::vector<NativeFixedInputUris> inputs;
        std::weak_ptr<const NativeBatchRDD> boundary;
    };
    void publish_direct_compute(DirectDomain, std::shared_ptr<const NativeRDDSealedCompute>,
        std::vector<NativeFixedInputUris>, std::shared_ptr<const NativeBatchRDD>);
    const std::shared_ptr<const NativeRDDPlanningServices> services_;
    mutable std::mutex direct_mutex_;
    std::shared_ptr<const DirectCompute> direct_;
};

class NativeRangeRDDPartition final : public rdd::Partition {
public:
    explicit NativeRangeRDDPartition(int32_t index = 0) : index_(index) {}
    int32_t index() const override { return index_; }
private:
    const int32_t index_;
};
class NativeRangeRDD final : public NativeBatchRDD {
public:
    std::string formatted_class_name() const override { return "NativeRangeRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
private:
    friend class NativeRangePlanningRDD;
    NativeRangeRDD(std::shared_ptr<SparkContext>, std::shared_ptr<const NativeRDDPlanningServices>, int32_t partitions);
    Partitions partitions_;
};
class NativeOneRowRDD final : public NativeBatchRDD {
    friend class NativeOneRowPlanningRDD;
    NativeOneRowRDD(std::shared_ptr<SparkContext>, std::shared_ptr<const NativeRDDPlanningServices>);
public:
    std::string formatted_class_name() const override { return "NativeOneRowRDD"; }
protected:
    Partitions get_partitions() const override { return {std::make_shared<NativeRangeRDDPartition>()}; }
};
class NativeEmptyPlanningRDD;
class NativeEmptyRDD final : public NativeBatchRDD {
    friend class NativeEmptyPlanningRDD;
    NativeEmptyRDD(std::shared_ptr<SparkContext>, std::shared_ptr<const NativeRDDPlanningServices>, bool single);
public:
    std::string formatted_class_name() const override { return "NativeEmptyRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
private:
    Partitions partitions_;
};
class NativeLocalTableRDDPartition final : public rdd::Partition {
public:
    NativeLocalTableRDDPartition(int32_t, uint64_t, uint64_t);
    int32_t index() const override { return index_; }
    uint64_t offset() const { return offset_; }
    uint64_t count() const { return count_; }
private:
    const int32_t index_;
    const uint64_t offset_, count_;
};
class NativeLocalTableRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<const NativeLocalRelationData> &native_data() const { return data_; }
    uint64_t slice_offset() const { return 0; }
    uint64_t slice_count() const { return data_ ? data_->row_count() : 0; }
    int32_t leaf_node_default_parallelism() const { return parallelism_; }
    std::string formatted_class_name() const override { return "NativeLocalTableRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
private:
    friend class NativeLocalTablePlanningRDD;
    NativeLocalTableRDD(std::shared_ptr<SparkContext>, std::shared_ptr<const NativeRDDPlanningServices>,
        std::shared_ptr<const NativeLocalRelationData>, int32_t);
    const std::shared_ptr<const NativeLocalRelationData> data_;
    const int32_t parallelism_;
    Partitions partitions_;
};
class NativeSourceRDDPartition final : public rdd::Partition {
public:
    NativeSourceRDDPartition(int32_t, NativeFixedInputUris, std::vector<std::string>);
    int32_t index() const override { return index_; }
    const NativeFixedInputUris &input() const { return input_; }
    const std::vector<std::string> &preferred_locations() const { return locations_; }
private:
    const int32_t index_;
    const NativeFixedInputUris input_;
    const std::vector<std::string> locations_;
};
class NativeCachedRDDPartition final : public rdd::Partition {
public:
    NativeCachedRDDPartition(int32_t index, uint64_t generation)
        : index_(index), generation_(generation) {}
    int32_t index() const override { return index_; }
    uint64_t generation() const { return generation_; }
private:
    const int32_t index_;
    const uint64_t generation_;
};
class NativeDataSourceRDD final : public NativeBatchRDD {
public:
    const std::vector<uint32_t> &output_to_source_column() const { return mapping_; }
    std::string formatted_class_name() const override { return "NativeDataSourceRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeDataSourcePlanningRDD;
    NativeDataSourceRDD(std::shared_ptr<SparkContext>, std::shared_ptr<const NativeRDDPlanningServices>,
        Partitions, std::vector<uint32_t>);
    const Partitions partitions_;
    const std::vector<uint32_t> mapping_;
};

// Each class below has precisely the original one-to-one dependency. This base
// creates no extra RDD: the concrete object has one RDDNode and one original ID.
class NativeSingleParentRDD : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
protected:
    NativeSingleParentRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<const NativeRDDPlanningServices>);
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    const std::shared_ptr<NativeBatchRDD> parent_;
};
#define LEMO_NATIVE_SINGLE_PARENT_CORE(Name) \
class Name##RDD final : public NativeSingleParentRDD { \
public: std::string formatted_class_name() const override { return #Name "RDD"; } \
private: friend class Name##PlanningRDD; \
    Name##RDD(std::shared_ptr<NativeBatchRDD> parent, std::shared_ptr<const NativeRDDPlanningServices> services) \
        : NativeSingleParentRDD(std::move(parent), std::move(services)) {} \
};
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeNarrow)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeAggregate)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeWindow)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeWindowGroupLimit)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeCollectLimit)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeCollectTail)
LEMO_NATIVE_SINGLE_PARENT_CORE(NativeTakeOrdered)
#undef LEMO_NATIVE_SINGLE_PARENT_CORE

class NativeCartesianMapPlanningRDD;
class NativeCartesianPlanningRDD;
using NativeBatchShuffleDependency = rdd::ShuffleDependency<int32_t, duckdb::DataChunk, void, duckdb::DataChunk>;
// Each source map writes bucket zero through Shuffle. Keep its original
// partition domain so Cartesian dependencies address map i, never all maps.
class NativeCartesianMapRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<NativeBatchShuffleDependency> &dependency() const { return dependency_; }
    const StorageSchema &input_schema() const { return schema_; }
    std::string formatted_class_name() const override { return "NativeCartesianMapRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    friend class NativeCartesianMapPlanningRDD;
    NativeCartesianMapRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<NativeBatchShuffleDependency>, StorageSchema);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<NativeBatchShuffleDependency> dependency_;
    const StorageSchema schema_;
};
class NativeCartesianRDDPartition final : public rdd::Partition {
public:
    NativeCartesianRDDPartition(int32_t index, std::shared_ptr<const rdd::Partition> left,
        std::shared_ptr<const rdd::Partition> right) : index_(index), left_(std::move(left)), right_(std::move(right)) {}
    int32_t index() const override { return index_; }
    const auto &left() const { return left_; }
    const auto &right() const { return right_; }
private:
    const int32_t index_;
    const std::shared_ptr<const rdd::Partition> left_, right_;
};
class NativeCartesianRDD final : public NativeBatchRDD {
public:
    std::string formatted_class_name() const override { return "NativeCartesianRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
private:
    friend class NativeCartesianPlanningRDD;
    NativeCartesianRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<NativeBatchRDD>);
    Partitions partitions_;
};
class NativeShuffledRDDPartition final : public rdd::Partition {
public:
    NativeShuffledRDDPartition(int32_t, std::shared_ptr<const execution::ShufflePartitionSpec>);
    int32_t index() const override { return index_; }
    const std::shared_ptr<const execution::ShufflePartitionSpec> &spec() const { return spec_; }
private:
    const int32_t index_;
    const std::shared_ptr<const execution::ShufflePartitionSpec> spec_;
};
class NativeShuffledRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const std::shared_ptr<NativeBatchShuffleDependency> &dependency() const { return dependency_; }
    const std::shared_ptr<const NativeShuffleHandle> &handle() const { return handle_; }
    const StorageSchema &input_schema() const { return input_schema_; }
    const std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> &partition_specs() const { return specs_; }
    rdd::Partitioner::Ptr partitioner() const override { return partitioner_; }
    // Rectangular reads carry no reducer partitioner guarantee.
    bool rectangular_read() const { return !partitioner_; }
    std::string formatted_class_name() const override { return "NativeShuffledRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeShuffledPlanningRDD;
    friend class NativeWindowPlanningRDD;
    NativeShuffledRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<NativeBatchShuffleDependency>,
        std::shared_ptr<const NativeRDDPlanningServices>, StorageSchema,
        std::optional<execution::PartitionSpecs> = {}, bool rectangular_read = false);
    const std::shared_ptr<NativeBatchRDD> parent_;
    const std::shared_ptr<NativeBatchShuffleDependency> dependency_;
    const std::shared_ptr<const NativeShuffleHandle> handle_;
    const StorageSchema input_schema_;
    std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> specs_;
    rdd::Partitioner::Ptr partitioner_;
    Partitions partitions_;
};
// A query-local build declaration. It contains no rows, engine connection,
// managed plan, selected output or completion state. OutputTracker owns readiness.
class NativeBroadcastBuild final {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const noexcept { return parent_; }
    const StorageSchema &schema() const noexcept { return schema_; }
private:
    friend class NativeSparkPlanRDDBackend;
    friend class NativeWindowPlanningRDD;
    NativeBroadcastBuild(std::shared_ptr<NativeBatchRDD> parent, StorageSchema schema)
        : parent_(std::move(parent)), schema_(std::move(schema)) {}
    std::shared_ptr<NativeBatchRDD> parent_;
    StorageSchema schema_;
};
class NativeBroadcastJoinRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &stream() const noexcept { return stream_; }
    const NativeBroadcastBuild &build() const noexcept { return build_; }
    std::string formatted_class_name() const override { return "NativeBroadcastJoinRDD"; }
protected:
    Partitions get_partitions() const override { return *stream_->partitions(); }
private:
    friend class NativeBroadcastJoinPlanningRDD;
    friend class NativeWindowPlanningRDD;
    NativeBroadcastJoinRDD(std::shared_ptr<NativeBatchRDD>, NativeBroadcastBuild,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<NativeBatchRDD> stream_;
    const NativeBroadcastBuild build_;
};
class NativeJoinRDDPartition final : public rdd::Partition {
public:
    NativeJoinRDDPartition(int32_t, std::shared_ptr<const rdd::Partition>, std::shared_ptr<const rdd::Partition>);
    int32_t index() const override { return index_; }
    const std::shared_ptr<const rdd::Partition> &left() const { return left_; }
    const std::shared_ptr<const rdd::Partition> &right() const { return right_; }
private:
    const int32_t index_;
    const std::shared_ptr<const rdd::Partition> left_, right_;
};
class NativeJoinRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &left() const { return left_; }
    const std::shared_ptr<NativeBatchRDD> &right() const { return right_; }
    std::string formatted_class_name() const override { return "NativeJoinRDD"; }
protected:
    Partitions get_partitions() const override;
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeJoinPlanningRDD;
    NativeJoinRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<NativeBatchRDD>,
        std::shared_ptr<const NativeRDDPlanningServices>);
    const std::shared_ptr<NativeBatchRDD> left_, right_;
};
using NativePartitionGroup = std::vector<std::shared_ptr<const rdd::Partition>>;
using NativePartitionGroups = std::vector<NativePartitionGroup>;
class NativeCoalescedRDDPartition final : public rdd::Partition {
public:
    NativeCoalescedRDDPartition(int32_t, NativePartitionGroup);
    int32_t index() const override { return index_; }
    const NativePartitionGroup &parent_partitions() const { return parents_; }
    const std::vector<int32_t> &parent_indices() const { return indices_; }
private:
    const int32_t index_;
    const NativePartitionGroup parents_;
    std::vector<int32_t> indices_;
};
class NativeCoalescedRDD final : public NativeBatchRDD {
public:
    const std::shared_ptr<NativeBatchRDD> &parent() const { return parent_; }
    const NativeCoalescedRDDPartition &actual_partition(const rdd::Partition &) const;
    void validate_groups() const;
    std::string formatted_class_name() const override { return "NativeCoalescedRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeCoalescedPlanningRDD;
    NativeCoalescedRDD(std::shared_ptr<NativeBatchRDD>, std::shared_ptr<const NativeRDDPlanningServices>, NativePartitionGroups);
    const std::shared_ptr<NativeBatchRDD> parent_;
    Partitions partitions_;
};
class NativeUnionRDDPartition final : public rdd::Partition {
public:
    NativeUnionRDDPartition(int32_t, size_t, std::shared_ptr<const rdd::Partition>);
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
    const NativeUnionRDDPartition &actual_partition(const rdd::Partition &) const;
    void validate_ranges() const;
    std::string formatted_class_name() const override { return "NativeUnionRDD"; }
protected:
    Partitions get_partitions() const override { return partitions_; }
    std::vector<std::string> get_preferred_locations(const rdd::Partition &) const override;
private:
    friend class NativeUnionPlanningRDD;
    NativeUnionRDD(std::vector<std::shared_ptr<NativeBatchRDD>>, std::shared_ptr<const NativeRDDPlanningServices>);
    const std::vector<std::shared_ptr<NativeBatchRDD>> parents_;
    Partitions partitions_;
};
} // namespace lemo

namespace lemo::catalyst {
template<> struct NativeQualification<NativeBroadcastBuild> {
    static NativeBroadcastBuild prepare(NativeBroadcastBuild value) { return value; }
    static void validate(const NativeBroadcastBuild &value) {
        if (!value.parent() || value.schema().empty())
            throw std::invalid_argument("native broadcast requires an actual build RDD and sealed schema");
    }
};
} // namespace lemo::catalyst
