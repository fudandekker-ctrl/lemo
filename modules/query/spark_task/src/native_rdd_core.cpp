#include "lemo/spark_task/native_rdd_core.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include <limits>
#include "lemo/protocol/execution_capacity.hpp"
#include <algorithm>

namespace lemo {
namespace {
namespace d = duckdb;
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
NativeBatchRDD::Dependencies parent_dependency(const std::shared_ptr<NativeBatchRDD> &parent) {
    require(bool(parent), "native RDD requires its actual parent");
    return {std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(parent)};
}
class NativeCoalescedDependency final : public rdd::NarrowDependency<d::DataChunk> {
public:
    NativeCoalescedDependency(std::shared_ptr<NativeBatchRDD> parent, const NativePartitionGroups &groups)
        : NarrowDependency(std::move(parent)) {
        for (const auto &group : groups) {
            std::vector<int32_t> indices;
            for (const auto &part : group) {
                require(bool(part), "native Coalesce dependency has a null parent");
                indices.push_back(part->index());
            }
            groups_.push_back(std::move(indices));
        }
    }
    std::vector<int32_t> get_parents(int32_t index) const override {
        return index < 0 || size_t(index) >= groups_.size() ? std::vector<int32_t>{} : groups_[size_t(index)];
    }
private:
    std::vector<std::vector<int32_t>> groups_;
};
NativeBatchRDD::Dependencies union_dependencies(const std::vector<std::shared_ptr<NativeBatchRDD>> &parents) {
    NativeBatchRDD::Dependencies result;
    int64_t offset = 0;
    for (const auto &parent : parents) {
        require(bool(parent), "native Union requires its actual parent occurrence");
        const auto size = parent->get_num_partitions();
        require(size >= 0 && offset + size <= std::numeric_limits<int32_t>::max(), "native Union partition domain overflow");
        result.push_back(std::make_shared<rdd::RangeDependency<d::DataChunk>>(parent, 0, int32_t(offset), size));
        offset += size;
    }
    return result;
}
}

NativeBatchRDD::NativeBatchRDD(std::shared_ptr<SparkContext> context, Dependencies dependencies,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : RDD(std::move(context), std::move(dependencies)), services_(std::move(services)) {
    require(bool(services_), "native RDD requires its real planning services");
}
void NativeBatchRDD::publish_direct_compute(DirectDomain domain, std::shared_ptr<const NativeRDDSealedCompute> computation,
        std::vector<NativeFixedInputUris> inputs, std::shared_ptr<const NativeBatchRDD> boundary) {
    const bool executable = domain == DirectDomain::Inputless || domain == DirectDomain::LocalCollection || domain == DirectDomain::Range || domain == DirectDomain::RegionRecipe || domain == DirectDomain::FixedSource;
    require(executable == bool(computation), "native direct computation differs from its sealed domain");
    require(domain == DirectDomain::FixedSource || inputs.empty(), "inputless/refused direct domain has external inputs");
    if (domain == DirectDomain::RegionRecipe)
        require(computation->region_recipe_partitions() == std::optional<uint32_t>(uint32_t(get_num_partitions())),
            "native Region recipe differs from its actual RDD partition domain");
    if(domain == DirectDomain::Range)
        require(computation->computation()->fragment().range_input &&
            computation->computation()->fragment().range_input->partitions==uint32_t(get_num_partitions()),
            "native Range computation differs from its actual partition domain");
    if (domain == DirectDomain::LocalCollection)
        require(computation->computation()->fragment().collection_partitions == uint32_t(get_num_partitions()),
            "native collection computation differs from its actual partition domain");
    if (domain == DirectDomain::FixedSource) {
        require(inputs.size() == size_t(get_num_partitions()), "native direct input domain differs from its real partitions");
        for (const auto &input : inputs)
            require(input.native_port() == computation->source_port(), "native direct input has a foreign sealed port");
    }
    auto prepared = std::make_shared<DirectCompute>(DirectCompute{domain, std::move(computation), std::move(inputs), boundary});
    std::lock_guard<std::mutex> lock(direct_mutex_);
    require(!direct_, "native RDD direct computation was already sealed");
    direct_ = std::move(prepared);
}
NativeBatchRDD::IteratorPtr NativeBatchRDD::compute(const rdd::Partition &partition, TaskContext &task) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    std::shared_ptr<const DirectCompute> direct;
    { std::lock_guard<std::mutex> lock(direct_mutex_); direct = direct_; }
    require(bool(direct), "native RDD computation must be sealed by its planning owner before Task execution");
    const auto parts = partitions();
    const auto actual_partition = [&] {
        require(partition.index() >= 0 && size_t(partition.index()) < parts->size() &&
            parts->at(size_t(partition.index())).get() == &partition, "native RDD compute received a foreign source partition");
        require(context->partition_id() == partition.index(), "native RDD partition differs from its TaskContext");
    };
    if (direct->domain == DirectDomain::Inputless)
        require(parts->size() == 1 && parts->front().get() == &partition && partition.index() == 0 && context->partition_id() == 0,
            "native inputless leaf compute received a foreign partition/TaskContext");
    if (direct->domain == DirectDomain::Window) {
        require(partition.index() >= 0 && size_t(partition.index()) < parts->size() &&
            parts->at(size_t(partition.index())).get() == &partition && context->partition_id() == partition.index(),
            "native Window compute received a foreign partition/TaskContext");
        throw std::logic_error("native Window compute requires actual selected Shuffle IO; use Worker EP execution");
    }
    if (direct->domain == DirectDomain::Coalesced) {
        auto boundary = std::dynamic_pointer_cast<const NativeCoalescedRDD>(direct->boundary.lock());
        require(bool(boundary), "native Coalesce direct domain lost its actual dependency boundary");
        (void)boundary->actual_partition(partition);
        require(context->partition_id() == partition.index(), "native Coalesce partition differs from its actual TaskContext");
        throw std::logic_error("native Coalesce direct compute requires separate RDD/Task partition binding; use Worker EP execution");
    }
    if (direct->domain == DirectDomain::Union) {
        auto boundary = std::dynamic_pointer_cast<const NativeUnionRDD>(direct->boundary.lock());
        require(bool(boundary), "native Union direct domain lost its actual dependency boundary");
        (void)boundary->actual_partition(partition);
        require(context->partition_id() == partition.index(), "native Union partition differs from its actual TaskContext");
        throw std::logic_error("native Union direct compute requires separate RDD/Task partition binding; use Worker EP execution");
    }
    if (direct->domain == DirectDomain::Shuffle)
        throw std::logic_error("native Shuffle RDD compute requires actual local Shuffle IO; use Worker EP execution");
    if (direct->domain == DirectDomain::FixedSource || direct->domain == DirectDomain::LocalCollection || direct->domain == DirectDomain::Range || direct->domain == DirectDomain::RegionRecipe) actual_partition();
    auto task_services = std::dynamic_pointer_cast<const NativeRDDTaskServices>(services_);
    require(bool(task_services), "native RDD compute requires actual task-local execution services");
    std::optional<NativeFixedInputUris> selected;
    if (direct->domain == DirectDomain::FixedSource) selected.emplace(direct->inputs.at(size_t(partition.index())));
    return direct->computation->execute(task, std::move(task_services), std::move(selected),
        direct->domain == DirectDomain::LocalCollection ? std::optional<uint32_t>(uint32_t(partition.index())) : std::nullopt,
        direct->domain == DirectDomain::Range ? std::optional<uint32_t>(uint32_t(partition.index())) : std::nullopt,
        {}, direct->domain == DirectDomain::RegionRecipe ? std::optional<uint32_t>(uint32_t(partition.index())) : std::nullopt);
}
NativeRangeRDD::NativeRangeRDD(std::shared_ptr<SparkContext> context, std::shared_ptr<const NativeRDDPlanningServices> services,
        int32_t partitions) : NativeBatchRDD(std::move(context), {}, std::move(services)) {
    require(partitions >= 0 && partitions <= 10000, "native Range partition capacity exceeded");
    for(int32_t i=0;i<partitions;++i)partitions_.push_back(std::make_shared<NativeRangeRDDPartition>(i));
}
NativeOneRowRDD::NativeOneRowRDD(std::shared_ptr<SparkContext> context,
    std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(std::move(context), {}, std::move(services)) {}
NativeEmptyRDD::NativeEmptyRDD(std::shared_ptr<SparkContext> context,
    std::shared_ptr<const NativeRDDPlanningServices> services, bool single)
    : NativeBatchRDD(std::move(context), {}, std::move(services)) {
    if (single) partitions_.push_back(std::make_shared<NativeRangeRDDPartition>());
}
NativeLocalTableRDDPartition::NativeLocalTableRDDPartition(int32_t index, uint64_t offset, uint64_t count)
    : index_(index), offset_(offset), count_(count) {
    require(index_ >= 0 && count_ > 0, "native LocalTableScan requires a nonempty slice");
}
NativeLocalTableRDD::NativeLocalTableRDD(std::shared_ptr<SparkContext> context,
        std::shared_ptr<const NativeRDDPlanningServices> services, std::shared_ptr<const NativeLocalRelationData> data, int32_t parallelism)
    : NativeBatchRDD(std::move(context), {}, std::move(services)), data_(std::move(data)), parallelism_(parallelism) {
    require((!data_ || data_->has_controlled_native_owner()) && (!data_ || !data_->row_count() || parallelism_ > 0),
        "native LocalTableScan requires its original controlled collection and parallelism");
    if (data_ && data_->row_count()) {
        // Spark LocalTableScanExec / ParallelCollectionRDD.positions.
        const auto rows = data_->row_count();
        const auto slices = std::min<uint64_t>(rows, uint64_t(parallelism_));
        const auto position = [&](uint64_t i) {
            return (rows / slices) * i + ((rows % slices) * i) / slices;
        };
        for (uint64_t i = 0; i < slices; ++i) {
            const auto begin = position(i), end = position(i + 1);
            partitions_.push_back(std::make_shared<NativeLocalTableRDDPartition>(int32_t(i), begin, end - begin));
        }
    }
}
NativeSourceRDDPartition::NativeSourceRDDPartition(int32_t index, NativeFixedInputUris input, std::vector<std::string> locations)
    : index_(index), input_(std::move(input)), locations_(std::move(locations)) {
    require(index_ >= 0, "native source RDD partition requires index and input");
}
NativeDataSourceRDD::NativeDataSourceRDD(std::shared_ptr<SparkContext> context,
        std::shared_ptr<const NativeRDDPlanningServices> services, Partitions partitions, std::vector<uint32_t> mapping)
    : NativeBatchRDD(std::move(context), {}, std::move(services)), partitions_(std::move(partitions)), mapping_(std::move(mapping)) {
    require(!partitions_.empty() && partitions_.size() <= size_t(std::numeric_limits<int32_t>::max()),
        "native fixed source RDD requires its actual fixed input partitions");
}
std::vector<std::string> NativeDataSourceRDD::get_preferred_locations(const rdd::Partition &partition) const {
    require(partition.index() >= 0 && size_t(partition.index()) < partitions_.size() &&
        partitions_[size_t(partition.index())].get() == &partition, "native source preferred location received a foreign partition");
    return static_cast<const NativeSourceRDDPartition &>(partition).preferred_locations();
}
NativeSingleParentRDD::NativeSingleParentRDD(std::shared_ptr<NativeBatchRDD> parent,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(parent ? parent->context() : nullptr, parent_dependency(parent), std::move(services)), parent_(std::move(parent)) {}
namespace {
// Spark CartesianRDD: left parent = id / N, right parent = id % N.
class NativeCartesianDependency final : public rdd::NarrowDependency<d::DataChunk> {
public:
    NativeCartesianDependency(std::shared_ptr<NativeBatchRDD> parent, int32_t width, bool right)
        : NarrowDependency(std::move(parent)), width_(width), right_(right) {}
    std::vector<int32_t> get_parents(int32_t id) const override {
        require(id >= 0 && width_ > 0, "invalid Cartesian partition dependency");
        return {right_ ? id % width_ : id / width_};
    }
private:
    const int32_t width_;
    const bool right_;
};
}
NativeCartesianMapRDD::NativeCartesianMapRDD(std::shared_ptr<NativeBatchRDD> parent,
        std::shared_ptr<NativeBatchShuffleDependency> dependency, Schema schema)
    : NativeBatchRDD(parent->context(), {dependency}, parent->services()), parent_(std::move(parent)),
      dependency_(std::move(dependency)), schema_(std::move(schema)) {
    const auto handle = std::dynamic_pointer_cast<const NativeShuffleHandle>(dependency_->shuffle_handle());
    require(handle && dependency_->rdd() == parent_ && handle->num_partitions() == 1 &&
        dynamic_cast<const rdd::ConstantPartitioner *>(dependency_->partitioner().get()),
        "Cartesian map requires its actual bucket-zero Shuffle dependency");
    handle->validate(dependency_);
}
NativeCartesianRDD::NativeCartesianRDD(std::shared_ptr<NativeBatchRDD> left, std::shared_ptr<NativeBatchRDD> right)
    : NativeBatchRDD(left->context(), {
        std::make_shared<NativeCartesianDependency>(left, right->get_num_partitions(), false),
        std::make_shared<NativeCartesianDependency>(right, right->get_num_partitions(), true)}, left->services()) {
    const auto l = left->partitions(), r = right->partitions();
    require(!l->empty() && !r->empty() && uint64_t(l->size()) * r->size() <= max_execution_partitions,
        "Cartesian requires positive bounded actual producer partition domains");
    for (const auto &lp : *l) for (const auto &rp : *r)
        partitions_.push_back(std::make_shared<NativeCartesianRDDPartition>(int32_t(partitions_.size()), lp, rp));
}
NativeShuffledRDDPartition::NativeShuffledRDDPartition(int32_t index, std::shared_ptr<const execution::ShufflePartitionSpec> spec)
    : index_(index), spec_(std::move(spec)) {
    const auto range = std::dynamic_pointer_cast<const execution::CoalescedPartitionSpec>(spec_);
    require(index_ >= 0 && index_ < std::numeric_limits<int32_t>::max() && range &&
        range->start_reducer_index >= 0 && range->end_reducer_index > range->start_reducer_index,
        "native Shuffle partition requires a positive ordinary reducer interval");
}
NativeShuffledRDD::NativeShuffledRDD(std::shared_ptr<NativeBatchRDD> parent,
        std::shared_ptr<NativeBatchShuffleDependency> dependency, std::shared_ptr<const NativeRDDPlanningServices> services, Schema schema,
        std::optional<execution::PartitionSpecs> selected, bool mapper_read)
    : NativeBatchRDD(parent ? parent->context() : nullptr, {dependency}, std::move(services)), parent_(std::move(parent)),
      dependency_(std::move(dependency)), handle_(dependency_ ? std::dynamic_pointer_cast<const NativeShuffleHandle>(dependency_->shuffle_handle()) : nullptr),
      input_schema_(std::move(schema)) {
    require(handle_ && dependency_->rdd() == parent_, "native Gather requires its actual native parent and NativeShuffleHandle");
    handle_->validate(dependency_);
    if (!selected) {
        execution::PartitionSpecs ordinary;
        for (int32_t i = 0; i < handle_->num_partitions(); ++i)
            ordinary.push_back(std::make_shared<const execution::CoalescedPartitionSpec>(i, i + 1));
        selected = std::move(ordinary);
    }
    require(selected->size() <= size_t(INT32_MAX), "native Shuffle read exceeds Int partition domain");
    if (mapper_read) {
        require(!selected->empty() && parent_->get_num_partitions() > 0, "mapper read requires its materialized map domain");
        const bool partial = bool(dynamic_cast<const execution::PartialMapperPartitionSpec *>(selected->front().get()));
        for (const auto &spec : *selected) {
            require(partial ? bool(dynamic_cast<const execution::PartialMapperPartitionSpec *>(spec.get())) :
                bool(dynamic_cast<const execution::CoalescedMapperPartitionSpec *>(spec.get())),
                "mapper read mixes incompatible specifications");
            const auto range = execution::shuffle_partition_range(*spec, parent_->get_num_partitions(), handle_->num_partitions());
            require(range.first_map < range.end_map && range.first_reducer < range.end_reducer,
                "mapper read contains an empty rectangle");
            specs_.push_back(spec);
            partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(int32_t(partitions_.size()), spec));
        }
        return;
    }
    std::vector<int32_t> starts;
    int32_t end = 0;
    for (const auto &spec : *selected) {
        const auto *interval = dynamic_cast<const execution::CoalescedPartitionSpec *>(spec.get());
        require(interval && interval->start_reducer_index == end && interval->end_reducer_index > end &&
            interval->end_reducer_index <= handle_->num_partitions(),
            "native Shuffle read must cover consecutive complete reducer intervals");
        starts.push_back(end); end = interval->end_reducer_index;
        specs_.push_back(spec);
        partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(int32_t(partitions_.size()), spec));
    }
    require(end == handle_->num_partitions() || (selected->empty() && parent_->get_num_partitions() == 0),
        "native Shuffle read omits reducers from a nonempty mapper domain");
    partitioner_ = std::make_shared<rdd::CoalescedPartitioner>(dependency_->partitioner(), std::move(starts));
}
std::vector<std::string> NativeShuffledRDD::get_preferred_locations(const rdd::Partition &) const {
    throw std::logic_error("native Shuffle preferred locations require actual MapOutputTracker");
}
NativeJoinRDDPartition::NativeJoinRDDPartition(int32_t index, std::shared_ptr<const rdd::Partition> left,
        std::shared_ptr<const rdd::Partition> right) : index_(index), left_(std::move(left)), right_(std::move(right)) {
    require(index_ >= 0 && left_ && right_ && left_->index() == index_ && right_->index() == index_,
        "native Join zipped partition differs from its actual parents");
}
NativeBroadcastJoinRDD::NativeBroadcastJoinRDD(std::shared_ptr<NativeBatchRDD> stream, NativeBroadcastBuild build,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(stream->context(), parent_dependency(stream), std::move(services)),
      stream_(std::move(stream)), build_(std::move(build)) {}
NativeJoinRDD::NativeJoinRDD(std::shared_ptr<NativeBatchRDD> left, std::shared_ptr<NativeBatchRDD> right,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(left ? left->context() : nullptr,
        {std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(left), std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(right)},
        std::move(services)), left_(std::move(left)), right_(std::move(right)) {}
NativeBatchRDD::Partitions NativeJoinRDD::get_partitions() const {
    const auto left = left_->partitions(), right = right_->partitions();
    require(left->size() == right->size(), "native Join cannot zip unequal partition counts");
    Partitions result;
    for (size_t i = 0; i < left->size(); ++i)
        result.push_back(std::make_shared<NativeJoinRDDPartition>(int32_t(i), left->at(i), right->at(i)));
    return result;
}
std::vector<std::string> NativeJoinRDD::get_preferred_locations(const rdd::Partition &) const {
    throw std::logic_error("native Join preferred locations require actual Shuffle MapOutputTracker");
}
NativeCoalescedRDDPartition::NativeCoalescedRDDPartition(int32_t index, NativePartitionGroup parents)
    : index_(index), parents_(std::move(parents)) {
    require(index_ >= 0, "native Coalesce partition requires its actual parent group");
    for (const auto &part : parents_) {
        require(bool(part), "native Coalesce partition has a null parent"); indices_.push_back(part->index());
    }
}
NativeCoalescedRDD::NativeCoalescedRDD(std::shared_ptr<NativeBatchRDD> parent,
        std::shared_ptr<const NativeRDDPlanningServices> services, NativePartitionGroups groups)
    : NativeBatchRDD(parent ? parent->context() : nullptr, {std::make_shared<NativeCoalescedDependency>(parent, groups)},
        std::move(services)), parent_(std::move(parent)) {
    for (auto &group : groups)
        partitions_.push_back(std::make_shared<NativeCoalescedRDDPartition>(int32_t(partitions_.size()), std::move(group)));
}
const NativeCoalescedRDDPartition &NativeCoalescedRDD::actual_partition(const rdd::Partition &partition) const {
    require(partition.index() >= 0 && size_t(partition.index()) < partitions_.size() &&
        partitions_[size_t(partition.index())].get() == &partition, "native Coalesce received a foreign partition owner");
    return static_cast<const NativeCoalescedRDDPartition &>(partition);
}
std::vector<std::string> NativeCoalescedRDD::get_preferred_locations(const rdd::Partition &partition) const {
    (void)actual_partition(partition); return {};
}
NativeUnionRDDPartition::NativeUnionRDDPartition(int32_t index, size_t parent_index, std::shared_ptr<const rdd::Partition> partition)
    : index_(index), parent_index_(parent_index), parent_partition_(std::move(partition)) {
    require(index_ >= 0 && parent_partition_, "native Union partition requires its actual parent partition");
}
NativeUnionRDD::NativeUnionRDD(std::vector<std::shared_ptr<NativeBatchRDD>> parents,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(parents.empty() ? services->spark_context() : parents.front()->context(), union_dependencies(parents), services),
      parents_(std::move(parents)) {
    for (size_t side = 0; side < parents_.size(); ++side)
        for (const auto &partition : *parents_[side]->partitions())
            partitions_.push_back(std::make_shared<NativeUnionRDDPartition>(int32_t(partitions_.size()), side, partition));
}
const NativeUnionRDDPartition &NativeUnionRDD::actual_partition(const rdd::Partition &partition) const {
    require(partition.index() >= 0 && size_t(partition.index()) < partitions_.size() &&
        partitions_[size_t(partition.index())].get() == &partition, "native Union received a foreign partition owner");
    const auto &actual = static_cast<const NativeUnionRDDPartition &>(partition);
    require(actual.parent_index() < parents_.size(), "native Union parent occurrence is missing");
    const auto parts = parents_[actual.parent_index()]->partitions();
    const auto index = actual.parent_partition()->index();
    require(index >= 0 && size_t(index) < parts->size() && parts->at(size_t(index)) == actual.parent_partition(),
        "native Union lost its actual parent partition");
    return actual;
}
std::vector<std::string> NativeUnionRDD::get_preferred_locations(const rdd::Partition &partition) const {
    const auto &actual = actual_partition(partition);
    return parents_[actual.parent_index()]->preferred_locations(*actual.parent_partition());
}
} // namespace lemo

namespace lemo {
void NativeCoalescedRDD::validate_groups() const {
    const auto parts = parent_->partitions(); const auto deps = dependencies();
    require(deps->size() == 1, "native Coalesce lost its actual narrow dependency");
    const auto dependency = std::dynamic_pointer_cast<NativeCoalescedDependency>(deps->front());
    require(dependency && dependency->rdd() == parent_ && dependency->get_parents(-1).empty() &&
        dependency->get_parents(int32_t(partitions_.size())).empty(), "native Coalesce lost its actual many-parent narrow dependency");
    std::vector<bool> seen(parts->size(), false);
    for (size_t i = 0; i < partitions_.size(); ++i) {
        auto part = std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(partitions_[i]);
        require(part && part->index() == int32_t(i) &&
            (!part->parent_partitions().empty() || (parts->empty() && partitions_.size()==1)) &&
            dependency->get_parents(int32_t(i)) == part->parent_indices(), "native Coalesce dependency differs from its actual partition group");
        for (const auto &parent : part->parent_partitions()) {
            require(parent && parent->index() >= 0 && size_t(parent->index()) < parts->size() &&
                parts->at(size_t(parent->index())) == parent && !seen[size_t(parent->index())],
                "native Coalesce policy returned a foreign or repeated parent partition");
            seen[size_t(parent->index())] = true;
        }
    }
    require(std::all_of(seen.begin(), seen.end(), [](bool value) { return value; }), "native Coalesce policy omitted an actual parent partition");
}
void NativeUnionRDD::validate_ranges() const {
    const auto deps = dependencies();
    require(deps->size() == parents_.size(), "native Union lost its actual RangeDependency occurrences");
    size_t offset = 0;
    for (size_t side = 0; side < parents_.size(); ++side) {
        const auto parts = parents_[side]->partitions();
        const auto dependency = std::dynamic_pointer_cast<rdd::RangeDependency<duckdb::DataChunk>>(deps->at(side));
        require(dependency && dependency->rdd() == parents_[side] && dependency->get_parents(int32_t(offset) - 1).empty() &&
            dependency->get_parents(int32_t(offset + parts->size())).empty(), "native Union RangeDependency lost its actual parent/range");
        for (size_t i = 0; i < parts->size(); ++i) {
            require(offset + i < partitions_.size(), "native Union actual partition domain is incomplete");
            auto part = std::dynamic_pointer_cast<const NativeUnionRDDPartition>(partitions_[offset + i]);
            require(part && part->index() == int32_t(offset + i) && part->parent_index() == side && part->parent_partition() == parts->at(i) &&
                dependency->get_parents(part->index()) == std::vector<int32_t>{int32_t(i)},
                "native Union partition differs from its actual branch/parent mapping");
        }
        offset += parts->size();
    }
    require(offset == partitions_.size(), "native Union actual partition domain contains an extra entry");
}
} // namespace lemo
