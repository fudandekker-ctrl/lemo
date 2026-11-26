#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/task_context.hpp"
#include <algorithm>
#include <climits>
#include <limits>
#include <set>

namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
NativeAQEShuffleReadRange read_range(const e::ShufflePartitionSpec &spec, int32_t maps, int32_t reducers) {
    NativeAQEShuffleReadRange range{};
    if (const auto *s = dynamic_cast<const e::CoalescedPartitionSpec *>(&spec)) range = {0,maps,s->start_reducer_index,s->end_reducer_index};
    else if (const auto *s = dynamic_cast<const e::PartialReducerPartitionSpec *>(&spec)) {
        require(s->reducer_index >= 0 && s->reducer_index < reducers,"AQE partial reducer outside original Shuffle");
        range = {s->start_map_index,s->end_map_index,s->reducer_index,s->reducer_index+1};
    } else if (const auto *s = dynamic_cast<const e::PartialMapperPartitionSpec *>(&spec)) {
        require(s->map_index >= 0 && s->map_index < maps,"AQE partial mapper outside original Shuffle");
        range = {s->map_index,s->map_index+1,s->start_reducer_index,s->end_reducer_index};
    } else if (const auto *s = dynamic_cast<const e::CoalescedMapperPartitionSpec *>(&spec)) {
        require(s->num_reducers == reducers,"AQE coalesced mapper changed original reducer count");
        range = {s->start_map_index,s->end_map_index,0,s->num_reducers};
    } else throw std::invalid_argument("unknown AQE Shuffle partition spec");
    require(range.first_map >= 0 && range.first_map <= range.end_map && range.end_map <= maps &&
        range.first_reducer >= 0 && range.first_reducer <= range.end_reducer && range.end_reducer <= reducers,
        "AQE Shuffle read outside exact original mapper/reducer domain");
    return range;
}
}
NativeAQEShuffleReadGeneration::NativeAQEShuffleReadGeneration(uint64_t generation, uint32_t port,
        int32_t reducers, int32_t lowering_mappers, std::vector<Mapper> maps)
    : generation_(generation), port_(port), reducers_(reducers), mappers_count_(int32_t(maps.size())), lowering_mappers_(lowering_mappers),
      mappers_(std::make_shared<const std::vector<Mapper>>(std::move(maps))) {}
std::shared_ptr<NativeAQEShuffleReadGeneration> NativeAQEShuffleReadGeneration::from_authenticated(
        const std::shared_ptr<const Materialization> &source, const std::vector<uint32_t> &map_tasks, uint32_t port, int32_t reducers, int32_t lowering_mappers) {
    std::map<uint32_t, const ResultManifest *> manifests;
    for (const auto &manifest : source->blocks.producers) manifests.emplace(manifest->identity.task_id, manifest.get());
    std::vector<Mapper> maps;
    for (auto task : map_tasks) {
        const auto &manifest = *manifests.at(task);
        Mapper map{manifest.identity,{}};
        for (const auto &file : manifest.outputs) if (file.port == port && (file.rows || file.bytes))
            map.payloads.emplace(file.partition,file);
        maps.push_back(std::move(map));
    }
    auto result = std::shared_ptr<NativeAQEShuffleReadGeneration>(new NativeAQEShuffleReadGeneration(source->generation,port,reducers,lowering_mappers,std::move(maps)));
    result->source_ = source;
    return result;
}
bool NativeAQEShuffleReadGeneration::matches_source(const std::shared_ptr<const Materialization> &source) const {
    assert_current(); auto actual = source_.lock();
    return actual && actual == source && !actual.owner_before(source) && !source.owner_before(actual) &&
        source->generation == generation_;
}
void NativeAQEShuffleReadGeneration::assert_current() const {
    if (!current_.load()) throw std::logic_error("native AQE Shuffle read generation was invalidated or closed");
}
void NativeAQEShuffleReadGeneration::revoke() noexcept {
    current_.store(false);
    std::atomic_store(&mappers_,std::shared_ptr<const std::vector<Mapper>>{});
}
std::vector<NativeAQEShuffleReadSlice> NativeAQEShuffleReadGeneration::select(const NativeAQEShuffleReadRange &range) const {
    assert_current();
    auto maps = std::atomic_load(&mappers_);
    if (!maps) throw std::logic_error("native AQE Shuffle read source already released");
    require(range.first_map >= 0 && range.first_map <= range.end_map && range.end_map <= num_mappers() &&
        range.first_reducer >= 0 && range.first_reducer <= range.end_reducer && range.end_reducer <= reducers_,"foreign AQE read range");
    std::vector<NativeAQEShuffleReadSlice> selected;
    if (range.first_reducer != range.end_reducer) for (int32_t i = range.first_map; i < range.end_map; ++i) {
        const auto &map = maps->at(size_t(i));
        NativeAQEShuffleReadSlice slice{map.producer,port_,uint32_t(range.first_reducer),uint32_t(range.end_reducer),{}};
        for (auto file = map.payloads.lower_bound(uint32_t(range.first_reducer)); file != map.payloads.end() && file->first < uint32_t(range.end_reducer); ++file)
            slice.payloads.push_back(file->second);
        selected.push_back(std::move(slice));
    }
    assert_current(); return selected;
}
std::shared_ptr<NativeAQEShuffleReadRDD> NativeAQEShuffleReadRDD::create(std::shared_ptr<NativeShuffledRDD> original,
        std::shared_ptr<NativeAQEShuffleReadGeneration> generation, const e::PartitionSpecs &specs) {
    require(original && generation,"AQE read requires actual original Shuffle and selected generation");
    generation->assert_current();
    require(specs.size() <= size_t(INT32_MAX),"AQE read partition count exceeds Int domain");
    auto result = std::shared_ptr<NativeAQEShuffleReadRDD>(new NativeAQEShuffleReadRDD(std::move(original),std::move(generation),e::NativePartitionSpecs::create(specs).get()));
    result->issued_ = result; return result;
}
NativeAQEShuffleReadRDD::NativeAQEShuffleReadRDD(std::shared_ptr<NativeShuffledRDD> original,
        std::shared_ptr<NativeAQEShuffleReadGeneration> generation, e::PartitionSpecs specs)
    : RDD(original->context(),{original->dependency()}), original_(std::move(original)), generation_(std::move(generation)), specs_(std::move(specs)) {
    original_->handle()->validate(original_->dependency());
    require(generation_->lowering_mappers() == original_->parent()->get_num_partitions() &&
        generation_->num_reducers() == original_->handle()->num_partitions(),"AQE selected layout differs from original Shuffle dependency");
    bool coalesced = true; std::vector<int32_t> starts; std::set<int32_t> unique;
    for (const auto &spec : specs_) {
        auto range = read_range(*spec,generation_->num_mappers(),generation_->num_reducers());
        partitions_.push_back(std::make_shared<NativeAQEShuffleReadPartition>(int32_t(partitions_.size()),spec,range));
        const auto *value = dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
        if (value) { starts.push_back(value->start_reducer_index); coalesced = unique.insert(value->start_reducer_index).second && coalesced; }
        else coalesced = false;
    }
    if (coalesced) partitioner_ = std::make_shared<rdd::CoalescedPartitioner>(original_->dependency()->partitioner(),std::move(starts));
}
bool NativeAQEShuffleReadRDD::is_issued(const std::shared_ptr<NativeAQEShuffleReadRDD> &value) {
    if (!value) return false;
    auto issued = value->issued_.lock();
    return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
}
std::vector<NativeAQEShuffleReadSlice> NativeAQEShuffleReadRDD::selected_inputs(const rdd::Partition &partition) const {
    assert_current();
    const auto parts = partitions();
    require(partition.index() >= 0 && size_t(partition.index()) < parts->size() && parts->at(size_t(partition.index())).get() == &partition,
        "AQE read received a foreign partition");
    return generation_->select(static_cast<const NativeAQEShuffleReadPartition &>(partition).range());
}
NativeAQEShuffleReadRDD::IteratorPtr NativeAQEShuffleReadRDD::compute(const rdd::Partition &partition, TaskContext &task) const {
    task.kill_task_if_interrupted(); require(!task.is_completed(),"AQE read in completed TaskContext");
    require(task.partition_id() == partition.index(),"AQE read TaskContext partition mismatch");
    (void)selected_inputs(partition);
    throw std::logic_error("native AQE Shuffle data execution requires existing Worker EP lowering");
}
std::vector<std::string> NativeAQEShuffleReadRDD::get_preferred_locations(const rdd::Partition &partition) const {
    (void)selected_inputs(partition);
    throw std::logic_error("AQE preferred locations require the actual native output-location tracker");
}
NativeAQEShuffleReadPlanningRDD::GCArgs NativeAQEShuffleReadPlanningRDD::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const NativeShuffledPlanningRDD> source, std::shared_ptr<NativeAQEShuffleReadGeneration> generation, const e::PartitionSpecs &specs) {
    auto core = NativeAQEShuffleReadRDD::create(source->typed_core(),std::move(generation),specs);
    return {access.member(source),{access.member(e::PlanningRDD::Ptr(source->parent()))},c::qualify_native(std::move(core))};
}
e::PlanningRDD::Ptr NativeAQEShuffleReadPlanningRDD::create(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const NativeShuffledPlanningRDD> source, std::shared_ptr<NativeAQEShuffleReadGeneration> generation, const e::PartitionSpecs &specs) {
    return c::NodeFactory<NativeAQEShuffleReadPlanningRDD>::make(access,source,std::move(generation),specs);
}
e::SparkPlan::Ptr NativeAQEShuffleReadPlanningRDD::region() const {
    read_core()->assert_current(); return e::CurrentAccess::get().local(fields_.get<0>())->region();
}
std::shared_ptr<NativeAQEShuffleReadRDD> NativeAQEShuffleReadPlanningRDD::read_core() const {
    auto result = fields_.get<2>().get(); result->assert_current(); return result;
}
NativeAQEShuffleReadPlanningRDD::BatchRDDPtr NativeAQEShuffleReadPlanningRDD::core() const { return read_core(); }
void validate_native_aqe_shuffle_reader(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange,
        e::PlanningBorrow<const NativeShuffledPlanningRDD> source, int32_t shuffle, int32_t mappers, int32_t reducers) {
    require(source && source->region() == exchange && source->handle()->shuffle_id() == shuffle &&
        source->handle()->num_partitions() == reducers && source->parent()->get_num_partitions() == mappers,
        "AQE reader source differs from exact lowered Exchange/dependency layout");
    source->handle()->validate(source->dependency());
}
}
