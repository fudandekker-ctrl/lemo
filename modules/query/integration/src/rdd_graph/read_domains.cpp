#include "../native_rdd_graph_compiler.hpp"
#include "input_analysis.hpp"
#include "computation_records.hpp"
#include "read_domains.hpp"
#include "../native_rdd_execution_internal.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include <duckdb/main/database.hpp>
#include <algorithm>
#include <map>
#include <tuple>

namespace lemo::native_rdd_execution_detail {
namespace pc = p::compilation;
uint32_t ReadDomainBinder::attach_exchange(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle,size_t parent) {
    auto &graph = description_.graph;
    auto &outputs = description_.outputs;
    auto &exchanges = description_.exchanges;
    auto &job_shuffles = description_.job_shuffles;
    auto &shuffle_origins = description_.shuffle_origins;
    auto &coalescible_exchanges = description_.coalescible_exchanges;
    auto &actual_shuffle_bindings = description_.actual_shuffle_bindings;
    const auto &eligible_shuffle = analysis_.eligible_shuffle;
    auto &next_exchange = next_exchange_;

    auto &maps=graph.computations.at(outputs.at(parent).computation);
    if (shuffle->typed_core()->rectangular_read())
        require(std::is_sorted(maps.partitions.begin(),maps.partitions.end(),[](const auto &left,const auto &right) {
            return left.id < right.id;
        }), "mapper read requires the original Task-ID-sorted producer domain");
    // Distinct AQE occurrences may read different intervals of the same real
    // dependency. They still have one writer and one original reducer domain.
    for (const auto &cut : job_shuffles) if (cut.shuffle && cut.shuffle->dependency() == shuffle->dependency()) {
        require(maps.exchanges.size() == 1 && maps.exchanges.front().id == cut.exchange &&
            maps.request.output_schema == shuffle->input_schema() &&
            maps.partitions.size() == size_t(shuffle->parent()->get_num_partitions()),
            "AQE Shuffle occurrence changed its actual producer");
        exchanges.emplace(&*shuffle, cut.exchange);
        return cut.exchange;
    }
    if(const auto found=exchanges.find((shuffle ? &*shuffle : nullptr));found!=exchanges.end()) {
        require(maps.exchanges.size()==1 && maps.exchanges.front().id==found->second &&
            maps.exchanges.front().port==0 && maps.request.output_schema==shuffle->input_schema() &&
            maps.partitions.size()==size_t(shuffle->parent()->get_num_partitions()),
            "cached native Shuffle belongs to another producer computation");
        return found->second;
    }
    require(maps.exchanges.empty() && maps.request.output_schema==shuffle->input_schema() &&
        maps.partitions.size()==size_t(shuffle->parent()->get_num_partitions()),
        "native Shuffle producer has conflicting declarations or sealed domain");
    const auto &hash=shuffle->hash_binding();const auto range_binding=shuffle->range_binding();const auto buckets=uint32_t(shuffle->handle()->num_partitions());
    std::vector<uint32_t> fields;
    if(hash) {
        const auto &family=hash->hash().physical_contract();
        require(family.engine_version==duckdb::DuckDB::LibraryVersion() && family.algorithm=="duckdb_hash" &&
            family.bucket_mapping=="unsigned_hash_modulo","native Shuffle differs from actual Worker Hash family");
        for(auto ordinal:hash->input_ordinals()) fields.push_back(shuffle->input_schema().at(ordinal).id);
    }
    const auto id=next_exchange++;
    const uint32_t range_key=range_binding?shuffle->input_schema().at(range_binding->keys().front().column_index).id:0;
    const bool round_robin = bool(e::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(shuffle->routing_partitioning()));
    job_shuffles.push_back({shuffle->typed_core(),id,bool(hash),bool(range_binding),{},round_robin});
    maps.exchanges.emplace_back(id,0,range_binding?ExchangeKind::Range:hash?ExchangeKind::Hash:round_robin?ExchangeKind::RoundRobin:ExchangeKind::Gather,buckets,range_key,fields);
    for(auto &part:maps.partitions) part.output_ports={{0,range_binding?OutputLayout::Range:hash?OutputLayout::Hash:round_robin?OutputLayout::RoundRobin:OutputLayout::Single,buckets,0,range_key,fields}};
    if(range_binding) {
        NativeRangeMapSpec spec;spec.input_partitions=uint32_t(shuffle->parent()->get_num_partitions());
        spec.buckets=buckets;spec.keys=range_binding->keys();spec.bounds=range_binding->partitioner().range_bounds();
        require(!maps.range_map,"native Range producer has another completed partitioner");
        maps.range_map=std::move(spec);
    }
    if(const auto actual=e::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->actual_exchange())) {
        shuffle_origins.emplace(id,actual->shuffle_origin());
        if(shuffle==eligible_shuffle) {
            require(actual->shuffle_origin()==e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS && bool(hash),
                "native AQE Exchange qualification changed during lowering");
            coalescible_exchanges.insert(id);
        }
        if (hash || (round_robin && actual->shuffle_origin()==e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE))
            actual_shuffle_bindings.emplace(id,NativeShuffleQueryStageBinding{
            actual,shuffle->handle()->shuffle_id(),id,0,0,buckets,shuffle});
    }
    exchanges.emplace((shuffle ? &*shuffle : nullptr),id);return id;

}
ShuffleReadBinding ReadDomainBinder::bind_shuffle_read(
        const e::PlanningBorrow<const NativeShuffledPlanningRDD> &reader, size_t parent) {
    return {reader, parent, attach_exchange(reader, parent)};
}
void ReadDomainBinder::shuffle_read(size_t region,uint32_t computation,pc::ComputationPartition &task,uint32_t port,
    const ShuffleReadBinding &binding,uint32_t bucket) {
    const auto &shuffle = binding.reader;
    const auto parent = binding.parent;
    const auto &requested_reads = analysis_.requested_reads;
    auto &read_computations = description_.read_computations;
    auto &graph = description_.graph;
    const auto &outputs = description_.outputs;

    const auto exchange=binding.exchange;
    if (!bucket && !requested_reads.empty())
        require(read_computations.emplace(std::make_pair(region,port),ReadComputation{computation,port,exchange}).second,
            "source read computation repeats its physical input port");
    const auto &maps=graph.computations.at(outputs.at(parent).computation);
    const auto &specs = shuffle->partition_specs();
    require(bucket < specs.size(), "native Shuffle read has a foreign partition");
    if (shuffle->typed_core()->rectangular_read()) {
        require(maps.partitions.size() == size_t(shuffle->parent()->get_num_partitions()),
            "mapper read lost its lowering mapper domain");
        const auto range = e::shuffle_partition_range(*specs[bucket],shuffle->parent()->get_num_partitions(),
            shuffle->handle()->num_partitions());
        PlanInput input;
        input.producer = ProducerPartition{maps.id,maps.partitions.at(size_t(range.first_map)).id,
            uint32_t(range.first_reducer),0};
        input.shuffle = SharedShuffleRead{uint32_t(range.first_map),uint32_t(range.end_map),uint32_t(range.end_reducer)};
        const auto slot = uint32_t(task.inputs.size());
        task.inputs.push_back(std::move(input));
        task.input_ports.push_back({port,{slot},PartitionReadKind::MapRange,exchange});
        return;
    }
    const auto interval = dynamic_cast<const e::CoalescedPartitionSpec *>(specs[bucket].get());
    require(interval && interval->start_reducer_index >= 0 && interval->end_reducer_index > interval->start_reducer_index,
        "native Shuffle read requires its complete reducer interval");
    PlanInput input;input.producer=ProducerPartition{maps.id,maps.partitions.empty()?0:maps.partitions.front().id,
        uint32_t(interval->start_reducer_index),0};
    input.shuffle=SharedShuffleRead{0,uint32_t(maps.partitions.size()),uint32_t(interval->end_reducer_index)};
    const auto slot=uint32_t(task.inputs.size());task.inputs.push_back(std::move(input));
    task.input_ports.push_back({port,{slot},(shuffle->hash_binding() || shuffle->range_binding() ||
        e::CurrentAccess::get().cast<const c::RoundRobinPartitioning>(shuffle->routing_partitioning()))?PartitionReadKind::Shuffle:PartitionReadKind::Gather,exchange});

}
} // namespace lemo::native_rdd_execution_detail

namespace lemo {
using namespace native_rdd_execution_detail;
void NativeRDDGraphCompiler::issue_read_bindings(NativeResultPlanBinding &result_binding,
        const CompiledQuery &query, const InputAnalysis &inputs, const ComputationDescription &descriptions,
        const std::map<std::pair<uint32_t,uint32_t>,uint32_t> &native_input_ports,
        const physical::LoweringResult &lowered) {
    const auto &requested_reads = inputs.requested_reads;
    const auto &read_computations = descriptions.read_computations;
    using ReadKey = std::pair<uint32_t,uint32_t>;
    std::map<ReadKey,std::vector<const p::PhysicalTaskInputTrace *>> input_origins;
    std::map<std::tuple<uint32_t,uint32_t,uint32_t>,const PlanInputPort *> final_ports;
    std::map<ReadKey,std::shared_ptr<const std::vector<NativeResultPlanBinding::ReadInput>>> issued_reads;
    if (!requested_reads.empty()) {
        for (const auto &trace : lowered.input_origins) input_origins[{trace.origin.computation,trace.origin.port}].push_back(&trace);
        for (const auto &stage : query.stages) for (const auto &task : stage.tasks) for (const auto &port : task.input_ports)
            final_ports.emplace(std::make_tuple(stage.id,task.id,port.port),&port);
    }
    for (const auto &requested : requested_reads) {
        const ReadComputation *selected = nullptr;
        if (requested.port) {
            const auto found = read_computations.find({requested.region,*requested.port});
            if (found != read_computations.end()) selected = &found->second;
        } else {
            auto found = read_computations.lower_bound({requested.region,0});
            if (found != read_computations.end() && found->first.first == requested.region) {
                selected = &found->second;
                ++found;
                require(found == read_computations.end() || found->first.first != requested.region,
                    "source read occurrence has ambiguous physical input roles");
            }
        }
        if (!selected) {
            if (!requested.required) continue;
            throw e::UnsupportedQueryExecutionPath("source read occurrence has no native Shuffle consumer");
        }
        const auto native_port = native_input_ports.at({selected->computation,selected->port});
        const ReadKey key{selected->computation,native_port};
        auto issued = issued_reads.find(key);
        if (issued == issued_reads.end()) {
            std::vector<NativeResultPlanBinding::ReadInput> inputs;
            const auto origins = input_origins.find(key);
            if (origins != input_origins.end()) for (const auto *value : origins->second) {
                const auto &trace = *value;
                const auto port = final_ports.find({trace.stage,trace.task,trace.port});
                require(port != final_ports.end() && port->second->kind == PartitionReadKind::Shuffle &&
                    port->second->exchange == selected->exchange && port->second->read_group == trace.read_group,
                    "source read provenance differs from its final Task input contract");
                inputs.push_back({trace.stage,trace.task,trace.port,trace.origin.partition,port->second->exchange,port->second->read_group,
                    trace.origin.computation,trace.origin.port});
            }
            if (inputs.empty()) {
                if (!requested.required) continue;
                throw e::UnsupportedQueryExecutionPath("source read occurrence has no final native input domain");
            }
            issued = issued_reads.emplace(key,std::make_shared<const std::vector<NativeResultPlanBinding::ReadInput>>(std::move(inputs))).first;
        }
        result_binding.reads_.push_back({requested.path,requested.occurrence,issued->second});
    }
}

NativeShuffleQueryStageBinding NativeResultPlanBinding::source_shuffle(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> reader, const CompiledQuery &query) const {
    require(query.validation == validation_, "source Shuffle binding has another validation owner");
    return source_shuffle_plan(access, reader, query);
}
NativeShuffleQueryStageBinding NativeResultPlanBinding::source_shuffle_plan(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> reader, const ExecutionPlan &query) const {
    require(reader && validation_ && execution_plan_matches_validation(query,validation_),
        "source Shuffle binding requires its actual validated lowering");
    auto exchange = reader->actual_exchange();
    for (const auto &b : shuffles_) if (access.matches_identity(b.reader,reader)) {
        require(exchange && access.matches_identity(b.exchange,exchange) && reader->handle()->shuffle_id() == b.shuffle,
            "source Shuffle lineage changed after lowering");
        return {exchange,b.shuffle,b.id,b.producer,b.port,b.buckets,reader};
    }
    throw std::invalid_argument("source Shuffle reader was not issued by this lowering");
}

NativeResultPlanBinding::BroadcastCut NativeResultPlanBinding::source_broadcast(
        const std::shared_ptr<NativeBatchRDD> &build, const CompiledQuery &query) const {
    require(build && validation_ && query.validation == validation_ && execution_plan_matches_validation(query,validation_),
        "source Broadcast binding requires its actual validated lowering");
    const BroadcastCut *cut = nullptr;
    for (const auto &binding : broadcasts_) if (binding.build.lock() == build) {
        require(!cut,"source Broadcast build has ambiguous Exchange ownership");
        cut = &binding.cut;
    }
    require(cut,"source Broadcast build was not issued by this lowering");
    return *cut;
}

bool NativeResultPlanBinding::matches(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::SparkPlan> plan, const CompiledQuery &query) const {
    return validation_ && plan && query.validation == validation_ &&
        access.matches_identity(plan_, plan) && execution_plan_matches_validation(query, validation_);
}
bool NativeResultPlanBinding::matches_plan(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::SparkPlan> plan, const ExecutionPlan &query) const {
    return validation_ && plan && access.matches_identity(plan_, plan) &&
        execution_plan_matches_validation(query, validation_);
}
const std::vector<NativeResultPlanBinding::ReadInput> &NativeResultPlanBinding::source_read(
        execution::PlanningOwnerAccess &access,const NativeRDDPath &path,e::PlanningRDD::Ptr occurrence,
        const CompiledQuery &query) const {
    require(occurrence && validation_ && query.validation == validation_ && execution_plan_matches_validation(query,validation_),
        "source read binding requires its actual validated lowering");
    for (const auto &binding : reads_) if (binding.path == path) {
        require(access.matches_identity(binding.occurrence,occurrence),"source read occurrence changed after lowering");
        return *binding.inputs;
    }
    throw std::invalid_argument("source read path was not issued by this lowering");
}
} // namespace lemo
