#include "cspark/master/planning.hpp"
#include "cspark/plan/shared_shuffle.hpp"
#include <algorithm>
#include <cmath>
#include "cspark/plan/capacity.hpp"
#include <stdexcept>
#include <tuple>

namespace cspark {
namespace {
void require(bool ok,const char *message) { if(!ok)throw std::invalid_argument(message); }
using Block=std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
Block identity(const ProducerPartition &r) { return {r.stage_id,r.task_id,r.port,r.partition}; }
const PlanStage &stage(const ExecutionPlan &p,uint32_t id) {
    const auto i=std::find_if(p.stages.begin(),p.stages.end(),[&](const auto &s){return s.id==id;});
    require(i!=p.stages.end(),"adaptive physical stage missing");return *i;
}
PlanStage &stage(ExecutionPlan &p,uint32_t id) { return const_cast<PlanStage &>(stage(static_cast<const ExecutionPlan &>(p),id)); }
uint64_t add(uint64_t a,uint64_t b) { require(b<=UINT64_MAX-a,"adaptive byte overflow");return a+b; }
void check_materialization(const ExecutionPlan &plan, const Materialization &materialization,
    const ValidatedAdaptivePlan *validated) {
    require(materialization.generation > 0, "unversioned adaptive materialization");
    const auto stats = summarize_materialized_stage(plan, materialization, validated);
    require(encode_stage_statistics(stats) == encode_stage_statistics(materialization.statistics),
        "adaptive blocks/statistics disagree");
}
// All output layouts remain unchanged. Wide consumers get the new map domain;
// no narrow consumer is silently allowed to inherit an obsolete partition proof.
bool rebind_consumers(const ExecutionPlan &original,AdaptiveResultPlan &r,
                     const std::map<uint32_t,std::vector<uint32_t>> &mapping) {
    size_t rebound_inputs=0;
    std::map<uint32_t,std::map<uint32_t,std::vector<uint32_t>>> pending{{r.consumer_stage,mapping}};
    while(!pending.empty()) {
        auto entry=std::move(*pending.begin());pending.erase(pending.begin());
        const auto id=entry.first;const auto &producer=stage(original,id);
        for(auto &child:r.plan.stages) {
            if(child.id==id)continue;
            bool reads=false,narrow=false;
            for(const auto &task:child.tasks)for(const auto &port:task.input_ports)for(auto index:port.inputs) {
                const auto &input=task.inputs.at(index);
                if(input.producer && input.producer->stage_id==id){reads=true;narrow|=port.kind==PartitionReadKind::Narrow;}
            }
            if(!reads)continue;
            if(narrow) {
                if(!producer.exchanges.empty() || !child.native_fragment || child.native_fragment->partitioning.scope!=NativePartitionScope::RowLocal ||
                   child.native_fragment->sources.size()!=1 || !child.native_variants.empty() || child.tasks.empty())return false;
                std::set<uint32_t> seen;
                for(const auto &task:child.tasks) {
                    if(task.inputs.size()!=1 || !task.inputs[0].producer || task.inputs[0].producer->stage_id!=id || task.inputs[0].producer->partition ||
                       task.input_ports.size()!=1 || task.input_ports[0].kind!=PartitionReadKind::Narrow || task.output_ports.size()!=1 ||
                       !seen.insert(task.inputs[0].producer->task_id).second)return false;
                }
                if(seen.size()!=producer.tasks.size())return false;
                const auto old=child.tasks;const auto prototype=old.front();child.tasks.clear();
                const auto &revised=stage(r.plan,id);std::map<uint32_t,std::vector<uint32_t>> next;
                for(const auto &parent:revised.tasks) {
                    if(parent.output_ports.size()!=1 || parent.output_ports.front().layout!=OutputLayout::Single)return false;
                    auto task=prototype;task.id=parent.id;task.partition_id.reset();
                    task.inputs[0].producer=ProducerPartition{id,parent.id,0,parent.output_ports.front().port};
                    child.tasks.push_back(std::move(task));
                    for(const auto &previous:old)next[previous.id].push_back(parent.id);
                }
                child.shuffle_reads.clear();child.physical_read.reset();pending.emplace(child.id,std::move(next));
            } else for(auto &task:child.tasks) {
                auto old=task.inputs;std::vector<PlanInput> inputs;
                for(auto &port:task.input_ports) {
                    auto indices=port.inputs;port.inputs.clear();std::set<Block> seen;
                    for(auto index:indices) {
                        auto input=old.at(index);
                        if(input.producer && input.producer->stage_id==id) {
                            if(port.kind==PartitionReadKind::Source)return false;
                            const auto ex=std::find_if(producer.exchanges.begin(),producer.exchanges.end(),[&](const auto &e){return e.id==port.exchange && e.port==input.producer->port;});
                            if(ex==producer.exchanges.end())return false;
                            if (input.shuffle) {
                                if (input.shuffle->map_begin || input.shuffle->map_end!=producer.tasks.size()) return false;
                                const auto &revised=stage(r.plan,id);
                                if (revised.tasks.empty() || inputs.size()>=10000 || ++rebound_inputs>100000) return false;
                                input.shuffle->map_end=revised.tasks.size();
                                input.producer->task_id=std::min_element(revised.tasks.begin(),revised.tasks.end(),
                                    [](const auto &a,const auto &b){return a.id<b.id;})->id;
                                port.inputs.push_back(inputs.size());inputs.push_back(std::move(input));continue;
                            }
                            for(auto target:entry.second.at(input.producer->task_id)) {
                                auto replacement=input;replacement.producer->task_id=target;
                                if(seen.insert(identity(*replacement.producer)).second) {if(inputs.size()>=10000 || ++rebound_inputs>100000)return false;port.inputs.push_back(inputs.size());inputs.push_back(std::move(replacement));}
                            }
                        } else if(!input.producer || seen.insert(identity(*input.producer)).second) {if(inputs.size()>=10000 || ++rebound_inputs>100000)return false;port.inputs.push_back(inputs.size());inputs.push_back(std::move(input));}
                    }
                }task.inputs=std::move(inputs);
            }
            if(!narrow){child.shuffle_reads.clear();child.physical_read.reset();child.shuffle_reads=analyze_physical_shuffle_reads(r.plan,child).groups;}
            if(std::find(r.revised_stages.begin(),r.revised_stages.end(),child.id)==r.revised_stages.end())r.revised_stages.push_back(child.id);
        }
    }return true;
}
bool candidate_fits(AdaptiveResultPlan &candidate, const ValidatedAdaptivePlan *validated) {
    try { candidate.snapshot=validated ? make_plan_snapshot(std::move(candidate.plan),candidate.query_id,validated->snapshot()) :
        make_plan_snapshot(candidate.plan,candidate.query_id);return true; }
    catch(const PlanCapacityExceeded &) { return false; }
}

struct PairBlock {
    PlanInput input;
    uint64_t rows;
};
using PairBlocks = std::vector<PairBlock>;
using PairGroups = std::vector<std::pair<size_t,size_t>>;

PairGroups split_pair_blocks(const PairBlocks &blocks, uint64_t target) {
    PairGroups groups;
    size_t begin = 0;
    uint64_t rows = 0;
    for (size_t i = 0; i < blocks.size(); ++i) {
        if (blocks[i].rows > target) return {};
        if (blocks[i].rows > target - rows) {
            groups.emplace_back(begin, i);
            begin = i;
            rows = 0;
        }
        rows += blocks[i].rows;
    }
    groups.emplace_back(begin, blocks.size());
    return groups;
}

std::optional<AdaptiveResultPlan> split_cartesian_stage(const ExecutionPlan &plan, const PlanStage &sink,
    const std::array<uint32_t,2> &ports,
    const Materialization &left, const Materialization &right, const AdaptiveOptimizationOptions &options,
    const ValidatedAdaptivePlan *validated) {
    const auto target = options.non_equi_target_pairs;
    if (!options.non_equi_split || !target || sink.tasks.empty() || sink.table_output ||
        !sink.native_variants.empty()) return {};
    if (left.statistics.query_id != right.statistics.query_id ||
        left.statistics.plan_sha256 != right.statistics.plan_sha256 ||
        left.statistics.stage_id == right.statistics.stage_id) return {};
    check_materialization(plan, left, validated);
    check_materialization(plan, right, validated);
    std::map<Block, PartitionStatistics> stats;
    for (const auto *source : {&left, &right}) for (const auto &block : source->blocks)
        stats.emplace(Block{block.producer.stage_id, block.producer.task_id, block.output.port,
            block.output.partition}, PartitionStatistics{block.output.rows, block.output.bytes});

    const PlanShuffleDomains domains(plan);
    struct Input {
        PairBlocks blocks;
        uint64_t rows = 0, bytes = 0;
    };
    using Domain = std::vector<Block>;
    std::array<std::map<Domain,Input>,2> inputs;
    struct Pair { const PlanTask *task; const Input *left; const Input *right; };
    std::vector<Pair> pairs;
    std::map<const Input *,uint64_t> max_right;
    size_t references = 0;
    bool hot = false;
    for (const auto &task : sink.tasks) {
        if (task.input_ports.size() != 2 || task.partition_id) return {};
        const Input *sides[2]{};
        for (size_t side = 0; side < 2; ++side) {
            const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(),
                [&](const auto &p) { return p.port == ports[side]; });
            if (port == task.input_ports.end() || port->kind != PartitionReadKind::PartitionPairs ||
                port->inputs.empty()) return {};
            Domain key;
            for (auto index : port->inputs) {
                const auto &input = task.inputs.at(index);
                if (!input.producer || input.empty || input.range || !input.uri.empty()) return {};
                const auto count = input.shuffle ? domains.block_count(input) : 1;
                if (count > 100000 - references) return {};
                references += count;
                const auto append = [&](const auto &ref) { key.push_back(identity(ref)); };
                if (input.shuffle) domains.for_each_block(input, append);
                else append(*input.producer);
            }
            auto [it, inserted] = inputs[side].try_emplace(std::move(key));
            auto &value = it->second;
            if (inserted) for (const auto &key : it->first) {
                const auto found = stats.find(key);
                const auto &[stage, map, port, bucket] = key;
                PartitionStatistics block;
                if (found != stats.end()) block = found->second;
                else {
                    const auto &source = stage == left.statistics.stage_id ? left : right;
                    if (stage != source.statistics.stage_id || !source.blocks.is_empty(map, port, bucket)) return {};
                }
                PlanInput input;
                input.producer = ProducerPartition{stage, map, bucket, port};
                value.blocks.push_back({std::move(input), block.rows});
                value.rows = add(value.rows, block.rows);
                value.bytes = add(value.bytes, block.stored_bytes);
            }
            sides[side] = &value;
        }
        pairs.push_back({&task, sides[0], sides[1]});
        auto &maximum = max_right[sides[0]];
        maximum = std::max(maximum, sides[1]->rows);
        hot |= sides[1]->rows && sides[0]->rows > target / sides[1]->rows;
    }
    if (!hot) return {};

    // The validator requires each left group to be identical across its
    // complete right domain. Size it once against its heaviest right partner.
    struct Candidate {
        std::vector<std::pair<PairGroups,PairGroups>> groups;
        uint64_t replication = 0, tasks = 0;
    };
    std::optional<Candidate> best;
    for (unsigned mode = 0; mode < 3; ++mode) {
        Candidate candidate;
        size_t input_count = 0;
        for (const auto &pair : pairs) {
            const auto &l = *pair.left;
            const auto &r = *pair.right;
            const auto right_max = max_right.at(&l);
            uint64_t left_target = l.rows;
            if (right_max && l.rows > target / right_max) {
                if (mode == 0) left_target = target / right_max;
                if (mode == 2) {
                    const auto balanced = std::sqrt(static_cast<long double>(target) * l.rows / right_max);
                    if (balanced < static_cast<long double>(l.rows))
                        left_target = std::max<uint64_t>(1, static_cast<uint64_t>(balanced));
                }
            }
            auto a = split_pair_blocks(l.blocks, left_target);
            if (a.empty()) break;
            uint64_t heaviest = 0;
            for (const auto &[begin,end] : a) {
                uint64_t rows = 0;
                for (size_t i = begin; i < end; ++i) rows += l.blocks[i].rows;
                heaviest = std::max(heaviest, rows);
            }
            const auto right_target = mode == 0 || !heaviest ? r.rows : target / heaviest;
            auto b = split_pair_blocks(r.blocks, right_target);
            if (b.empty()) break;
            const auto count = uint64_t(a.size()) * b.size();
            if (count > max_execution_partitions - candidate.tasks) break;
            const auto reads = uint64_t(l.blocks.size()) * b.size() + uint64_t(r.blocks.size()) * a.size();
            if (reads > 100000 - input_count) break;
            input_count += reads;
            if (a.size() - 1 > options.replication_bytes / std::max<uint64_t>(1,r.bytes) ||
                b.size() - 1 > options.replication_bytes / std::max<uint64_t>(1,l.bytes)) break;
            const auto extra = add(r.bytes * (a.size() - 1), l.bytes * (b.size() - 1));
            if (extra > options.replication_bytes - candidate.replication) break;
            candidate.replication += extra;
            candidate.tasks += count;
            candidate.groups.emplace_back(std::move(a), std::move(b));
        }
        if (candidate.groups.size() == pairs.size() &&
            (!best || std::tie(candidate.replication,candidate.tasks) < std::tie(best->replication,best->tasks)))
            best = std::move(candidate);
    }
    if (!best || best->tasks <= sink.tasks.size()) return {};
    AdaptiveResultPlan result{plan,left.statistics.stage_id,left.generation,left.statistics.query_id,
        left.statistics.plan_sha256,left.statistics.selected,{},options.target_bytes,sink.id,{sink.id},
        AdaptiveSourceBinding{right.statistics.stage_id,right.generation,right.statistics.selected}};
    auto &updated = stage(result.plan,sink.id);
    updated.tasks.clear();
    updated.shuffle_reads.clear();
    updated.physical_read.reset();
    std::map<uint32_t,std::vector<uint32_t>> mapping;
    for (size_t i = 0; i < pairs.size(); ++i) {
        const auto &pair = pairs[i];
        const auto &[left_groups,right_groups] = best->groups[i];
        for (const auto &a : left_groups) for (const auto &b : right_groups) {
            auto task = *pair.task;
            task.id = updated.tasks.size();
            task.inputs.clear();
            for (auto &port : task.input_ports) {
                port.inputs.clear();
                const bool right_side = port.port == ports[1];
                const auto &[begin,end] = right_side ? b : a;
                const auto &blocks = right_side ? pair.right->blocks : pair.left->blocks;
                if (end - begin > 10000 - task.inputs.size()) return {};
                for (size_t j = begin; j < end; ++j) {
                    port.inputs.push_back(task.inputs.size());
                    task.inputs.push_back(blocks[j].input);
                }
            }
            mapping[pair.task->id].push_back(task.id);
            updated.tasks.push_back(std::move(task));
        }
    }
    result.rule = AdaptiveRule::NonEquiSplit;
    if (!rebind_consumers(plan,result,mapping) || !candidate_fits(result,validated)) return {};
    return result;
}

}
std::optional<AdaptiveResultPlan> replan_physical_stage(const AdaptivePhysicalPlan &context,
    const ExecutionPlan &plan,uint32_t id,const Materialization &left,const Materialization &right,
    const AdaptiveOptimizationOptions &options, const ValidatedAdaptivePlan *validated, AdaptiveDecisionDiagnostic *diagnostic) {
    require(options.target_bytes>0 && options.skew_factor>0 && options.broadcast_bytes<=uint64_t(INT64_MAX),"invalid adaptive physical policy");
    if (validated) require(validated->matches(plan,left.statistics.query_id),"physical AQE input differs from validated snapshot");
    AdaptiveDecisionDiagnostic local;
    auto &trace=diagnostic?*diagnostic:local;
    trace.broadcast_reason=options.broadcast?"ineligible-region":"disabled";
    trace.skew_reason=options.skew?"ineligible-region":"disabled";
    const auto region=context.regions.find(id);
    if(region==context.regions.end())return {};
    const auto &sink=stage(plan,id);
    if(sink.table_output || sink.tasks.empty() || !sink.native_variants.empty() || !sink.native_fragment ||
       !same_native_task_fragment(*sink.native_fragment,region->second.original))return {};
    if (region->second.cartesian_ports) {
        if (!options.non_equi_split) return {};
        return split_cartesian_stage(plan, sink, *region->second.cartesian_ports, left, right, options, validated);
    }
    if ((!options.broadcast && !options.skew) || !region->second.request) return {};
    const auto &request=*region->second.request;
    const auto *join=dynamic_cast<const physical::HashPartitionedJoinNode *>(request.selected_node.get());
    if(!join || join->parameters().keys.size()!=1 || sink.tasks.front().input_ports.size()!=2)return {};
    if(left.statistics.query_id!=right.statistics.query_id || left.statistics.plan_sha256!=right.statistics.plan_sha256)return {};
    check_materialization(plan, left, validated);
    check_materialization(plan, right, validated);
    std::map<Block, uint64_t> sizes;
    for (const auto *source : {&left, &right})
        for (const auto &block : source->blocks)
            require(sizes.emplace(identity({block.producer.stage_id, block.producer.task_id,
                block.output.partition, block.output.port}), block.output.bytes).second, "adaptive sources overlap");
    const Materialization *sources[2]{};uint32_t ports[2]{},parents[2]{},output_ports[2]{},exchanges[2]{};
    const auto &keys=region->second.keys;if(keys.size()!=2)return {};
    for(size_t side=0;side<2;++side) {
        ports[side]=keys[side].port;
        const auto port=std::find_if(sink.tasks.front().input_ports.begin(),sink.tasks.front().input_ports.end(),[&](const auto &p){return p.port==ports[side];});
        if(port==sink.tasks.front().input_ports.end() || port->kind!=PartitionReadKind::Shuffle || port->inputs.empty())return {};
        const auto &input=sink.tasks.front().inputs.at(port->inputs.front());if(!input.producer)return {};
        parents[side]=input.producer->stage_id;output_ports[side]=input.producer->port;exchanges[side]=port->exchange;
        sources[side]=parents[side]==left.statistics.stage_id?&left:parents[side]==right.statistics.stage_id?&right:nullptr;
        if(!sources[side])return {};
    }
    if(parents[0]==parents[1])return {}; // Shared occurrences need separate domain proofs.
    const PlanShuffleDomains domains(plan);
    const auto compact_block = [&](const ProducerPartition &ref) {
        const auto &domain=domains.domain(ref);
        const auto map=std::lower_bound(domain.maps->begin(),domain.maps->end(),ref.task_id);
        require(map!=domain.maps->end() && *map==ref.task_id,"adaptive block outside shared map domain");
        const auto ordinal=static_cast<uint32_t>(map-domain.maps->begin());
        PlanInput input;input.producer=ref;input.shuffle=SharedShuffleRead{ordinal,ordinal+1,ref.partition+1};return input;
    };
    AdaptiveResultPlan result{plan,left.statistics.stage_id,left.generation,left.statistics.query_id,
        left.statistics.plan_sha256,left.statistics.selected,{},options.target_bytes,id,{id},
        AdaptiveSourceBinding{right.statistics.stage_id,right.generation,right.statistics.selected}};
    auto &updated=stage(result.plan,id);updated.shuffle_reads.clear();updated.physical_read.reset();
    std::map<uint32_t,std::vector<uint32_t>> mapping;
    // Materialization is Stage-wide; an AQE Join input is one Exchange output.
    // Other output ports can belong to different computations in the same Task.
    uint64_t bytes[2]{};
    for(size_t side=0;side<2;++side)for(const auto &b:sources[side]->blocks)if(b.output.port==output_ports[side]) {
        bytes[side]=add(bytes[side],b.output.bytes);
    }
    trace.join_input_bytes=std::array<uint64_t,2>{bytes[0],bytes[1]};
    trace.join_input_stages={parents[0],parents[1]};
    trace.join_output_ports={output_ports[0],output_ports[1]};
    const auto public_columns=[](const physical::Columns &columns) {
        return std::none_of(columns.begin(),columns.end(),[](const auto &column){return column.role==physical::ValueRole::AggregateState || column.role==physical::ValueRole::NativeValue;});
    };
    bool broadcast_codec=true;
    for(const auto &port:join->inputs())broadcast_codec &= public_columns(port.columns);
    for(const auto &port:join->outputs())broadcast_codec &= public_columns(port.columns);
    if(options.broadcast)trace.broadcast_reason=!broadcast_codec?"unsupported-native-codec":
        !context.select_broadcast?"no-policy":"no-eligible-build-side";
    if(options.broadcast && broadcast_codec && context.select_broadcast) {
        const std::array<uint32_t,2> input_ports{{join->inputs()[0].port,join->inputs()[1].port}};
        const auto selected=context.select_broadcast(join->parameters().type,input_ports,{bytes[0],bytes[1]},options.broadcast_bytes);
        if(selected) {
            const size_t build=*selected==input_ports[0]?0:1,probe=1-build;
            const auto &probe_domain=domains.domain(ProducerPartition{parents[probe],0,0,output_ports[probe]});
            const auto &build_domain=domains.domain(ProducerPartition{parents[build],0,0,output_ports[build]});
            const auto &maps=*probe_domain.maps;
            trace.build_port=*selected;
            trace.probe_tasks=maps.size();
            if(!maps.empty() && bytes[build]<=UINT64_MAX/maps.size())
                trace.broadcast_replication_bytes=bytes[build]*maps.size();
            trace.broadcast_reason=maps.empty()?"empty-probe":
                maps.size()>=sink.tasks.size()?"no-task-reduction":"replication-budget";
            // Avoid replacing a partitioned Hash Join with strictly more
            // replicated input and no reduction in consumer work units.
            if(!maps.empty() && maps.size()<sink.tasks.size() && bytes[build]<=options.replication_bytes/maps.size()) {
                trace.broadcast_reason="output-schema-changed";
                auto replacement=request;replacement.kind=physical::PhysicalNodeKind::BroadcastJoin;
                auto description=join->description();physical::BroadcastJoinSpec spec{join->parameters(),input_ports[build],input_ports[probe]};
                for(auto &port:description.inputs)port.domain=port.port==spec.build_port?physical::ConsumptionDomain::ReplicatedBuild:physical::ConsumptionDomain::PerPartition;
                replacement.selected_node=std::make_shared<physical::BroadcastJoinNode>(description,spec);replacement.node=description;
                replacement.broadcast=physical::PhysicalBroadcastPorts{spec.build_port,spec.probe_port};
                const auto encoded=context.encode(replacement);
                if(encoded.fragment.output_schema!=sink.native_fragment->output_schema)return {};
                trace.broadcast_reason="input-reference-limit";
                updated.native_fragment=encoded.fragment;updated.checked_computations={encoded.checked};updated.tasks.clear();uint32_t next=0;size_t input_count=0;
                for(const auto &map:maps) {
                    const size_t count=2;
                    if(count>10000 || count>100000-input_count)return {};input_count+=count;
                    PlanTask task;task.id=next++;task.output_ports=sink.tasks.front().output_ports;
                    for(size_t side=0;side<2;++side) {
                        PlanInputPort port{ports[side],{},side==build?PartitionReadKind::Broadcast:PartitionReadKind::MapRange,exchanges[side]};
                        PlanInput input;
                        if(side==probe) {
                            const auto ordinal=static_cast<uint32_t>(&map-maps.data());
                            input.producer=ProducerPartition{parents[side],map,0,output_ports[side]};
                            input.shuffle=SharedShuffleRead{ordinal,ordinal+1,probe_domain.buckets};
                        } else {
                            input.producer=ProducerPartition{parents[side],build_domain.maps->front(),0,output_ports[side]};
                            input.shuffle=SharedShuffleRead{0,static_cast<uint32_t>(build_domain.maps->size()),build_domain.buckets};
                        }
                        append_shared_plan_input(task,port,std::move(input));
                        task.input_ports.push_back(std::move(port));
                    }
                    if(task.inputs.size()>10000)return {};
                    updated.tasks.push_back(std::move(task));
                }
                for(const auto &old:sink.tasks)for(const auto &task:updated.tasks)mapping[old.id].push_back(task.id);
                physical::ChildProperties children;
                for(const auto &port:replacement.selected_node->inputs()) {
                    auto property=context.prepared->properties().at(port.producer);
                    property.ordering.keys.clear();property.proven_alternatives.clear();
                    property.partitioning={};
                    if(port.port==spec.build_port){property.partitioning.kind=physical::PartitioningKind::Replicated;property.partitioning.partitions=1;}
                    children.emplace(port.port,std::move(property));
                }
                for(const auto &required:replacement.selected_node->required_inputs())require(
                    physical::distribution_satisfies(children.at(required.port),required.distribution) &&
                    physical::ordering_satisfies(children.at(required.port).ordering,required.ordering),"runtime Broadcast input requirement changed");
                (void)replacement.selected_node->derive_output_properties(children);
                result.rule=AdaptiveRule::Broadcast;
                trace.broadcast_reason="consumer-rebind-rejected";
                if(!rebind_consumers(plan,result,mapping))return {};
                trace.broadcast_reason="candidate-capacity-limit";
                if(!candidate_fits(result,validated))return {};
                trace.broadcast_reason="candidate";
                return result;
            }
        }
    }
    if(options.skew)trace.skew_reason="ineligible-join";
    if(!options.skew || join->parameters().type!=physical::JoinType::Inner || !region->second.ordinary_join)return {};
    trace.skew_reason="missing-bucket-statistics";
    // Spark uses max(median*factor, threshold), with complete map-block ranges.
    std::map<uint32_t,uint64_t> bucket_sizes[2];uint64_t thresholds[2]{};
    for(size_t side=0;side<2;++side) {
        for (const auto &entry : sources[side]->statistics.port_partitions)
            if (entry.first.first == output_ports[side]) bucket_sizes[side][entry.first.second] = entry.second.stored_bytes;
        std::vector<uint64_t> all;for(const auto &v:bucket_sizes[side])all.push_back(v.second);
        if(all.empty())return {};std::sort(all.begin(),all.end());
        const auto middle=all.size()/2;const auto median=all.size()%2?all[middle]:all[middle-1]+(all[middle]-all[middle-1])/2;
        const auto scaled=options.skew_factor && median>UINT64_MAX/options.skew_factor?UINT64_MAX:median*options.skew_factor;
        thresholds[side]=std::max(options.target_bytes,scaled);
    }
    trace.skew_thresholds=std::array<uint64_t,2>{thresholds[0],thresholds[1]};
    updated.tasks.clear();uint32_t next=0;bool split=false;uint64_t replication=0;size_t input_count=0;
    for(const auto &old:sink.tasks) {
        trace.skew_reason="incompatible-shuffle-input";
        std::vector<std::vector<PlanInput>> groups[2];std::optional<uint32_t> bucket;
        for(size_t side=0;side<2;++side) {
            const auto port=std::find_if(old.input_ports.begin(),old.input_ports.end(),[&](const auto &p){return p.port==ports[side];});
            if(port==old.input_ports.end() || port->kind!=PartitionReadKind::Shuffle || port->inputs.empty())return {};
            uint64_t current=0;PlanTask group;PlanInputPort group_port;
            const auto append = [&](const ProducerPartition &ref) {
                const auto found = sizes.find(identity(ref));
                if (found == sizes.end())
                    require(ref.stage_id == sources[side]->statistics.stage_id &&
                        sources[side]->blocks.is_empty(ref.task_id, ref.port, ref.partition), "missing adaptive block");
                const auto size = found == sizes.end() ? 0 : found->second;
                const bool hot=bucket_sizes[side].at(ref.partition)>thresholds[side];
                if(hot && !group.inputs.empty() && size>options.target_bytes-std::min(current,options.target_bytes)) {
                    groups[side].push_back(std::move(group.inputs));group.inputs.clear();group_port.inputs.clear();current=0;
                }
                append_shared_plan_input(group,group_port,compact_block(ref));current=add(current,size);
            };
            for(auto index:port->inputs) {
                const auto &in=old.inputs.at(index);if(!in.producer)return {};
                if(bucket && *bucket!=in.producer->partition)return {};bucket=in.producer->partition;
                if(in.shuffle) {
                    if(in.shuffle->bucket_end!=*bucket+1)return {};
                    domains.for_each_block(in,append);
                } else append(*in.producer);
            }
            if(!group.inputs.empty())groups[side].push_back(std::move(group.inputs));
        }
        split|=groups[0].size()>1 || groups[1].size()>1;
        const auto left_bytes=bucket_sizes[0].at(*bucket),right_bytes=bucket_sizes[1].at(*bucket);
        trace.skew_reason="replication-budget";
        if(groups[1].size()-1>options.replication_bytes/std::max<uint64_t>(1,left_bytes) ||
           groups[0].size()-1>options.replication_bytes/std::max<uint64_t>(1,right_bytes))return {};
        replication=add(replication,add(left_bytes*(groups[1].size()-1),right_bytes*(groups[0].size()-1)));
        trace.skew_extra_replication_bytes=replication;
        if(replication>options.replication_bytes)return {};
        trace.skew_reason="candidate-capacity-limit";
        for(const auto &a:groups[0])for(const auto &b:groups[1]) {
            const auto count=a.size()+b.size();
            if(count>10000 || count>100000-input_count)return {};input_count+=count;
            PlanTask task;task.id=next++;task.output_ports=old.output_ports;
            for(size_t side=0;side<2;++side) {
                PlanInputPort port{ports[side],{},PartitionReadKind::PartitionPairs,exchanges[side]};
                for(const auto &in:side?b:a)append_shared_plan_input(task,port,in);task.input_ports.push_back(std::move(port));
            }
            mapping[old.id].push_back(task.id);updated.tasks.push_back(std::move(task));
            if(updated.tasks.size()>4096)return {};
        }
    }
    if(!split){trace.skew_reason="no-splittable-bucket";return {};}
    trace.skew_reason="output-schema-changed";
    auto replacement=request;replacement.partition_pairs=true;const auto encoded=context.encode(replacement);
    if(encoded.fragment.output_schema!=sink.native_fragment->output_schema)return {};
    updated.native_fragment=encoded.fragment;updated.checked_computations={encoded.checked};result.rule=AdaptiveRule::Skew;
    trace.skew_reason="consumer-rebind-rejected";
    if(!rebind_consumers(plan,result,mapping))return {};
    trace.skew_reason="candidate-capacity-limit";
    if(!candidate_fits(result,validated))return {};
    trace.skew_reason="candidate";
    return result;
}
} // namespace cspark
