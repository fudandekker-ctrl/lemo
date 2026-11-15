#include "cspark/master/planning.hpp"
#include "cspark/plan/shared_shuffle.hpp"

#include <map>
#include <algorithm>
#include <set>
#include <stdexcept>
#include <limits>
#include <tuple>
#include <functional>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
bool remap_consumer_chain(const ExecutionPlan &plan, AdaptiveResultPlan &result) {
    // Preserve the operator acceptance boundary. Downstream one-to-one
    // row-wise consumers get matching task groups and read each merged output
    // once, instead of duplicating the merged parent's entire result.
    std::map<uint32_t, uint32_t> task_map;
    for (const auto &ids : result.task_groups) for (auto id : ids) task_map.emplace(id, ids.front());
    auto current = result.consumer_stage;
    while (current != plan.result_stage) {
        const PlanStage *child = nullptr;
        for (const auto &candidate : plan.stages) {
            bool reads = false;
            for (const auto &t : candidate.tasks) for (const auto &input : t.inputs)
                reads |= input.producer && input.producer->stage_id == current;
            if (reads) { if (child) return false; child = &candidate; }
        }
        if (!child || !child->exchanges.empty()) return false;
        const bool native_row = child->native_fragment &&
            child->native_fragment->partitioning.scope == NativePartitionScope::RowLocal && child->native_fragment->sources.size() == 1;
        if (!native_row) return false;
        std::map<uint32_t, std::vector<const PlanTask *>> grouped;
        std::set<uint32_t> seen;
        for (const auto &t : child->tasks) {
            if (t.inputs.size() != 1 || !t.inputs[0].producer || t.inputs[0].producer->stage_id != current ||
                t.inputs[0].producer->partition != 0 || t.input_ports.size() != 1 || t.input_ports[0].kind != PartitionReadKind::Narrow ||
                t.output_ports.size() != 1 || t.output_ports[0].layout != OutputLayout::Single ||
                t.output_ports[0].buckets != 1 || t.output_ports[0].partition != 0) return false;
            const auto parent_task = t.inputs[0].producer->task_id;
            if (!task_map.count(parent_task) || !seen.insert(parent_task).second) return false;
            grouped[task_map.at(parent_task)].push_back(&t);
        }
        if (seen.size() != task_map.size()) return false;
        auto &updated = *std::find_if(result.plan.stages.begin(), result.plan.stages.end(), [&](const auto &s) { return s.id == child->id; });
        updated.tasks.clear();
        std::map<uint32_t, uint32_t> next_map;
        for (const auto &entry : grouped) {
            auto t = *entry.second.front();
            t.inputs[0].producer->task_id = entry.first;
            for (const auto *original : entry.second) next_map.emplace(original->id, t.id);
            updated.tasks.push_back(std::move(t));
        }
        task_map = std::move(next_map);
        current = child->id;
        result.revised_stages.push_back(current);
    }
    return true;
}
}
// Spark 4.0.1 CoalesceShufflePartitions + ShufflePartitionsUtil: divide the
// parallelism budget by independent-group size, then bound each target by the
// advisory and minimum sizes. Integer arithmetic also handles uint64 limits.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism) {
    require(parallelism > 0, "zero coalesce parallelism");
    unsigned __int128 total = 0;
    for (auto size : group_bytes) total += size;
    std::vector<uint32_t> budgets;
    for (auto size : group_bytes) {
        const auto share = total ? (static_cast<unsigned __int128>(size) * parallelism + total / 2) / total : parallelism;
        budgets.push_back(static_cast<uint32_t>(std::max<uint64_t>(1, static_cast<uint64_t>(share))));
    }
    return budgets;
}

std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism) {
    require(advisory_bytes > 0 && minimum_bytes > 0 && parallelism > 0,
        "invalid parallelism-first coalesce policy");
    const auto budgets = coalesce_group_parallelism(group_bytes,parallelism);
    std::vector<uint64_t> targets;
    for (size_t index = 0; index < group_bytes.size(); ++index) {
        const auto size = group_bytes[index];
        const auto partitions = budgets[index];
        const auto per_task = size / partitions + (size % partitions != 0);
        targets.push_back(std::max(minimum_bytes, std::min(advisory_bytes, per_task)));
    }
    return targets;
}

// Spark 4.0.1 ShufflePartitionsUtil.coalescePartitions (without skew).
// Keep empty physical Parquet blocks in the adjacent interval: their headers
// and complete selected-output coverage are part of cspark's read contract.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes) {
    require(target_bytes > 0 && minimum_bytes <= target_bytes, "invalid coalesce size policy");
    if (sizes.empty()) return {};
    std::vector<uint32_t> boundaries{0};
    uint64_t current = 0, previous = 0;
    const auto add = [](uint64_t a, uint64_t b) {
        require(b <= UINT64_MAX - a, "coalesce statistics overflow"); return a + b;
    };
    for (uint32_t i = 0; i < sizes.size(); ++i) {
        const auto next = sizes[i];
        if (i > boundaries.back() && (next > target_bytes || current > target_bytes - next)) {
            if (current < minimum_bytes) {
                if (previous > 0 && previous < next) {
                    boundaries.back() = i; previous = add(previous, current); current = next;
                } else current = add(current, next);
            } else {
                boundaries.push_back(i); previous = current; current = next;
            }
        } else current = add(current, next);
    }
    if (boundaries.size() > 1 && current < minimum_bytes) boundaries.pop_back();
    boundaries.push_back(static_cast<uint32_t>(sizes.size()));
    return boundaries;
}

std::optional<AdaptiveResultPlan> coalesce_shuffle_reads(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, const Materialization *secondary, uint64_t target_bytes, std::string *reason, const ValidatedAdaptivePlan *validated, uint32_t parallelism, uint64_t minimum_bytes) {
    if(validated)require(validated->matches(plan,producer.statistics.query_id),"adaptive input differs from validated state");
    else validate_plan(plan);
    auto skip = [&](const char *value) -> std::optional<AdaptiveResultPlan> { if (reason) *reason = value; return {}; };
    require(target_bytes > 0,"zero adaptive target size");
    const auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    require(sink != plan.stages.end(),"unknown adaptive consumer");
    if (sink->shuffle_reads.empty()) return skip("no-declared-read-groups");
    using Block = std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
    std::map<Block,uint64_t> sizes;
    std::set<uint32_t> sources;
    for (const auto *source : {&producer,secondary}) if (source) {
        require(source->generation > 0,"unversioned materialization");
        require(source->statistics.query_id == producer.statistics.query_id &&
            source->statistics.plan_sha256 == producer.statistics.plan_sha256,"mixed adaptive source snapshots");
        const auto parent = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == source->statistics.stage_id;});
        require(parent != plan.stages.end() && sources.insert(parent->id).second,"duplicate/foreign adaptive source");
        std::map<uint32_t,ResultManifest> manifests;
        for (const auto &block : source->blocks) {
            const auto &identity = block.producer;
            require(identity.stage_id == parent->id,"foreign adaptive block");
            auto manifest = manifests.emplace(identity.task_id,ResultManifest{identity,{}});
            require(manifest.first->second.identity == identity,"mixed adaptive producer attempts");
            manifest.first->second.outputs.push_back(block.output);
            require(sizes.emplace(Block{parent->id,identity.task_id,block.output.port,block.output.partition},block.output.bytes).second,
                "duplicate adaptive block");
        }
        std::vector<ResultManifest> selected; for (const auto &entry : manifests) selected.push_back(entry.second);
        const auto checked = summarize_stage(plan,source->statistics.query_id,source->statistics.plan_sha256,parent->id,selected,validated);
        require(checked.selected == source->statistics.selected && encode_stage_statistics(checked) == encode_stage_statistics(source->statistics),
            "adaptive statistics differ from complete selected blocks");
    }
    const PlanShuffleDomains domains(plan);
    std::map<uint32_t,const StageStatistics *> statistics;
    statistics.emplace(producer.statistics.stage_id,&producer.statistics);
    if (secondary) statistics.emplace(secondary->statistics.stage_id,&secondary->statistics);
    std::map<std::pair<uint32_t,uint32_t>,std::vector<uint64_t>> prefixes;
    const auto read_bytes = [&](const PlanInput &input) {
        uint64_t bytes = 0;
        const auto add_bytes = [&](uint64_t value) {require(value<=UINT64_MAX-bytes,"adaptive byte count overflow");bytes+=value;};
        const auto &ref = *input.producer;
        if (!input.shuffle) {add_bytes(sizes.at(Block{ref.stage_id,ref.task_id,ref.port,ref.partition}));return bytes;}
        const auto &domain = domains.check(input); const auto &read = *input.shuffle;
        if (!read.map_begin && read.map_end == domain.maps->size()) {
            const auto key = std::make_pair(ref.stage_id,ref.port);
            auto found = prefixes.find(key);
            if (found == prefixes.end()) {
                std::vector<uint64_t> prefix{0};
                const auto &stats = *statistics.at(ref.stage_id);
                for (uint32_t bucket=0;bucket<domain.buckets;++bucket) {
                    const auto value=stats.port_partitions.at({ref.port,bucket}).stored_bytes;
                    require(value<=UINT64_MAX-prefix.back(),"adaptive bucket prefix overflow");prefix.push_back(prefix.back()+value);
                }
                found=prefixes.emplace(key,std::move(prefix)).first;
            }
            return found->second.at(read.bucket_end)-found->second.at(ref.partition);
        }
        domains.for_each_block(input,[&](const auto &block) {add_bytes(sizes.at(Block{block.stage_id,block.task_id,block.port,block.partition}));});
        return bytes;
    };
    AdaptiveResultPlan result{plan,producer.statistics.stage_id,producer.generation,producer.statistics.query_id,
        producer.statistics.plan_sha256,producer.statistics.selected,{}};
    result.target_bytes = target_bytes; result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    if (secondary) result.secondary_source = AdaptiveSourceBinding{secondary->statistics.stage_id,secondary->generation,secondary->statistics.selected};
    auto &updated = *std::find_if(result.plan.stages.begin(),result.plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    std::map<uint32_t,const PlanTask *> originals;
    for (const auto &task : sink->tasks) originals.emplace(task.id,&task);
    std::map<uint32_t,std::vector<uint32_t>> merges;
    std::set<uint32_t> removed;
    bool changed = false;
    struct ReadSizes { size_t index; std::vector<uint64_t> bytes; };
    std::vector<ReadSizes> groups;
    std::vector<uint64_t> group_bytes;
    for (size_t index = 0; index < updated.shuffle_reads.size(); ++index) {
        const auto &read = updated.shuffle_reads[index];
        if (read.revision || read.tasks.size() < 2) continue;
        bool applicable = true, uses_primary = false;
        std::vector<uint64_t> bytes;
        for (auto id : read.tasks) {
            const auto &task = *originals.at(id); uint64_t size = 0;
            for (const auto &input : read.inputs) {
                const auto port = std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port == input.port;});
                require(port != task.input_ports.end(),"declared Shuffle input missing");
                for (auto index : port->inputs) {
                    const auto &ref = *task.inputs.at(index).producer;
                    uses_primary |= ref.stage_id == producer.statistics.stage_id;
                    if (!sources.count(ref.stage_id)) { applicable = false; break; }
                    const auto bytes = read_bytes(task.inputs.at(index));
                    require(bytes <= UINT64_MAX-size,"missing/oversized adaptive input"); size += bytes;
                }
            }
            bytes.push_back(size);
        }
        if (!applicable || !uses_primary) continue;
        uint64_t total = 0;
        for (auto size : bytes) {
            require(size <= UINT64_MAX - total, "coalesce group statistics overflow");
            total += size;
        }
        group_bytes.push_back(total);
        groups.push_back({index, std::move(bytes)});
    }
    const auto targets = coalesce_shuffle_targets(group_bytes,target_bytes,minimum_bytes,parallelism);
    for (size_t index = 0; index < groups.size(); ++index) {
        auto &read = updated.shuffle_reads[groups[index].index];
        const auto splits = coalesce_shuffle_boundaries(groups[index].bytes,targets[index],minimum_bytes);
        if (splits.size() == read.tasks.size()+1) continue;
        const auto old_tasks = read.tasks, old_boundaries = read.boundaries;
        read.tasks.clear(); read.boundaries.clear(); read.boundaries.push_back(0); read.revision = 1;
        for (size_t i = 0; i+1 < splits.size(); ++i) {
            const auto first = old_tasks.at(splits[i]); auto &members = merges[first];
            for (uint32_t j = splits[i]; j < splits[i+1]; ++j) {
                members.push_back(old_tasks[j]); if (j != splits[i]) removed.insert(old_tasks[j]);
            }
            read.tasks.push_back(first); read.boundaries.push_back(old_boundaries.at(splits[i+1]));
        }
        changed = true;
    }
    if (!changed) return skip("no-reduction-or-missing-compatible-source");
    updated.tasks.clear();
    for (const auto &original : sink->tasks) {
        if (removed.count(original.id)) continue;
        auto member = merges.find(original.id);
        const auto ids = member == merges.end() ? std::vector<uint32_t>{original.id} : member->second;
        PlanTask task = original; task.inputs.clear();
        for (auto &port : task.input_ports) {
            port.inputs.clear(); std::set<Block> unique;
            for (auto id : ids) {
                const auto &other = *originals.at(id);
                require(other.native_variant == task.native_variant,"merged different computations");
                const auto input = std::find_if(other.input_ports.begin(),other.input_ports.end(),[&](const auto &p){return p.port == port.port;});
                require(input != other.input_ports.end(),"incompatible merged input ports");
                for (auto index : input->inputs) {
                    const auto &value = other.inputs.at(index); require(value.producer.has_value(),"coalesce requires immutable producer blocks");
                    const auto &ref = *value.producer;
                    if (!value.shuffle && !unique.emplace(ref.stage_id,ref.task_id,ref.port,ref.partition).second) continue;
                    append_shared_plan_input(task,port,value);
                }
            }
        }
        if (task.inputs.size() > 10000) return skip("input-binding-budget");
        updated.tasks.push_back(std::move(task)); result.task_groups.push_back(ids);
    }
    if (sink->exchanges.empty()) {
        if (!remap_consumer_chain(plan,result)) return skip("unproved-narrow-consumer-domain");
    } else {
        // The writer keeps its immutable Hash modulus/layout. Consumers read
        // each surviving map task's bucket once, even if several old tasks merged.
        std::map<uint32_t,uint32_t> mapping;
        for (const auto &ids : result.task_groups) for (auto id : ids) mapping.emplace(id,ids.front());
        for (auto &child : result.plan.stages) if (child.id != stage_id) {
            bool revised = false;
            for (auto &task : child.tasks) {
                const auto old = task.inputs; std::vector<PlanInput> inputs;
                for (auto &port : task.input_ports) {
                    const auto indices = port.inputs; port.inputs.clear(); std::set<Block> unique;
                    for (auto index : indices) {
                        auto input = old.at(index);
                        if (input.producer && input.producer->stage_id == stage_id) {
                            if (port.kind == PartitionReadKind::Narrow) return skip("unproved-narrow-output-exchange-consumer");
                            const auto exchange = std::find_if(sink->exchanges.begin(),sink->exchanges.end(),[&](const auto &e){return e.id == port.exchange && e.port == input.producer->port;});
                            if (exchange == sink->exchanges.end()) return skip("consumer-exchange-identity-mismatch");
                            if (input.shuffle) {
                                if (input.shuffle->map_begin || input.shuffle->map_end != sink->tasks.size()) return skip("unproved-shared-map-subdomain-rebinding");
                                input.shuffle->map_end = updated.tasks.size();
                            }
                            input.producer->task_id = mapping.at(input.producer->task_id); revised = true;
                        }
                        if (input.producer && !input.shuffle) {
                            const auto &ref = *input.producer;
                            if (!unique.emplace(ref.stage_id,ref.task_id,ref.port,ref.partition).second) continue;
                        }
                        port.inputs.push_back(static_cast<uint32_t>(inputs.size())); inputs.push_back(std::move(input));
                    }
                }
                task.inputs = std::move(inputs);
            }
            if (revised) result.revised_stages.push_back(child.id);
        }
    }
    if (validated) result.snapshot = make_plan_snapshot(std::move(result.plan),result.query_id,validated->snapshot());
    else validate_plan(result.plan);
    if (reason) *reason = "selected-read-groups";
    return result;
}

std::optional<AdaptiveResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, uint64_t target_bytes, const ValidatedAdaptivePlan *validated, uint32_t parallelism, uint64_t minimum_bytes) {
    const auto general = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    if (general != plan.stages.end() && !general->shuffle_reads.empty()) return coalesce_shuffle_reads(plan,stage_id,producer,nullptr,target_bytes,nullptr,validated,parallelism,minimum_bytes);
    if(validated)require(validated->matches(plan,producer.statistics.query_id),"adaptive input differs from validated state");
    else validate_plan(plan);
    for (const auto &stage : plan.stages) if (stage.table_output) return {};
    // Producers and unrelated branches remain unchanged. Only stages whose
    // task domains are merged must use the proven common fragment.
    require(target_bytes > 0, "zero adaptive target size");
    require(producer.generation > 0, "unversioned materialization");
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == stage_id; });
    require(sink != plan.stages.end(), "unknown adaptive consumer stage");
    if (sink->tasks.size() < 2 || !sink->exchanges.empty()) return {};
    if (!sink->physical_read || sink->physical_read->revision) return {};
    const auto &first = sink->tasks.front();
    if (first.input_ports.size() != 1 || (first.input_ports[0].kind != PartitionReadKind::Shuffle && first.input_ports[0].kind != PartitionReadKind::Narrow) ||
        first.output_ports.size() != 1 || first.output_ports[0].layout != OutputLayout::Single ||
        first.output_ports[0].buckets != 1 || first.output_ports[0].partition != 0) return {};
    const auto parent = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) {
        return s.id == producer.statistics.stage_id;
    });
    require(parent != plan.stages.end(), "foreign adaptive materialization");
    const auto exchange = std::find_if(parent->exchanges.begin(), parent->exchanges.end(), [&](const auto &e) {
        return e.id == first.input_ports[0].exchange && e.kind == ExchangeKind::Hash;
    });
    const bool shuffled = first.input_ports[0].kind == PartitionReadKind::Shuffle;
    if (shuffled && exchange == parent->exchanges.end()) return {};
    if (first.inputs.empty() || !first.inputs[0].producer) return {};
    const auto source_port = shuffled ? exchange->port : first.inputs[0].producer->port;
    std::map<uint32_t, ResultManifest> manifests;
    using Block = std::tuple<uint32_t, uint32_t, uint32_t>;
    std::map<Block, uint64_t> sizes;
    for (const auto &block : producer.blocks) {
        const auto &identity = block.producer;
        auto inserted = manifests.emplace(identity.task_id, ResultManifest{identity, {}});
        require(inserted.first->second.identity == identity, "mixed adaptive producer attempts");
        inserted.first->second.outputs.push_back(block.output);
        require(sizes.emplace(Block{identity.task_id, block.output.port, block.output.partition}, block.output.bytes).second,
            "duplicate adaptive block");
    }
    std::vector<ResultManifest> selected;
    for (const auto &entry : manifests) selected.push_back(entry.second);
    const auto checked = summarize_stage(plan, producer.statistics.query_id, producer.statistics.plan_sha256, parent->id, selected,validated);
    require(checked.selected == producer.statistics.selected &&
        encode_stage_statistics(checked) == encode_stage_statistics(producer.statistics), "adaptive statistics differ from complete blocks");
    AdaptiveResultPlan result{plan, parent->id, producer.generation, checked.query_id, checked.plan_sha256, checked.selected, {}};
    result.target_bytes = target_bytes;
    result.consumer_stage = stage_id;
    result.revised_stages.push_back(stage_id);
    auto &tasks = std::find_if(result.plan.stages.begin(), result.plan.stages.end(), [&](const auto &s) { return s.id == sink->id; })->tasks;
    std::set<uint32_t> physical_splits;
    {
        std::vector<uint64_t> partition_bytes;
        for (const auto &original : sink->tasks) {
            uint64_t size = 0;
            for (const auto &input : original.inputs) {
                if (!input.producer || input.producer->stage_id != parent->id || input.producer->port != source_port) return {};
                const auto &ref = *input.producer;
                if (input.shuffle) {
                    require(!input.shuffle->map_begin && input.shuffle->map_end == parent->tasks.size(),"partial shared map domain cannot be coalesced as a full bucket");
                    for (auto bucket=ref.partition;bucket<input.shuffle->bucket_end;++bucket) {
                        const auto bytes=producer.statistics.port_partitions.at({ref.port,bucket}).stored_bytes;
                        require(bytes<=UINT64_MAX-size,"adaptive byte count overflow");size+=bytes;
                    }
                } else {
                    const auto found = sizes.find(Block{ref.task_id, ref.port, ref.partition});
                    require(found != sizes.end() && found->second <= UINT64_MAX - size, "missing or oversized adaptive input");size += found->second;
                }
            }
            partition_bytes.push_back(size);
        }
        uint64_t total = 0;
        for (auto size : partition_bytes) {
            require(size <= UINT64_MAX - total, "coalesce group statistics overflow");
            total += size;
        }
        const auto target = coalesce_shuffle_targets({total},target_bytes,minimum_bytes,parallelism).front();
        const auto boundaries = coalesce_shuffle_boundaries(partition_bytes, target, minimum_bytes);
        physical_splits.insert(boundaries.begin(), boundaries.end());
        // Select the physical read revision before expanding its Task domain.
        auto &read = *std::find_if(result.plan.stages.begin(), result.plan.stages.end(),
            [&](const auto &s) { return s.id == sink->id; })->physical_read;
        ++read.revision; read.boundaries = boundaries;
    }
    tasks.clear();
    PlanTask task;
    std::vector<uint32_t> group;
    const auto flush = [&] {
        if (group.empty()) return;
        tasks.push_back(std::move(task)); result.task_groups.push_back(std::move(group));
        group.clear();
    };
    for (const auto &original : sink->tasks) {
        if (original.input_ports.size() != 1 || original.input_ports[0].kind != first.input_ports[0].kind ||
            original.input_ports[0].exchange != first.input_ports[0].exchange || original.input_ports[0].port != first.input_ports[0].port ||
            original.output_ports.size() != 1 || original.output_ports[0].layout != OutputLayout::Single ||
            original.output_ports[0].buckets != 1 || original.output_ports[0].partition != 0 ||
            original.output_ports[0].port != first.output_ports[0].port) return {};
        if (task.inputs.size() + original.inputs.size() > 10000 && !physical_splits.count(original.id)) return {};
        if (!group.empty() && physical_splits.count(original.id)) flush();
        if (group.empty()) {
            task = original; task.inputs.clear(); task.input_ports[0].inputs.clear();
        }
        for (const auto &input : original.inputs) {
            append_shared_plan_input(task,task.input_ports[0],input);
        }
        group.push_back(original.id);
    }
    flush();
    if (tasks.size() == sink->tasks.size()) return {};
    if (!remap_consumer_chain(plan, result)) return {};
    if (validated) result.snapshot = make_plan_snapshot(std::move(result.plan),result.query_id,validated->snapshot());
    else validate_plan(result.plan);
    return result;
}
std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options,
    AdaptiveDecisionDiagnostic *diagnostic, const ValidatedAdaptivePlan *validated) {
    AdaptiveDecisionDiagnostic local; auto &trace = diagnostic ? *diagnostic : local;
    trace.stage = stage; trace.paired = right; trace.coalesce_reason.clear();
    trace.coalesce = options.coalesce ? AdaptiveCandidateResult::NotReached : AdaptiveCandidateResult::Disabled;
    if (!options.coalesce) return {};
    const auto consumer = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == stage; });
    auto decision = consumer != plan.stages.end() && !consumer->shuffle_reads.empty() ?
        coalesce_shuffle_reads(plan, stage, left, right, options.target_bytes, &trace.coalesce_reason,validated,options.coalesce_parallelism,options.coalesce_min_bytes) :
        right ? std::nullopt : coalesce_stage_partitions(plan, stage, left,options.target_bytes,validated,options.coalesce_parallelism,options.coalesce_min_bytes);
    trace.coalesce = decision ? AdaptiveCandidateResult::Selected : AdaptiveCandidateResult::NoCandidate;
    if(trace.coalesce_reason.empty())
        trace.coalesce_reason=decision?"candidate":"no-compatible-reduction";
    return decision;
}
} // namespace cspark
