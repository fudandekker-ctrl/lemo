#include "lemo/master/adaptive_planning.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/plan/comparison.hpp"

#include <map>
#include <algorithm>
#include <set>
#include <stdexcept>
#include <limits>
#include <tuple>
#include <functional>

namespace lemo {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
bool assemble_coalesced_tasks(const PlanStage &sink, PlanStage &updated,
        const std::map<uint32_t,std::vector<uint32_t>> &merges, const std::set<uint32_t> &removed,
        std::vector<std::vector<uint32_t>> &task_groups) {
    using Block = std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>;
    std::map<uint32_t,const PlanTask *> originals;
    for (const auto &task : sink.tasks) originals.emplace(task.id,&task);
    updated.tasks.clear();
    for (const auto &original : sink.tasks) {
        if (removed.count(original.id)) continue;
        auto member = merges.find(original.id);
        const auto ids = member == merges.end() ? std::vector<uint32_t>{original.id} : member->second;
        if (ids.size()==1) {
            updated.tasks.push_back(original); task_groups.push_back(ids); continue;
        }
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
        if (task.inputs.size() > 10000) return false;
        updated.tasks.push_back(std::move(task)); task_groups.push_back(ids);
    }
    return true;
}
// The Region envelope deliberately carries no leaf partition contract. Inspect
// its checked computation instead of treating that envelope as a global Task.
// Only one external iterator feeding RowLocal computations inherits the
// parent's revised partition domain; fixed source recipes cannot be regrouped.
bool source_row_local_computation(const PlanStage &stage, uint32_t variant) {
    const auto &fragment=variant?stage.native_variants.at(variant-1):*stage.native_fragment;
    if(fragment.sources.size()!=1)return false;
    if(!is_native_region(fragment))return fragment.partitioning.scope==NativePartitionScope::RowLocal;
    const auto checked=checked_stage_computation(stage,variant);
    const auto &region=checked->region();
    if(!region || region->nodes.empty())return false;
    for(size_t i=0;i<region->nodes.size();++i) {
        const auto &node=region->nodes[i];
        if(node.partition_id || node.computation_identity ||
            node.fragment.partitioning.scope!=NativePartitionScope::RowLocal || node.fragment.sources.size()!=1 ||
            node.inputs.size()!=1)return false;
        const auto &input=node.inputs.front();
        if(input.port!=node.fragment.sources.front().port || input.read_group || !input.nodes.empty())return false;
        if(input.node ? (input.node>i || input.external) : (input.external!=fragment.sources.front().port))return false;
    }
    return true;
}
// Rebind the actual Task domain through a source-selected Narrow DAG. This
// consumes no statistics and never schedules a replacement producer. Wide
// descendants retain their existing complete shared mapper-range contract.
bool rebind_source_task_domain(ExecutionPlan &plan, const std::vector<uint32_t> &topology,
        const PlanStage &original, const std::vector<std::vector<uint32_t>> &groups,
        std::set<uint32_t> &altered, std::string &reason) {
    struct Domain {
        std::map<uint32_t,uint32_t> mapping;
        std::map<uint32_t,const PlanTask *> previous;
        std::vector<uint32_t> maps;
    };
    const auto fail=[&](const char *why) { reason=why;return false; };
    std::map<uint32_t,Domain> changed;
    const auto retain=[&](const PlanStage &before, const PlanStage &after,
            const std::map<uint32_t,uint32_t> &mapping) {
        auto &domain=changed[before.id];domain.mapping=mapping;
        for(const auto &task:before.tasks)domain.previous.emplace(task.id,&task);
        for(const auto &task:after.tasks)domain.maps.push_back(task.id);
        std::sort(domain.maps.begin(),domain.maps.end());
    };
    const auto root=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==original.id;});
    require(root!=plan.stages.end(),"source Task-domain root disappeared");
    std::map<uint32_t,uint32_t> initial;
    for(const auto &members:groups)for(auto id:members)initial.emplace(id,members.front());
    retain(original,*root,initial);
    // Copies own the pre-revision Task coordinates until all descendant
    // domains have been rebound. No pointer refers to a mutated Task vector.
    std::map<uint32_t,PlanStage> previous_stages;
    for(auto id:topology) {
        if(id==original.id)continue;
        auto found=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==id;});
        require(found!=plan.stages.end(),"source Task-domain descendant disappeared");
        auto &child=*found;
        bool affected=false,narrow=false;
        uint32_t parent_id=0;
        for(const auto &task:child.tasks)for(const auto &port:task.input_ports)for(auto index:port.inputs) {
            const auto &input=task.inputs.at(index);
            if(!input.producer || !changed.count(input.producer->stage_id))continue;
            affected=true;
            if(port.kind==PartitionReadKind::Narrow) {
                if(narrow && parent_id!=input.producer->stage_id)return fail("source-Narrow-inputs-have-different-parent-domains");
                narrow=true;parent_id=input.producer->stage_id;
            }
        }
        if(!affected)continue;
        altered.insert(id);
        if(narrow) {
            auto before=previous_stages.emplace(id,child).first;
            const auto &parent=changed.at(parent_id);
            std::map<uint32_t,std::vector<const PlanTask *>> members;
            std::map<uint32_t,bool> row_local;
            std::set<uint32_t> seen;
            std::optional<uint32_t> source_port;
            for(const auto &task:before->second.tasks) {
                auto qualified=row_local.find(task.native_variant);
                if(qualified==row_local.end())qualified=row_local.emplace(task.native_variant,
                    source_row_local_computation(before->second,task.native_variant)).first;
                if(!qualified->second ||
                    task.inputs.size()!=1 || task.input_ports.size()!=1 || task.input_ports[0].inputs!=std::vector<uint32_t>{0} ||
                    task.input_ports[0].kind!=PartitionReadKind::Narrow || task.input_ports[0].exchange || task.input_ports[0].read_group)
                    return fail("source-Narrow-consumer-needs-a-certified-row-local-domain");
                const auto &input=task.inputs[0];
                if(!input.producer || input.producer->stage_id!=parent_id || input.producer->partition ||
                    input.shuffle || input.range || input.empty || !input.uri.empty())
                    return fail("source-Narrow-consumer-has-a-nonidentity-input");
                if(source_port && *source_port!=input.producer->port)
                    return fail("source-Narrow-consumer-mixes-parent-output-ports");
                source_port=input.producer->port;
                const auto source=parent.previous.find(input.producer->task_id);
                if(source==parent.previous.end() || !seen.insert(source->first).second)
                    return fail("source-Narrow-consumer-repeats-or-loses-a-parent-Task");
                const auto output=std::find_if(source->second->output_ports.begin(),source->second->output_ports.end(),
                    [&](const auto &port){return port.port==input.producer->port;});
                if(output==source->second->output_ports.end() || output->layout!=OutputLayout::Single || output->buckets!=1 || output->partition)
                    return fail("source-Narrow-parent-is-not-one-complete-output");
                const auto owner=parent.mapping.find(source->first);
                if(owner==parent.mapping.end()) {
                    if(!parent.maps.empty())return fail("source-Narrow-consumer-has-an-unmapped-parent-Task");
                    continue; // A genuine zero-partition parent has no child Tasks.
                }
                members[owner->second].push_back(&task);
            }
            if(seen.size()!=parent.previous.size())return fail("source-Narrow-consumer-does-not-cover-its-parent-domain");
            std::map<uint32_t,uint32_t> mapping;
            std::map<uint32_t,PlanTask> replacements;
            for(const auto &entry:members) {
                const auto anchor=std::find_if(entry.second.begin(),entry.second.end(),[&](const auto *task) {
                    return task->inputs[0].producer->task_id==entry.first;
                });
                if(anchor==entry.second.end())return fail("source-Narrow-group-lost-its-retained-parent-anchor");
                auto task=**anchor;
                for(const auto *member:entry.second) {
                    if(member->native_variant!=task.native_variant ||
                        !plan_comparison_detail::Comparison::sequence(member->output_ports,task.output_ports))
                        return fail("source-Narrow-group-changes-computation-or-output-contract");
                    mapping.emplace(member->id,task.id);
                }
                task.inputs[0].producer->task_id=entry.first;
                replacements.emplace(task.id,std::move(task));
            }
            child.tasks.clear();
            for(const auto &task:before->second.tasks)if(auto selected=replacements.find(task.id);selected!=replacements.end())
                child.tasks.push_back(std::move(selected->second));
            retain(before->second,child,mapping);
            continue;
        }
        for(auto &task:child.tasks) {
            const auto inputs=task.inputs;task.inputs.clear();
            for(auto &port:task.input_ports) {
                const auto slots=port.inputs;port.inputs.clear();
                std::set<std::tuple<uint32_t,uint32_t,uint32_t,uint32_t>> unique;
                for(auto slot:slots) {
                    auto input=inputs.at(slot);
                    const auto parent=input.producer?changed.find(input.producer->stage_id):changed.end();
                    if(parent!=changed.end()) {
                        const auto &domain=parent->second;
                        if(input.shuffle) {
                            if(input.shuffle->map_begin || input.shuffle->map_end!=domain.previous.size())
                                return fail("source-replay-needs-partial-map-consumer-lowering");
                            input.shuffle->map_end=uint32_t(domain.maps.size());
                            input.producer->task_id=domain.maps.empty()?0:domain.maps.front();
                        } else {
                            const auto owner=domain.mapping.find(input.producer->task_id);
                            if(owner==domain.mapping.end())return fail("source-replay-needs-empty-explicit-map-lowering");
                            input.producer->task_id=owner->second;
                            const auto &ref=*input.producer;
                            if(!unique.emplace(ref.stage_id,ref.task_id,ref.port,ref.partition).second)continue;
                        }
                        append_shared_plan_input(task,port,input);
                    } else {port.inputs.push_back(uint32_t(task.inputs.size()));task.inputs.push_back(std::move(input));}
                }
            }
        }
    }
    return true;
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
std::shared_ptr<const ExecutionPlanSnapshot> replay_source_shuffle_read_boundaries(
        std::shared_ptr<const ExecutionPlanSnapshot> base, const std::vector<SourceShuffleReadBoundaries> &requests,
        std::shared_ptr<const ExecutionPlanValidation> &definition, std::string *reason) {
    require(bool(base),"source read replay requires its actual baseline");
    require(execution_plan_matches_validation(base->plan(),definition),"source read replay lost its baseline validation");
    const auto skip = [&](const char *why) -> std::shared_ptr<const ExecutionPlanSnapshot> {
        if (reason) *reason = why;
        return {};
    };
    std::map<uint32_t,std::map<uint32_t,const SourceShuffleReadBoundaries *>> selected;
    for (const auto &request : requests) if (!selected[request.stage].emplace(request.group,&request).second)
        return skip("duplicate-source-read-group");
    auto plan = base->plan();
    bool changed = false;
    std::set<uint32_t> altered;
    for (auto stage_id : base->topological_order()) {
        const auto requested = selected.find(stage_id);
        if (requested == selected.end()) continue;
        auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage) { return stage.id == stage_id; });
        require(sink != plan.stages.end(),"source replay Stage missing");
        const auto original = *sink;
        const auto analysis = analyze_physical_shuffle_reads(plan,original);
        std::map<uint32_t,const PhysicalShuffleReadGroup *> groups;
        for (const auto &group : analysis.groups) groups.emplace(group.id,&group);
        std::map<uint32_t,std::vector<uint32_t>> merges;
        std::set<uint32_t> removed;
        std::map<uint32_t,std::vector<PhysicalShuffleReadInput>> empty_tasks;
        bool revised = false;
        for (const auto &entry : requested->second) {
            const auto found = groups.find(entry.first);
            if (found == groups.end()) return skip("uncertified-source-read-group");
            const auto &group = *found->second;
            const auto &boundaries = entry.second->boundaries;
            if (boundaries == group.boundaries) continue;
            if (group.revision) return skip("source-replay-requires-original-reducer-domain");
            const bool empty_domain = boundaries.empty();
            const bool empty_read = boundaries == std::vector<uint32_t>{0,0};
            if (empty_domain || empty_read) {
                if (group.tasks.empty()) return skip("empty-source-group-has-no-template");
                const auto task = std::find_if(original.tasks.begin(),original.tasks.end(),[&](const auto &value) {
                    return value.id == group.tasks.front();
                });
                require(task != original.tasks.end(),"source replay group lost its Task");
                for (const auto &read : group.inputs) {
                    const auto port = std::find_if(task->input_ports.begin(),task->input_ports.end(),[&](const auto &value) {
                        return value.port == read.port;
                    });
                    require(port != task->input_ports.end() && !port->inputs.empty(),"source empty read lost its input");
                    const auto &input = task->inputs.at(port->inputs.front());
                    if (!input.producer) return skip("source-empty-read-has-no-producer");
                    const auto producer = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value) {
                        return value.id == input.producer->stage_id;
                    });
                    if (producer == plan.stages.end() || !producer->tasks.empty()) return skip("source-empty-read-has-real-mappers");
                }
                for (auto id : group.tasks) if (empty_domain || id != group.tasks.front()) removed.insert(id);
                if (empty_read) {
                    merges.emplace(group.tasks.front(),group.tasks);
                    empty_tasks.emplace(group.tasks.front(),group.inputs);
                }
            } else {
                if (boundaries.size()<2 || boundaries.front()!=0 || boundaries.back()!=group.buckets ||
                    std::adjacent_find(boundaries.begin(),boundaries.end(),std::greater_equal<uint32_t>())!=boundaries.end())
                    return skip("source-boundaries-do-not-cover-original-reducers");
                for (size_t i=0;i+1<boundaries.size();++i) {
                    const auto first = std::lower_bound(group.boundaries.begin(),group.boundaries.end(),boundaries[i]);
                    const auto end = std::lower_bound(group.boundaries.begin(),group.boundaries.end(),boundaries[i+1]);
                    if (first==group.boundaries.end() || end==group.boundaries.end() || *first!=boundaries[i] || *end!=boundaries[i+1])
                        return skip("source-boundary-splits-an-existing-read-Task");
                    const auto begin_index = size_t(first-group.boundaries.begin()), end_index = size_t(end-group.boundaries.begin());
                    if (begin_index>=end_index || end_index>group.tasks.size()) return skip("source-boundary-has-no-complete-Task-domain");
                    const auto anchor = group.tasks.at(begin_index);
                    auto &members = merges[anchor];
                    for (size_t j=begin_index;j<end_index;++j) {
                        members.push_back(group.tasks[j]); if (j!=begin_index) removed.insert(group.tasks[j]);
                    }
                }
            }
            revised = true;
        }
        if (!revised) continue;
        altered.insert(stage_id);
        std::vector<std::vector<uint32_t>> task_groups;
        if (!assemble_coalesced_tasks(original,*sink,merges,removed,task_groups)) return skip("source-read-input-budget");
        for (auto &task : sink->tasks) if (const auto empty=empty_tasks.find(task.id);empty!=empty_tasks.end()) {
            const auto inputs = task.inputs; task.inputs.clear();
            for (auto &port : task.input_ports) {
                const auto slots = port.inputs; port.inputs.clear();
                const bool zero = std::any_of(empty->second.begin(),empty->second.end(),[&](const auto &read) { return read.port==port.port; });
                if (zero) {
                    PlanInput input; input.empty = true;
                    port.inputs.push_back(uint32_t(task.inputs.size())); task.inputs.push_back(std::move(input));
                    port.kind = PartitionReadKind::Source; port.exchange = 0; port.read_group.reset();
                } else for (auto slot : slots) {
                    port.inputs.push_back(uint32_t(task.inputs.size())); task.inputs.push_back(inputs.at(slot));
                }
            }
        }
        std::string refusal;
        if(!rebind_source_task_domain(plan,base->topological_order(),original,task_groups,altered,refusal)) {
            if(reason)*reason=std::move(refusal);
            return {};
        }
        changed = true;
    }
    for (const auto &entry : selected) if (std::none_of(plan.stages.begin(),plan.stages.end(),[&](const auto &stage) { return stage.id==entry.first; }))
        return skip("source-replay-has-a-foreign-Stage");
    if (!changed) { if (reason) *reason = "source-read-layout-unchanged"; return base; }
    for (auto &stage : plan.stages) if (altered.count(stage.id) && (!stage.shuffle_reads.empty() || selected.count(stage.id)))
        stage.shuffle_reads = analyze_physical_shuffle_reads(plan,stage).groups;
    if (reason) *reason = "source-read-layout-replayed";
    std::shared_ptr<const ExecutionPlanValidation> validation;
    PlanValidationReuse reuse;
    validate_plan_reusing(plan,definition,validation,reuse);
    auto result = make_plan_snapshot_from_validation(std::move(plan),base->query(),validation);
    definition = std::move(validation);
    return result;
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
// and complete selected-output coverage are part of lemo's read contract.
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
    const Materialization &producer, const Materialization *secondary, uint64_t target_bytes, std::string *reason, const ValidatedAdaptivePlan *validated, uint32_t parallelism, uint64_t minimum_bytes, const AdaptiveShuffleStatistics *statistics) {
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
        for (const auto &block : source->blocks) {
            const auto &identity = block.producer;
            require(identity.stage_id == parent->id, "foreign adaptive block");
            require(sizes.emplace(Block{parent->id,identity.task_id,block.output.port,block.output.partition},block.output.bytes).second,
                "duplicate adaptive block");
        }
        const auto checked = summarize_materialized_stage(plan, *source, validated);
        require(checked.selected == source->statistics.selected && encode_stage_statistics(checked) == encode_stage_statistics(source->statistics),
            "adaptive statistics differ from complete selected blocks");
    }
    if (statistics) {
        require(statistics->source && statistics->source.get() == &producer && statistics->bucket_bytes,
            "foreign/null adaptive query-stage statistics");
        const auto &bytes = *statistics->bucket_bytes;
        require(!bytes.empty(), "empty adaptive query-stage statistics");
        size_t buckets = 0;
        for (const auto &partition : producer.statistics.port_partitions) {
            if (partition.first.first != statistics->port) continue;
            require(partition.first.second < bytes.size() &&
                bytes[partition.first.second] == partition.second.stored_bytes,
                "adaptive query-stage bucket statistics differ from selected source");
            ++buckets;
        }
        require(buckets == bytes.size(), "adaptive query-stage bucket domain differs");
    }
    const PlanShuffleDomains domains(plan);
    std::map<uint32_t, const Materialization *> materializations{{producer.statistics.stage_id, &producer}};
    if (secondary) materializations.emplace(secondary->statistics.stage_id, secondary);
    const auto block_bytes = [&](const ProducerPartition &ref) {
        const auto found = sizes.find({ref.stage_id, ref.task_id, ref.port, ref.partition});
        if (found != sizes.end()) return found->second;
        require(materializations.at(ref.stage_id)->blocks.is_empty(ref.task_id, ref.port, ref.partition),
            "missing adaptive block");
        return uint64_t{0};
    };
    bool observed_input = false;
    std::map<std::pair<uint32_t,uint32_t>,std::vector<uint64_t>> prefixes;
    const auto read_bytes = [&](const PlanInput &input) {
        uint64_t bytes = 0;
        const auto add_bytes = [&](uint64_t value) {require(value<=UINT64_MAX-bytes,"adaptive byte count overflow");bytes+=value;};
        const auto &ref = *input.producer;
        if (!input.shuffle) {
            require(!statistics || ref.stage_id != producer.statistics.stage_id || ref.port != statistics->port,
                "query-stage statistics require a complete shared Shuffle read");
            add_bytes(block_bytes(ref));return bytes;
        }
        const auto &domain = domains.check(input); const auto &read = *input.shuffle;
        if (!read.map_begin && read.map_end == domain.maps->size()) {
            const auto key = std::make_pair(ref.stage_id,ref.port);
            auto found = prefixes.find(key);
            if (found == prefixes.end()) {
                std::vector<uint64_t> prefix{0};
                const auto &stats = materializations.at(ref.stage_id)->statistics;
                for (uint32_t bucket=0;bucket<domain.buckets;++bucket) {
                    const bool observed = statistics && ref.stage_id == producer.statistics.stage_id && ref.port == statistics->port;
                    observed_input |= observed;
                    if (observed) require(statistics->bucket_bytes->size() == domain.buckets,
                        "adaptive query-stage read bucket domain differs");
                    const auto value = observed ? statistics->bucket_bytes->at(bucket) :
                        stats.port_partitions.at({ref.port,bucket}).stored_bytes;
                    require(value<=UINT64_MAX-prefix.back(),"adaptive bucket prefix overflow");prefix.push_back(prefix.back()+value);
                }
                found=prefixes.emplace(key,std::move(prefix)).first;
            }
            return found->second.at(read.bucket_end)-found->second.at(ref.partition);
        }
        require(!statistics || ref.stage_id != producer.statistics.stage_id || ref.port != statistics->port,
            "query-stage statistics require complete map domain");
        domains.for_each_block(input,[&](const auto &block) {add_bytes(block_bytes(block));});
        return bytes;
    };
    AdaptiveResultPlan result{plan,producer.statistics.stage_id,producer.generation,producer.statistics.query_id,
        producer.statistics.plan_sha256,producer.statistics.selected,{}};
    result.target_bytes = target_bytes; result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    if (secondary) result.secondary_source = AdaptiveSourceBinding{secondary->statistics.stage_id,secondary->generation,secondary->statistics.selected};
    auto &updated = *std::find_if(result.plan.stages.begin(),result.plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    auto &reads = updated.shuffle_reads;
    std::map<uint32_t,const PlanTask *> originals;
    for (const auto &task : sink->tasks) originals.emplace(task.id,&task);
    std::map<uint32_t,std::vector<uint32_t>> merges;
    std::set<uint32_t> removed;
    bool changed = false;
    struct ReadSizes { size_t index; std::vector<uint64_t> bytes; };
    std::vector<ReadSizes> groups;
    std::vector<uint64_t> group_bytes;
    for (size_t index = 0; index < reads.size(); ++index) {
        const auto &read = reads[index];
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
    require(!statistics || groups.empty() || observed_input, "query-stage statistics do not match selected read input");
    const auto targets = coalesce_shuffle_targets(group_bytes,target_bytes,minimum_bytes,parallelism);
    for (size_t index = 0; index < groups.size(); ++index) {
        auto &read = reads[groups[index].index];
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
    if (!assemble_coalesced_tasks(*sink,updated,merges,removed,result.task_groups)) return skip("input-binding-budget");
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

// Only lower an already chosen source decision. No size/parallelism policy is
// consulted here. Each invocation lowers one ordinary source read decision.
std::optional<AdaptiveResultPlan> coalesce_shuffle_reads_to_boundaries(
        std::shared_ptr<const ExecutionPlanSnapshot> base, uint32_t stage_id,
        const Materialization &producer, const std::vector<uint32_t> &boundaries,
        std::shared_ptr<const ExecutionPlanSnapshot> original) {
    require(bool(base), "source coalescing requires its actual EP base");
    if (!original) original = base;
    const auto &plan = base->plan();
    require(original->query() == base->query() && base->query() == producer.statistics.query_id &&
        original->sha256() == producer.statistics.plan_sha256 && producer.generation > 0,
        "source coalescing uses another query/unversioned producer");
    const auto checked = summarize_materialized_stage(plan,producer);
    require(checked.selected == producer.statistics.selected &&
        encode_stage_statistics(checked) == encode_stage_statistics(producer.statistics),
        "source coalescing statistics differ from complete selected blocks");
    const auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s) { return s.id == stage_id; });
    require(sink != plan.stages.end(), "unknown source coalescing consumer");
    const bool intermediate = stage_id != plan.result_stage;
    const auto region=base->task_base(stage_id,0)->region();
    const bool sort_final=intermediate && sink->native_variants.empty() && region && coalescible_sort_final_region(*region);
    if (sink->table_output || sink->shuffle_reads.size() != 1) return {};
    if (intermediate) {
        if (sink->exchanges.size() != 1 || sink->exchanges[0].kind != ExchangeKind::Hash || !sink->native_fragment) return {};
        const auto scope=sink->native_fragment->partitioning.scope;
        if (scope!=NativePartitionScope::PartialAggregate && scope!=NativePartitionScope::RowLocal && scope!=NativePartitionScope::HashAggregate && !sort_final) return {};
        if (scope==NativePartitionScope::HashAggregate && (!sink->native_variants.empty() ||
                sink->native_fragment->partitioning.keys.empty() ||
                (sink->native_fragment->format_version!=2 && sink->native_fragment->format_version!=3))) return {};
        if (scope==NativePartitionScope::RowLocal) {
            if (!sink->native_variants.empty()) return {};
            const auto ordinary=[](const NativeTaskFragment &fragment) {
                return fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.format_version<=2 && !fragment.state_codec;
            };
            const auto region=base->task_base(stage_id,0)->region();
            if (region) {
                if (!std::all_of(region->nodes.begin(),region->nodes.end(),[&](const auto &node) { return ordinary(node.fragment); })) return {};
            } else if (!ordinary(*sink->native_fragment)) return {};
        }
    } else if (!sink->exchanges.empty()) return {};
    const auto &read = sink->shuffle_reads.front();
    if (read.revision || read.inputs.size() != 1 || read.tasks.size() != sink->tasks.size() ||
            read.tasks.size() != read.buckets || read.boundaries.size() != read.tasks.size()+1) return {};
    if (intermediate && sink->native_fragment->partitioning.scope==NativePartitionScope::HashAggregate)
        for (const auto &key:sink->native_fragment->partitioning.keys) if (key.port!=read.inputs[0].port) return {};
    for (size_t i = 0; i < read.boundaries.size(); ++i) if (read.boundaries[i] != i) return {};
    require(boundaries.size() >= 2 && boundaries.front() == 0 && boundaries.back() == read.buckets,
        "source coalescing must cover the complete original reducer domain");
    for (size_t i = 1; i < boundaries.size(); ++i)
        require(boundaries[i-1] < boundaries[i], "source coalescing boundaries must be strictly increasing");
    // Prove the declared input really belongs to the supplied immutable source.
    const PlanShuffleDomains domains(plan);
    for (const auto &task : sink->tasks) {
        if (task.input_ports.size() != 1 || task.input_ports[0].port != read.inputs[0].port ||
                task.input_ports[0].kind != PartitionReadKind::Shuffle ||
                task.input_ports[0].exchange != read.inputs[0].exchange) return {};
        auto position = std::find(read.tasks.begin(),read.tasks.end(),task.id);
        require(position != read.tasks.end(),"source coalescing task outside declared reducer domain");
        const auto bucket = uint32_t(position-read.tasks.begin());
        std::set<uint32_t> explicit_maps;
        SharedShuffleCoverage coverage;
        const PlanShuffleDomains::Domain *domain = nullptr;
        bool shared = false, explicit_read = false;
        for (const auto &input : task.inputs) {
            require(input.producer && input.producer->stage_id == producer.statistics.stage_id &&
                input.producer->partition == bucket,"source coalescing input differs from selected producer/reducer");
            domain = &domains.domain(*input.producer);
            require(domain->exchange == read.inputs[0].exchange,"source coalescing input changed Exchange");
            if (input.shuffle) { domains.check(input); coverage.add(*domain,input,task.id); shared = true; }
            else {
                explicit_read = true;
                require(explicit_maps.insert(input.producer->task_id).second,"duplicate source coalescing mapper");
            }
        }
        if (!domain || (shared && explicit_read)) return {};
        if (shared) { if (!coverage.complete(bucket,bucket+1,true)) return {}; }
        else if (explicit_maps != std::set<uint32_t>(domain->maps->begin(),domain->maps->end())) return {};
    }
    if (boundaries.size() == read.boundaries.size()) return {};
    AdaptiveResultPlan result{plan,producer.statistics.stage_id,producer.generation,producer.statistics.query_id,
        producer.statistics.plan_sha256,producer.statistics.selected,{}};
    result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    auto &updated = *std::find_if(result.plan.stages.begin(),result.plan.stages.end(),[&](const auto &s) { return s.id == stage_id; });
    auto &revised = updated.shuffle_reads.front();
    revised.tasks.clear(); revised.boundaries = boundaries; revised.revision = 1;
    std::map<uint32_t,std::vector<uint32_t>> merges;
    std::set<uint32_t> removed;
    for (size_t i = 0; i+1 < boundaries.size(); ++i) {
        const auto first = read.tasks.at(boundaries[i]);
        revised.tasks.push_back(first);
        auto &members = merges[first];
        for (uint32_t bucket = boundaries[i]; bucket < boundaries[i+1]; ++bucket) {
            const auto task = read.tasks.at(bucket); members.push_back(task);
            if (task != first) removed.insert(task);
        }
    }
    if (!assemble_coalesced_tasks(*sink,updated,merges,removed,result.task_groups)) return {};
    // RDD partition order is source-spec order, independent of TaskId or the
    // original EP vector's iteration order.
    auto tasks = std::move(updated.tasks);
    auto groups = std::move(result.task_groups);
    updated.tasks.clear(); result.task_groups.clear();
    for (auto task : revised.tasks) {
        auto found = std::find_if(tasks.begin(),tasks.end(),[&](const auto &t) { return t.id == task; });
        require(found != tasks.end(),"source coalescing lost surviving Task identity");
        const auto index = size_t(found-tasks.begin());
        updated.tasks.push_back(std::move(*found)); result.task_groups.push_back(std::move(groups[index]));
    }
    if (intermediate) {
        std::vector<uint32_t> old_maps,new_maps;
        for (const auto &task : sink->tasks) old_maps.push_back(task.id);
        for (const auto &task : updated.tasks) new_maps.push_back(task.id);
        std::sort(old_maps.begin(),old_maps.end());std::sort(new_maps.begin(),new_maps.end());
        // Only the next full-map consumer is adapted. This is input
        // repair for one source decision, not another coalescing selection.
        size_t consumers=0;
        for (auto &downstream : result.plan.stages) {
            bool changed=false;
            for (auto &task : downstream.tasks) for (auto &input : task.inputs) {
                if (!input.producer || input.producer->stage_id != stage_id) continue;
                if (downstream.table_output ||
                        (downstream.id==plan.result_stage ? !downstream.exchanges.empty() :
                            downstream.exchanges.size()!=1 || downstream.exchanges[0].kind!=ExchangeKind::Hash) ||
                        downstream.shuffle_reads.size() != 1 || downstream.shuffle_reads[0].revision || downstream.shuffle_reads[0].inputs.size() != 1 ||
                        downstream.shuffle_reads[0].inputs[0].exchange != sink->exchanges[0].id ||
                        !input.shuffle || input.producer->port != sink->exchanges[0].port ||
                        input.shuffle->map_begin != 0 || input.shuffle->map_end != old_maps.size() ||
                        input.producer->task_id != old_maps.front()) return {};
                input.producer->task_id = new_maps.front();input.shuffle->map_end = uint32_t(new_maps.size());changed=true;
            }
            if (changed) { ++consumers;result.revised_stages.push_back(downstream.id); }
        }
        if (consumers != 1) return {};
    }
    result.snapshot = make_plan_snapshot(std::move(result.plan),result.query_id,base);
    return result;
}

std::optional<AdaptiveResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options,
    AdaptiveDecisionDiagnostic *diagnostic, const ValidatedAdaptivePlan *validated,
    const AdaptiveShuffleStatistics *statistics) {
    AdaptiveDecisionDiagnostic local; auto &trace = diagnostic ? *diagnostic : local;
    trace.stage = stage; trace.paired = right; trace.coalesce_reason.clear();
    trace.coalesce = options.coalesce ? AdaptiveCandidateResult::NotReached : AdaptiveCandidateResult::Disabled;
    if (!options.coalesce) return {};
    auto decision = coalesce_shuffle_reads(plan, stage, left, right, options.target_bytes,
        &trace.coalesce_reason,validated,options.coalesce_parallelism,options.coalesce_min_bytes,statistics);
    trace.coalesce = decision ? AdaptiveCandidateResult::Selected : AdaptiveCandidateResult::NoCandidate;
    if(trace.coalesce_reason.empty())
        trace.coalesce_reason=decision?"candidate":"no-compatible-reduction";
    return decision;
}
} // namespace lemo
