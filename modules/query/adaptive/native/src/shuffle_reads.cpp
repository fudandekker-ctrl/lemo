#include "lemo/adaptive/native_planning.hpp"
#include "consumer_rebinding.hpp"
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
using adaptive_detail::append_consumer_input;
using adaptive_detail::ConsumerBlocks;
using adaptive_detail::MapDomain;
using adaptive_detail::map_domain;
using adaptive_detail::rebind_consumer_inputs;
using adaptive_detail::bind_full_map_read;
using adaptive_detail::covers_all_maps;

void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
using TaskIndex = std::map<uint32_t, const PlanTask *>;

TaskIndex index_tasks(const std::vector<PlanTask> &tasks) {
    TaskIndex result;
    for (const auto &task : tasks) result.emplace(task.id, &task);
    return result;
}

const PlanTask &snapshot_task(const ExecutionPlanSnapshot &snapshot, uint32_t stage, uint32_t id) {
    const auto *task = snapshot.find_task(stage, id);
    require(task, "coalescing lost original Task identity");
    return *task;
}

template <class Lookup>
bool append_coalesced_task(PlanStage &updated, std::vector<std::vector<uint32_t>> &groups,
        const PlanTask &original, std::vector<uint32_t> ids, const Lookup &lookup) {
    using Block = std::tuple<uint32_t, uint32_t, uint32_t, uint32_t>;
    if (ids.size() == 1) {
        updated.tasks.push_back(original);
    } else {
        PlanTask task{original.id, {}, {}, original.output_ports, original.native_variant, original.partition_id};
        task.input_ports.reserve(original.input_ports.size());
        for (const auto &source : original.input_ports) {
            task.input_ports.push_back({source.port, {}, source.kind, source.exchange, source.read_group});
            auto &port = task.input_ports.back();
            std::set<Block> unique;
            for (auto id : ids) {
                const auto &other = id == original.id ? original : lookup(id);
                require(other.native_variant == task.native_variant, "merged different computations");
                const auto input = std::find_if(other.input_ports.begin(), other.input_ports.end(),
                    [&](const auto &p) { return p.port == port.port; });
                require(input != other.input_ports.end(), "incompatible merged input ports");
                for (auto index : input->inputs) {
                    const auto &value = other.inputs.at(index);
                    require(value.producer.has_value(), "coalesce requires immutable producer blocks");
                    const auto &ref = *value.producer;
                    if (!value.shuffle && !unique.emplace(ref.stage_id, ref.task_id, ref.port, ref.partition).second) continue;
                    append_shared_plan_input(task, port, value);
                }
            }
        }
        if (task.inputs.size() > 10000) return false;
        updated.tasks.push_back(std::move(task));
    }
    groups.push_back(std::move(ids));
    return true;
}

template <class Lookup>
bool assemble_coalesced_tasks(const std::vector<PlanTask> &originals, PlanStage &updated,
        std::map<uint32_t, std::vector<uint32_t>> &merges, const std::set<uint32_t> &removed,
        std::vector<std::vector<uint32_t>> &groups, const Lookup &lookup) {
    updated.tasks.clear();
    for (const auto &original : originals) {
        if (removed.count(original.id)) continue;
        auto member = merges.find(original.id);
        auto ids = member == merges.end() ? std::vector<uint32_t>{original.id} : std::move(member->second);
        if (!append_coalesced_task(updated, groups, original, std::move(ids), lookup)) return false;
    }
    return true;
}

// The Region envelope deliberately carries no leaf partition contract. Inspect
// its checked computation instead of treating that envelope as a global Task.
// Only one external iterator feeding RowLocal computations inherits the
// parent's revised partition domain; fixed source recipes cannot be regrouped.
bool source_row_local_computation(const TaskComputationBase &computation) {
    const auto &fragment = computation.fragment();
    if(fragment.sources.size()!=1)return false;
    if(!is_native_region(fragment))return fragment.partitioning.scope==NativePartitionScope::RowLocal;
    const auto &region = computation.region();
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

// A concrete block follows its own group's surviving Task, which need not
// be the anchor of a shared read over all groups.
std::map<uint32_t, uint32_t> task_group_owners(const std::vector<std::vector<uint32_t>> &groups) {
    std::map<uint32_t, uint32_t> owners;
    for (const auto &members : groups) for (auto id : members) owners.emplace(id, members.front());
    return owners;
}

bool accepts_full_map_rebind(const ExecutionPlanSnapshot &base, const PlanStage &stage, uint32_t exchange) {
    if (stage.table_output) return false;
    if (stage.id == base.plan().result_stage) {
        if (!stage.exchanges.empty()) return false;
    } else if (stage.exchanges.size() != 1 || stage.exchanges.front().kind != ExchangeKind::Hash) return false;

    const auto accepts = [exchange](const std::vector<PhysicalShuffleReadGroup> &reads) {
        if (reads.size() != 1 || reads.front().revision || reads.front().inputs.size() > 2) return false;
        const auto &ports = reads.front().inputs;
        return std::any_of(ports.begin(), ports.end(), [exchange](const auto &port) { return port.exchange == exchange; });
    };
    // Called before the first input of this consumer is changed. The
    // producer's map count changed, its Exchange and buckets did not.
    return accepts(stage.shuffle_reads.empty() ? base.shuffle_read_analysis(stage.id).groups : stage.shuffle_reads);
}

// Rebind the actual Task domain through a source-selected Narrow DAG. This
// consumes no statistics and never schedules a replacement producer. Wide
// descendants retain their existing complete shared mapper-range contract.
bool rebind_source_task_domain(ExecutionPlan &plan, const ExecutionPlanSnapshot &base,
        const PlanStage &root, TaskIndex previous, const std::vector<std::vector<uint32_t>> &groups,
        std::set<uint32_t> &altered, std::string &reason) {
    struct Domain {
        std::map<uint32_t,uint32_t> mapping;
        TaskIndex previous;
        MapDomain maps;
    };
    const auto fail=[&](const char *why) { reason=why;return false; };
    std::map<uint32_t,Domain> changed;
    const auto retain = [&](const PlanStage &after, TaskIndex tasks, std::map<uint32_t, uint32_t> mapping) {
        auto &domain = changed[after.id];
        domain.mapping = std::move(mapping);
        domain.previous = std::move(tasks);
        domain.maps = map_domain(after);
    };
    retain(root, std::move(previous), task_group_owners(groups));
    // Task indices must see the actual pre-merge coordinates, which may
    // already reflect an earlier request. Only the task vectors move.
    // Computations and output Exchanges stay fixed throughout replay.
    std::map<uint32_t, std::vector<PlanTask>> previous_tasks;
    const auto &topology = base.topological_order();
    auto cursor = std::find(topology.begin(), topology.end(), root.id);
    require(cursor != topology.end(), "source Task-domain root disappeared");
    while (++cursor != topology.end()) {
        const auto id = *cursor;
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
            const auto &before = previous_tasks.emplace(id, std::move(child.tasks)).first->second;
            const auto &parent=changed.at(parent_id);
            std::map<uint32_t,std::vector<const PlanTask *>> members;
            std::map<uint32_t,bool> row_local;
            std::set<uint32_t> seen;
            std::optional<uint32_t> source_port;
            for (const auto &task : before) {
                auto qualified = row_local.find(task.native_variant);
                if (qualified == row_local.end()) {
                    const auto checked = base.task_base(id, task.native_variant);
                    qualified = row_local.emplace(task.native_variant,
                        source_row_local_computation(*checked->computation())).first;
                }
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
                    if (parent.maps.count != 0) return fail("source-Narrow-consumer-has-an-unmapped-parent-Task");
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
            for (const auto &task : before) if (auto selected = replacements.find(task.id); selected != replacements.end())
                child.tasks.push_back(std::move(selected->second));
            retain(child, index_tasks(before), std::move(mapping));
            continue;
        }
        for (auto &task : child.tasks) {
            const auto *error = rebind_consumer_inputs(task,
                [&](PlanInputPort &port, PlanInput &input, ConsumerBlocks &unique) -> const char * {
                    const auto parent = input.producer ? changed.find(input.producer->stage_id) : changed.end();
                    if (parent == changed.end()) {
                        append_consumer_input(task, port, std::move(input));
                        return nullptr;
                    }
                    const auto &domain = parent->second;
                    if (input.shuffle) {
                        if (!covers_all_maps(input, domain.previous.size()))
                            return "source-replay-needs-partial-map-consumer-lowering";
                        bind_full_map_read(input, domain.maps);
                    } else {
                        auto &ref = *input.producer;
                        const auto owner = domain.mapping.find(ref.task_id);
                        if (owner == domain.mapping.end()) return "source-replay-needs-empty-explicit-map-lowering";
                        ref.task_id = owner->second;
                        if (!unique.emplace(ref.stage_id, ref.task_id, ref.port, ref.partition).second) return nullptr;
                    }
                    append_shared_plan_input(task, port, std::move(input));
                    return nullptr;
                });
            if (error) return fail(error);
        }
    }
    return true;
}
bool remap_consumer_chain(const ExecutionPlan &plan, AdaptiveResultPlan &result) {
    // Preserve the operator acceptance boundary. Downstream one-to-one
    // row-wise consumers get matching task groups and read each merged output
    // once, instead of duplicating the merged parent's entire result.
    auto task_map = task_group_owners(result.task_groups);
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
    // The installed graph stays immutable. Only a real change needs a
    // writable copy, and only descendants already rebound by an earlier
    // request need their read groups derived again before replay.
    std::optional<ExecutionPlan> candidate;
    size_t pending = selected.size();
    std::set<uint32_t> altered;
    for (auto stage_id : base->topological_order()) {
        const auto requested = selected.find(stage_id);
        if (requested == selected.end()) continue;
        --pending;
        const auto &current = candidate ? *candidate : base->plan();
        const auto reader = std::find_if(current.stages.begin(), current.stages.end(),
            [&](const auto &stage) { return stage.id == stage_id; });
        require(reader != current.stages.end(), "source replay Stage missing");
        std::optional<PhysicalShuffleReadAnalysis> rebound;
        if (altered.count(stage_id)) rebound = analyze_physical_shuffle_reads(current, *reader);
        const auto &analysis = rebound ? *rebound : base->shuffle_read_analysis(stage_id);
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
                const auto task = std::find_if(reader->tasks.begin(),reader->tasks.end(),[&](const auto &value) {
                    return value.id == group.tasks.front();
                });
                require(task != reader->tasks.end(),"source replay group lost its Task");
                for (const auto &read : group.inputs) {
                    const auto port = std::find_if(task->input_ports.begin(),task->input_ports.end(),[&](const auto &value) {
                        return value.port == read.port;
                    });
                    require(port != task->input_ports.end() && !port->inputs.empty(),"source empty read lost its input");
                    const auto &input = task->inputs.at(port->inputs.front());
                    if (!input.producer) return skip("source-empty-read-has-no-producer");
                    const auto producer = std::find_if(current.stages.begin(),current.stages.end(),[&](const auto &value) {
                        return value.id == input.producer->stage_id;
                    });
                    if (producer == current.stages.end() || !producer->tasks.empty()) return skip("source-empty-read-has-real-mappers");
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
        const auto position = static_cast<size_t>(reader - current.stages.begin());
        if (!candidate) candidate.emplace(base->plan());
        auto &plan = *candidate;
        auto &sink = plan.stages.at(position);
        altered.insert(stage_id);
        std::vector<std::vector<uint32_t>> task_groups;
        // Earlier replay steps may have rebound this Stage. Keep its actual
        // pre-merge Tasks alive for both assembly and descendant rebinding.
        const auto original = std::move(sink.tasks);
        auto originals = index_tasks(original);
        const auto lookup = [&](uint32_t id) -> const PlanTask & { return *originals.at(id); };
        if (!assemble_coalesced_tasks(original, sink, merges, removed, task_groups, lookup))
            return skip("source-read-input-budget");
        for (auto &task : sink.tasks) if (const auto empty=empty_tasks.find(task.id);empty!=empty_tasks.end()) {
            std::vector<PlanInput> inputs;
            inputs.swap(task.inputs);
            for (auto &port : task.input_ports) {
                std::vector<uint32_t> slots;
                slots.swap(port.inputs);
                const bool zero = std::any_of(empty->second.begin(),empty->second.end(),[&](const auto &read) { return read.port==port.port; });
                if (zero) {
                    PlanInput input; input.empty = true;
                    append_consumer_input(task, port, std::move(input));
                    port.kind = PartitionReadKind::Source; port.exchange = 0; port.read_group.reset();
                } else for (auto slot : slots) {
                    append_consumer_input(task, port, std::move(inputs.at(slot)));
                }
            }
        }
        std::string refusal;
        if (!rebind_source_task_domain(plan, *base, sink, std::move(originals), task_groups, altered, refusal)) {
            if(reason)*reason=std::move(refusal);
            return {};
        }
    }
    if (pending) return skip("source-replay-has-a-foreign-Stage");
    if (!candidate) { if (reason) *reason = "source-read-layout-unchanged"; return base; }
    auto &plan = *candidate;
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

std::optional<AdaptiveResultPlan> coalesce_shuffle_reads(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, const Materialization *secondary, uint64_t target_bytes, std::string *reason, const ValidatedAdaptivePlan *validated, uint32_t parallelism, uint64_t minimum_bytes, const AdaptiveShuffleStatistics *statistics) {
    if(validated)require(validated->matches(plan,producer.statistics.query_id),"adaptive input differs from validated state");
    else validate_plan(plan);
    auto skip = [&](const char *value) -> std::optional<AdaptiveResultPlan> { if (reason) *reason = value; return {}; };
    require(target_bytes > 0,"zero adaptive target size");
    const auto sink = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    require(sink != plan.stages.end(),"unknown adaptive consumer");
    if (sink->shuffle_reads.empty()) return skip("no-declared-read-groups");
    struct ReadSource {
        using Block = std::tuple<uint32_t, uint32_t, uint32_t>;
        const Materialization &value;
        std::optional<std::map<Block, uint64_t>> sizes;
        std::map<uint32_t, std::vector<uint64_t>> prefixes;

        // The statistics validator already checks identity and output coverage.
        // Recover the more specific legacy diagnostics only on invalid layouts.
        void diagnose_source(const ExecutionPlan &plan) const {
            require(std::any_of(plan.stages.begin(), plan.stages.end(),
                [&](const auto &stage) { return stage.id == value.statistics.stage_id; }),
                "duplicate/foreign adaptive source");
            std::set<Block> seen;
            for (const auto &block : value.blocks) {
                require(block.producer.stage_id == value.statistics.stage_id, "foreign adaptive block");
                require(seen.emplace(block.producer.task_id, block.output.port, block.output.partition).second,
                    "duplicate adaptive block");
            }
        }

        uint64_t block_bytes(const ProducerPartition &ref) {
            // A full shared read needs only bucket totals. Even an all-empty
            // materialization must build its explicit lookup at most once.
            if (!sizes) {
                sizes.emplace();
                for (const auto &block : value.blocks) {
                    const auto &file = block.output;
                    sizes->emplace(Block{block.producer.task_id, file.port, file.partition}, file.bytes);
                }
            }
            const auto found = sizes->find({ref.task_id, ref.port, ref.partition});
            if (found != sizes->end()) return found->second;
            require(value.blocks.is_empty(ref.task_id, ref.port, ref.partition), "missing adaptive block");
            return 0;
        }
    };
    std::map<uint32_t, ReadSource> sources;
    for (const auto *source : {&producer,secondary}) if (source) {
        require(source->generation > 0,"unversioned materialization");
        require(source->statistics.query_id == producer.statistics.query_id &&
            source->statistics.plan_sha256 == producer.statistics.plan_sha256,"mixed adaptive source snapshots");
        const auto [entry, inserted] = sources.emplace(source->statistics.stage_id, ReadSource{*source, {}, {}});
        require(inserted, "duplicate/foreign adaptive source");
        StageStatistics checked;
        try {
            checked = summarize_materialized_stage(plan, *source, validated);
        } catch (const std::invalid_argument &) {
            entry->second.diagnose_source(plan);
            throw;
        } catch (const std::runtime_error &) {
            entry->second.diagnose_source(plan);
            throw;
        }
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
    bool observed_input = false;
    const auto read_bytes = [&](ReadSource &source, const PlanInput &input) {
        uint64_t bytes = 0;
        const auto add_bytes = [&](uint64_t value) {require(value<=UINT64_MAX-bytes,"adaptive byte count overflow");bytes+=value;};
        const auto &ref = *input.producer;
        if (!input.shuffle) {
            require(!statistics || ref.stage_id != producer.statistics.stage_id || ref.port != statistics->port,
                "query-stage statistics require a complete shared Shuffle read");
            return source.block_bytes(ref);
        }
        const auto &domain = domains.check(input); const auto &read = *input.shuffle;
        if (!read.map_begin && read.map_end == domain.maps->size()) {
            auto [found, inserted] = source.prefixes.try_emplace(ref.port);
            if (inserted) {
                auto &prefix = found->second;
                prefix.reserve(size_t(domain.buckets) + 1);
                prefix.push_back(0);
                const bool observed = statistics && ref.stage_id == producer.statistics.stage_id && ref.port == statistics->port;
                observed_input |= observed;
                if (observed) require(statistics->bucket_bytes->size() == domain.buckets,
                    "adaptive query-stage read bucket domain differs");
                for (uint32_t bucket = 0; bucket < domain.buckets; ++bucket) {
                    const auto value = observed ? statistics->bucket_bytes->at(bucket) :
                        source.value.statistics.port_partitions.at({ref.port, bucket}).stored_bytes;
                    require(value <= UINT64_MAX - prefix.back(), "adaptive bucket prefix overflow");
                    prefix.push_back(prefix.back() + value);
                }
            }
            return found->second.at(read.bucket_end)-found->second.at(ref.partition);
        }
        require(!statistics || ref.stage_id != producer.statistics.stage_id || ref.port != statistics->port,
            "query-stage statistics require complete map domain");
        domains.for_each_block(input,[&](const auto &block) {add_bytes(source.block_bytes(block));});
        return bytes;
    };
    const auto &reads = sink->shuffle_reads;
    const auto originals = validated ? TaskIndex{} : index_tasks(sink->tasks);
    const auto lookup = [&](uint32_t id) -> const PlanTask & {
        return validated ? snapshot_task(*validated->snapshot(), stage_id, id) : *originals.at(id);
    };
    std::map<uint32_t,std::vector<uint32_t>> merges;
    std::set<uint32_t> removed;
    struct ReadSizes { size_t index; std::vector<uint64_t> bytes; };
    std::vector<ReadSizes> groups;
    std::vector<uint64_t> group_bytes;
    for (size_t index = 0; index < reads.size(); ++index) {
        const auto &read = reads[index];
        if (read.revision || read.tasks.size() < 2) continue;
        bool applicable = true, uses_primary = false;
        std::vector<uint64_t> bytes;
        for (auto id : read.tasks) {
            const auto &task = lookup(id); uint64_t size = 0;
            for (const auto &input : read.inputs) {
                const auto port = std::find_if(task.input_ports.begin(),task.input_ports.end(),[&](const auto &p){return p.port == input.port;});
                require(port != task.input_ports.end(),"declared Shuffle input missing");
                for (auto index : port->inputs) {
                    const auto &ref = *task.inputs.at(index).producer;
                    uses_primary |= ref.stage_id == producer.statistics.stage_id;
                    const auto source = sources.find(ref.stage_id);
                    if (source == sources.end()) { applicable = false; break; }
                    const auto bytes = read_bytes(source->second, task.inputs.at(index));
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
    // Validate selected outputs and size every group against the immutable
    // graph. Clone it only when at least one group really loses a boundary.
    const auto position = static_cast<size_t>(sink - plan.stages.begin());
    std::optional<ExecutionPlan> candidate;
    for (size_t index = 0; index < groups.size(); ++index) {
        const auto &original = reads[groups[index].index];
        const auto splits = coalesce_shuffle_boundaries(groups[index].bytes,targets[index],minimum_bytes);
        if (splits.size() == original.tasks.size() + 1) continue;
        if (!candidate) candidate.emplace(plan);
        auto &read = candidate->stages[position].shuffle_reads[groups[index].index];
        read.tasks.clear(); read.boundaries.clear(); read.boundaries.push_back(0); read.revision = 1;
        for (size_t i = 0; i+1 < splits.size(); ++i) {
            const auto first = original.tasks.at(splits[i]); auto &members = merges[first];
            for (uint32_t j = splits[i]; j < splits[i+1]; ++j) {
                members.push_back(original.tasks[j]); if (j != splits[i]) removed.insert(original.tasks[j]);
            }
            read.tasks.push_back(first); read.boundaries.push_back(original.boundaries.at(splits[i+1]));
        }
    }
    if (!candidate) return skip("no-reduction-or-missing-compatible-source");
    AdaptiveResultPlan result{std::move(*candidate),producer.statistics.stage_id,producer.generation,
        producer.statistics.query_id,producer.statistics.plan_sha256,producer.statistics.selected,{}};
    result.target_bytes = target_bytes; result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    if (secondary) result.secondary_source = AdaptiveSourceBinding{secondary->statistics.stage_id,secondary->generation,secondary->statistics.selected};
    auto &updated = result.plan.stages[position];
    if (!assemble_coalesced_tasks(sink->tasks, updated, merges, removed, result.task_groups, lookup))
        return skip("input-binding-budget");
    if (sink->exchanges.empty()) {
        if (!remap_consumer_chain(plan,result)) return skip("unproved-narrow-consumer-domain");
    } else {
        // The writer keeps its immutable Hash modulus/layout. Consumers read
        // each surviving map task's bucket once, even if several old tasks merged.
        std::optional<MapDomain> shared_maps;
        std::map<uint32_t, uint32_t> owners;
        for (auto &child : result.plan.stages) if (child.id != stage_id) {
            bool revised = false;
            for (auto &task : child.tasks) {
                const auto *error = rebind_consumer_inputs(task,
                    [&](PlanInputPort &port, PlanInput &input, ConsumerBlocks &unique) -> const char * {
                        if (input.producer && input.producer->stage_id == stage_id) {
                            if (port.kind == PartitionReadKind::Narrow) return "unproved-narrow-output-exchange-consumer";
                            const auto exchange = std::find_if(sink->exchanges.begin(), sink->exchanges.end(),
                                [&](const auto &e) { return e.id == port.exchange && e.port == input.producer->port; });
                            if (exchange == sink->exchanges.end()) return "consumer-exchange-identity-mismatch";
                            if (input.shuffle) {
                                if (!covers_all_maps(input, sink->tasks.size()))
                                    return "unproved-shared-map-subdomain-rebinding";
                                if (!shared_maps) shared_maps = map_domain(updated);
                                bind_full_map_read(input, *shared_maps);
                            } else {
                                if (owners.empty()) owners = task_group_owners(result.task_groups);
                                input.producer->task_id = owners.at(input.producer->task_id);
                            }
                            revised = true;
                        }
                        if (input.producer && !input.shuffle) {
                            const auto &ref = *input.producer;
                            if (!unique.emplace(ref.stage_id, ref.task_id, ref.port, ref.partition).second) return nullptr;
                        }
                        append_consumer_input(task, port, std::move(input));
                        return nullptr;
                    });
                if (error) return skip(error);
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
        std::shared_ptr<const ExecutionPlanSnapshot> original, const Materialization *secondary) {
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
    if (secondary) {
        require(secondary->statistics.query_id == original->query() &&
            secondary->statistics.plan_sha256 == original->sha256() && secondary->generation > 0,
            "source coalescing uses another query/unversioned secondary producer");
        require(encode_stage_statistics(summarize_materialized_stage(plan,*secondary)) ==
            encode_stage_statistics(secondary->statistics), "source coalescing secondary statistics differ from selected blocks");
        if (secondary->statistics.stage_id == producer.statistics.stage_id)
            require(secondary->generation == producer.generation && secondary->statistics.selected == producer.statistics.selected,
                "reused Join ports require the same selected materialization");
    }
    if (intermediate && !sink->native_variants.empty()) return {};
    const auto region=base->task_base(stage_id,0)->region();
    const bool sort_final=intermediate && region && coalescible_sort_final_region(*region);
    const bool partial_region=intermediate && region && coalescible_partial_region(*region);
    const bool aggregate_region=intermediate && region && coalescible_aggregate_region(*region);
    const bool join_region=intermediate && secondary && sink->native_fragment &&
        (region ? coalescible_join_region(*region) : coalescible_join_fragment(*sink->native_fragment));
    if (sink->table_output || sink->shuffle_reads.size() != 1) return {};
    if (intermediate) {
        if (sink->exchanges.size() != 1 || sink->exchanges[0].kind != ExchangeKind::Hash || !sink->native_fragment) return {};
        const auto scope=sink->native_fragment->partitioning.scope;
        if (scope!=NativePartitionScope::PartialAggregate && scope!=NativePartitionScope::RowLocal && scope!=NativePartitionScope::HashAggregate && !sort_final && !partial_region && !aggregate_region && !join_region) return {};
        if (scope==NativePartitionScope::HashAggregate && (sink->native_fragment->partitioning.keys.empty() ||
                (sink->native_fragment->format_version!=2 && sink->native_fragment->format_version!=3))) return {};
        if (scope==NativePartitionScope::RowLocal && !aggregate_region && !join_region) {
            const auto ordinary=[](const NativeTaskFragment &fragment) {
                return fragment.partitioning.scope==NativePartitionScope::RowLocal && fragment.format_version<=2 && !fragment.state_codec;
            };
            if (region) {
                if (!std::all_of(region->nodes.begin(),region->nodes.end(),[&](const auto &node) { return ordinary(node.fragment); })) return {};
            } else if (!ordinary(*sink->native_fragment)) return {};
        }
    } else if (!sink->exchanges.empty()) return {};
    const auto &read = sink->shuffle_reads.front();
    if (read.revision || read.inputs.size() != (secondary ? 2u : 1u) || read.tasks.size() != sink->tasks.size() ||
            read.tasks.size() != read.buckets || read.boundaries.size() != read.tasks.size()+1) return {};
    if (intermediate && sink->native_fragment->partitioning.scope==NativePartitionScope::HashAggregate)
        for (const auto &key:sink->native_fragment->partitioning.keys) if (key.port!=read.inputs[0].port) return {};
    for (size_t i = 0; i < read.boundaries.size(); ++i) if (read.boundaries[i] != i) return {};
    require(boundaries.size() >= 2 && boundaries.front() == 0 && boundaries.back() == read.buckets,
        "source coalescing must cover the complete original reducer domain");
    for (size_t i = 1; i < boundaries.size(); ++i)
        require(boundaries[i-1] < boundaries[i], "source coalescing boundaries must be strictly increasing");
    // The certified read lists every Task in reducer order, independently of
    // the storage order in the Stage. Use this same order for assembly below.
    const auto lookup = [&](uint32_t id) -> const PlanTask & { return snapshot_task(*base, stage_id, id); };
    const PlanShuffleDomains domains(plan);
    std::set<uint32_t> expected_stages{producer.statistics.stage_id};
    if (secondary) expected_stages.insert(secondary->statistics.stage_id);
    for (uint32_t bucket = 0; bucket < read.tasks.size(); ++bucket) {
        const auto &task = lookup(read.tasks[bucket]);
        if (task.input_ports.size() != read.inputs.size()) return {};
        std::set<uint32_t> stages;
        for (const auto &port : task.input_ports) {
            const auto expected = std::find_if(read.inputs.begin(),read.inputs.end(),[&](const auto &input) {
                return input.port == port.port && input.exchange == port.exchange;
            });
            if (expected == read.inputs.end() || port.kind != PartitionReadKind::Shuffle) return {};
            std::set<uint32_t> explicit_maps;
            SharedShuffleCoverage coverage;
            const PlanShuffleDomains::Domain *domain = nullptr;
            bool shared = false, explicit_read = false;
            for (const auto index : port.inputs) {
                const auto &input = task.inputs.at(index);
                require(input.producer && input.producer->partition == bucket,
                    "source coalescing input differs from selected reducer");
                const auto stage = input.producer->stage_id;
                require(stage == producer.statistics.stage_id || (secondary && stage == secondary->statistics.stage_id),
                    "source coalescing input differs from selected producer");
                const auto &input_domain = domains.domain(*input.producer);
                require(input_domain.exchange == port.exchange && (!domain || domain == &input_domain),
                    "source coalescing input changed Exchange");
                domain = &input_domain;
                if (input.shuffle) { domains.check(input); coverage.add(*domain,input,task.id); shared = true; }
                else {
                    explicit_read = true;
                    require(explicit_maps.insert(input.producer->task_id).second,"duplicate source coalescing mapper");
                }
            }
            if (!domain || (shared && explicit_read)) return {};
            stages.insert(task.inputs.at(port.inputs.front()).producer->stage_id);
            if (shared) { if (!coverage.complete(bucket,bucket+1,true)) return {}; }
            else if (!std::equal(explicit_maps.begin(), explicit_maps.end(), domain->maps->begin(), domain->maps->end())) return {};
        }
        if (stages != expected_stages) return {};
    }
    if (boundaries.size() == read.boundaries.size()) return {};
    AdaptiveResultPlan result{plan,producer.statistics.stage_id,producer.generation,producer.statistics.query_id,
        producer.statistics.plan_sha256,producer.statistics.selected,{}};
    if (secondary && secondary->statistics.stage_id != producer.statistics.stage_id) result.secondary_source = AdaptiveSourceBinding{secondary->statistics.stage_id,
        secondary->generation,secondary->statistics.selected};
    result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    auto &updated = *std::find_if(result.plan.stages.begin(),result.plan.stages.end(),[&](const auto &s) { return s.id == stage_id; });
    auto &revised = updated.shuffle_reads.front();
    revised.tasks.clear(); revised.boundaries = boundaries; revised.revision = 1;
    updated.tasks.clear();
    for (size_t i = 0; i + 1 < boundaries.size(); ++i) {
        const auto first = read.tasks.at(boundaries[i]);
        revised.tasks.push_back(first);
        if (!append_coalesced_task(updated, result.task_groups, lookup(first),
                {read.tasks.begin() + boundaries[i], read.tasks.begin() + boundaries[i+1]}, lookup)) return {};
    }
    if (intermediate) {
        const auto old_maps = map_domain(*sink);
        const auto new_maps = map_domain(updated);
        // Only the next full-map consumer is adapted. This is input
        // repair for one source decision, not another coalescing selection.
        size_t consumers=0;
        for (auto &downstream : result.plan.stages) {
            bool changed = false;
            for (auto &task : downstream.tasks) for (auto &input : task.inputs) {
                if (!input.producer || input.producer->stage_id != stage_id) continue;
                if (!changed && !accepts_full_map_rebind(*base, downstream, sink->exchanges[0].id)) return {};
                if (input.producer->port != sink->exchanges[0].port || input.producer->task_id != old_maps.first_task ||
                        !covers_all_maps(input, old_maps.count)) return {};
                bind_full_map_read(input, new_maps);
                changed = true;
            }
            if (changed) { ++consumers;result.revised_stages.push_back(downstream.id); }
        }
        if (consumers != 1) return {};
    }
    result.snapshot = make_plan_snapshot(std::move(result.plan),result.query_id,base);
    return result;
}

} // namespace lemo
