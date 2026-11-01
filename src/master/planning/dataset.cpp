#include "cspark/master/planning.hpp"
#include "cspark/plan/partition_keys.hpp"

#include <map>
#include <algorithm>
#include <set>
#include <stdexcept>
#include <limits>
#include <tuple>
#include <array>
#include <functional>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
bool remap_consumer_chain(const ExecutionPlan &plan, CoalescedResultPlan &result) {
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
        if (!child || child->operation != TaskOperation::LocalPlan || !child->exchanges.empty()) return false;
        const bool native_row = child->native_fragment &&
            child->native_fragment->partitioning.scope == NativePartitionScope::RowLocal && child->native_fragment->sources.size() == 1;
        if (!native_row && (!child->local_plan || child->local_plan->inputs.size() != 1 || child->local_plan->outputs.size() != 1)) return false;
        if (!native_row) for (const auto &node : child->local_plan->nodes)
            if (node.kind != LocalNodeKind::Input && node.kind != LocalNodeKind::Filter && node.kind != LocalNodeKind::Project) return false;
        std::map<uint32_t, std::vector<const PlanTask *>> grouped;
        std::set<uint32_t> seen;
        for (const auto &t : child->tasks) {
            if (t.local_plan || t.inputs.size() != 1 || !t.inputs[0].producer || t.inputs[0].producer->stage_id != current ||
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
std::optional<CoalescedResultPlan> coalesce_result_partitions(const ExecutionPlan &plan,
    const Materialization &producer, uint64_t target_bytes) {
    return coalesce_stage_partitions(plan, plan.result_stage, producer, target_bytes);
}
std::optional<CoalescedResultPlan> coalesce_shuffle_reads(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, const Materialization *secondary, uint64_t target_bytes, std::string *reason) {
    validate_plan(plan);
    auto skip = [&](const char *value) -> std::optional<CoalescedResultPlan> { if (reason) *reason = value; return {}; };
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
            auto manifest = manifests.emplace(identity.task_id,ResultManifest{identity,parent->operation,{}});
            require(manifest.first->second.identity == identity,"mixed adaptive producer attempts");
            manifest.first->second.outputs.push_back(block.output);
            require(sizes.emplace(Block{parent->id,identity.task_id,block.output.port,block.output.partition},block.output.bytes).second,
                "duplicate adaptive block");
        }
        std::vector<ResultManifest> selected; for (const auto &entry : manifests) selected.push_back(entry.second);
        const auto checked = summarize_stage(plan,source->statistics.query_id,source->statistics.plan_sha256,parent->id,selected);
        require(checked.selected == source->statistics.selected && encode_stage_statistics(checked) == encode_stage_statistics(source->statistics),
            "adaptive statistics differ from complete selected blocks");
    }
    CoalescedResultPlan result{plan,producer.statistics.stage_id,producer.generation,producer.statistics.query_id,
        producer.statistics.plan_sha256,producer.statistics.selected,{}};
    result.target_bytes = target_bytes; result.consumer_stage = stage_id; result.revised_stages = {stage_id};
    if (secondary) result.secondary_source = AdaptiveSourceBinding{secondary->statistics.stage_id,secondary->generation,secondary->statistics.selected};
    auto &updated = *std::find_if(result.plan.stages.begin(),result.plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    std::map<uint32_t,const PlanTask *> originals;
    for (const auto &task : sink->tasks) originals.emplace(task.id,&task);
    std::map<uint32_t,std::vector<uint32_t>> merges;
    std::set<uint32_t> removed;
    bool changed = false;
    for (auto &read : updated.shuffle_reads) {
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
                    const auto found = sizes.find(Block{ref.stage_id,ref.task_id,ref.port,ref.partition});
                    require(found != sizes.end() && found->second <= UINT64_MAX-size,"missing/oversized adaptive input");
                    size += found->second;
                }
            }
            bytes.push_back(size);
        }
        if (!applicable || !uses_primary) continue;
        const auto splits = coalesce_shuffle_boundaries(bytes,target_bytes,std::min<uint64_t>(target_bytes,1024*1024));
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
                    if (!unique.emplace(ref.stage_id,ref.task_id,ref.port,ref.partition).second) continue;
                    port.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(value);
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
                            input.producer->task_id = mapping.at(input.producer->task_id); revised = true;
                        }
                        if (input.producer) {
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
    validate_plan(result.plan);
    if (reason) *reason = "selected-read-groups";
    return result;
}

std::optional<CoalescedResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, uint64_t target_bytes) {
    const auto general = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == stage_id;});
    if (general != plan.stages.end() && !general->shuffle_reads.empty()) return coalesce_shuffle_reads(plan,stage_id,producer,nullptr,target_bytes);
    validate_plan(plan);
    for (const auto &stage : plan.stages) if (stage.table_output) return {};
    // Producers and unrelated branches remain unchanged. Only stages whose
    // task domains are merged must use the proven common fragment.
    require(target_bytes > 0, "zero adaptive target size");
    require(producer.generation > 0, "unversioned materialization");
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == stage_id; });
    require(sink != plan.stages.end(), "unknown adaptive consumer stage");
    const bool physical = sink->native_fragment && sink->physical_read && !sink->physical_read->revision;
    if (sink->operation != TaskOperation::LocalPlan || sink->tasks.size() < 2 || !sink->exchanges.empty()) return {};
    if (!physical && (!sink->local_plan || sink->local_plan->inputs.size() != 1 || sink->local_plan->outputs.size() != 1)) return {};
    for (const auto &task : sink->tasks) if (task.local_plan) return {};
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
    // Row-wise chains preserve bag union. A grouped aggregate may cross bucket
    // boundaries only when equality of its grouping key implies the same hash
    // bucket. Reject pre-aggregation projections/re-keying and global aggregates.
    if (!physical) for (const auto &node : sink->local_plan->nodes) {
        if (node.kind == LocalNodeKind::LeftMarkJoin || node.kind == LocalNodeKind::LeftSemiJoin || node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::ScalarSubquery || node.kind == LocalNodeKind::GroupingSets || node.kind == LocalNodeKind::UnionAll || node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll || is_window_node(node.kind) || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin) return {};
        if(node.kind==LocalNodeKind::LocalTopK)return {};
        if (node.kind != LocalNodeKind::Aggregate) continue;
        if (!shuffled || node.expressions.size() != 1 || node.expressions[0]->kind != ExpressionKind::Column ||
            !exchange->key_fields.empty() || node.expressions[0]->column_id != exchange->key_field) return {};
        auto child = node.children.front();
        while (true) {
            const auto input = std::find_if(sink->local_plan->nodes.begin(), sink->local_plan->nodes.end(), [&](const auto &n) { return n.id == child; });
            if (input->kind == LocalNodeKind::Input) break;
            if (input->kind != LocalNodeKind::Filter) return {};
            child = input->children.front();
        }
    }
    std::map<uint32_t, ResultManifest> manifests;
    using Block = std::tuple<uint32_t, uint32_t, uint32_t>;
    std::map<Block, uint64_t> sizes;
    for (const auto &block : producer.blocks) {
        const auto &identity = block.producer;
        auto inserted = manifests.emplace(identity.task_id, ResultManifest{identity, parent->operation, {}});
        require(inserted.first->second.identity == identity, "mixed adaptive producer attempts");
        inserted.first->second.outputs.push_back(block.output);
        require(sizes.emplace(Block{identity.task_id, block.output.port, block.output.partition}, block.output.bytes).second,
            "duplicate adaptive block");
    }
    std::vector<ResultManifest> selected;
    for (const auto &entry : manifests) selected.push_back(entry.second);
    const auto checked = summarize_stage(plan, producer.statistics.query_id, producer.statistics.plan_sha256, parent->id, selected);
    require(checked.selected == producer.statistics.selected &&
        encode_stage_statistics(checked) == encode_stage_statistics(producer.statistics), "adaptive statistics differ from complete blocks");
    CoalescedResultPlan result{plan, parent->id, producer.generation, checked.query_id, checked.plan_sha256, checked.selected, {}};
    result.target_bytes = target_bytes;
    result.consumer_stage = stage_id;
    result.revised_stages.push_back(stage_id);
    auto &tasks = std::find_if(result.plan.stages.begin(), result.plan.stages.end(), [&](const auto &s) { return s.id == sink->id; })->tasks;
    std::set<uint32_t> physical_splits;
    if (physical) {
        std::vector<uint64_t> partition_bytes;
        for (const auto &original : sink->tasks) {
            uint64_t size = 0;
            for (const auto &input : original.inputs) {
                if (!input.producer || input.producer->stage_id != parent->id || input.producer->port != source_port) return {};
                const auto &ref = *input.producer;
                const auto found = sizes.find(Block{ref.task_id, ref.port, ref.partition});
                require(found != sizes.end() && found->second <= UINT64_MAX - size, "missing or oversized adaptive input");
                size += found->second;
            }
            partition_bytes.push_back(size);
        }
        const auto boundaries = coalesce_shuffle_boundaries(partition_bytes, target_bytes, std::min<uint64_t>(target_bytes, 1024 * 1024));
        physical_splits.insert(boundaries.begin(), boundaries.end());
        // Select the physical read revision before expanding its Task domain.
        auto &read = *std::find_if(result.plan.stages.begin(), result.plan.stages.end(),
            [&](const auto &s) { return s.id == sink->id; })->physical_read;
        ++read.revision; read.boundaries = boundaries;
    }
    tasks.clear();
    uint64_t bytes = 0;
    PlanTask task;
    std::vector<uint32_t> group;
    const auto flush = [&] {
        if (group.empty()) return;
        tasks.push_back(std::move(task)); result.task_groups.push_back(std::move(group));
        group.clear(); bytes = 0;
    };
    for (const auto &original : sink->tasks) {
        if (original.input_ports.size() != 1 || original.input_ports[0].kind != first.input_ports[0].kind ||
            original.input_ports[0].exchange != first.input_ports[0].exchange || original.input_ports[0].port != first.input_ports[0].port ||
            original.output_ports.size() != 1 || original.output_ports[0].layout != OutputLayout::Single ||
            original.output_ports[0].buckets != 1 || original.output_ports[0].partition != 0 ||
            original.output_ports[0].port != first.output_ports[0].port) return {};
        uint64_t input_bytes = 0;
        for (const auto &input : original.inputs) {
            if (!input.producer || input.producer->stage_id != parent->id || input.producer->port != source_port) return {};
            const auto &ref = *input.producer;
            const auto found = sizes.find(Block{ref.task_id, ref.port, ref.partition});
            require(found != sizes.end() && found->second <= UINT64_MAX - input_bytes, "missing or oversized adaptive input");
            input_bytes += found->second;
        }
        if (physical && task.inputs.size() + original.inputs.size() > 10000 && !physical_splits.count(original.id)) return {};
        if (!group.empty() && (physical ? physical_splits.count(original.id) != 0 :
            (input_bytes > target_bytes || bytes > target_bytes - input_bytes || task.inputs.size() + original.inputs.size() > 10000))) flush();
        if (group.empty()) {
            task = original; task.inputs.clear(); task.input_ports[0].inputs.clear();
        }
        for (const auto &input : original.inputs) {
            task.input_ports[0].inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(input);
        }
        group.push_back(original.id);
        bytes = input_bytes > UINT64_MAX - bytes ? UINT64_MAX : bytes + input_bytes;
    }
    flush();
    if (tasks.size() == sink->tasks.size()) return {};
    if (!remap_consumer_chain(plan, result)) return {};
    validate_plan(result.plan);
    return result;
}
namespace {
struct JoinReadProof {
    using Block = std::tuple<uint32_t, uint32_t, uint32_t>;
    const PlanStage *stage = nullptr;
    std::array<std::map<Block, uint64_t>, 2> sizes;
    std::array<uint32_t, 2> ports{}, exchanges{}, parents{};
    std::map<uint32_t, uint64_t> task_bytes;
    std::optional<NativeAdaptiveJoinProof> native;
};
std::optional<JoinReadProof> join_read_proof(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &left, const Materialization &right, const NativeAdaptiveInspector &inspector = {}) {
    validate_plan(plan);
    for(const auto &stage:plan.stages) {
        if(stage.table_output) return {};
        for(const auto &task:stage.tasks)if(task.local_plan)return {};
    }
    require(left.generation > 0 && right.generation > 0, "unversioned Join materialization");
    require(left.statistics.query_id == right.statistics.query_id && left.statistics.plan_sha256 == right.statistics.plan_sha256,
        "Join materializations belong to different query plans");
    const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == stage_id; });
    require(stage != plan.stages.end(), "unknown adaptive Join stage");
    if (stage->operation != TaskOperation::LocalPlan || stage->tasks.empty()) return {};
    std::optional<NativeAdaptiveJoinProof> native;
    if(stage->native_fragment) {
        if (has_native_partition_domains(*stage)) return {};
        if(stage_id!=plan.result_stage || !stage->exchanges.empty() || !inspector ||
            stage->native_fragment->partitioning.scope!=NativePartitionScope::HashJoin)return {};
        native=inspector(*stage->native_fragment);if(!native)return {};
        const auto &old=*stage->native_fragment;const auto &replacement=native->broadcast_fragment;
        require(native->probe_port && native->build_port && native->probe_port!=native->build_port &&
            native->probe_key.port==native->probe_port && native->build_key.port==native->build_port,
            "native adaptive Join roles/keys mismatch");
        require(replacement.partitioning==NativePartitionContract{NativePartitionScope::BroadcastJoin,old.partitioning.keys,
            NativeBroadcastJoin{native->build_port,native->probe_port}} && replacement.join_keys,
            "native adaptive Broadcast contract mismatch");
        auto restored=replacement;restored.partitioning=old.partitioning;restored.format_version=old.format_version;restored.join_keys=old.join_keys;
        require(encode_native_task_fragment(restored)==encode_native_task_fragment(old),"native adaptive computation changed");
        const auto &skew=native->skew_fragment;
        require(skew.partitioning==NativePartitionContract{NativePartitionScope::SkewJoin,old.partitioning.keys,{}} && skew.join_keys && skew.format_version==18,
            "native adaptive skew contract mismatch");
        restored=skew;restored.partitioning=old.partitioning;restored.format_version=old.format_version;restored.join_keys=old.join_keys;
        require(encode_native_task_fragment(restored)==encode_native_task_fragment(old),"native adaptive skew computation changed");
    } else if(!stage->local_plan || stage->local_plan->inputs.size()!=2 || stage->local_plan->outputs.size()!=1)return {};
    const LocalPlanNode *join = nullptr;
    Expression condition;
    if(!native) {
        for (const auto &node : stage->local_plan->nodes) {
            if (node.kind == LocalNodeKind::ScalarSubquery || node.kind == LocalNodeKind::GroupingSets || node.kind == LocalNodeKind::UnionAll || node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll || is_window_node(node.kind) || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin) return {};
            if (node.kind == LocalNodeKind::InnerJoin) { if (join) return {}; join = &node; }
        }
        if (!join || !join->predicate || (*join->predicate)->kind != ExpressionKind::Compare || (*join->predicate)->name != "=") return {};
        // The output must depend solely on the Join through unary operators.
        // This makes replacing its right read semantics-preserving even when the
        // unchanged task also aggregates, emits an Exchange, or has later consumers.
        auto root = stage->local_plan->outputs[0].node;
        while (root != join->id) {
            const auto node = std::find_if(stage->local_plan->nodes.begin(), stage->local_plan->nodes.end(), [&](const auto &n) { return n.id == root; });
            if (node->children.size() != 1 || (node->kind != LocalNodeKind::Filter && node->kind != LocalNodeKind::Project &&
                node->kind != LocalNodeKind::Aggregate)) return {};
            root = node->children[0];
        }
        condition=*join->predicate;
        if (condition->children.size() != 2 || condition->children[0]->kind != ExpressionKind::Column || condition->children[1]->kind != ExpressionKind::Column ||
            condition->children[0]->relation_id == condition->children[1]->relation_id) return {};
    }
    JoinReadProof proof; proof.stage = &*stage;proof.native=native;
    auto &sizes = proof.sizes;
    auto &ports = proof.ports; auto &exchanges = proof.exchanges; auto &parents = proof.parents;
    uint32_t buckets = 0;
    std::optional<DataType> key_type;
    const std::array<const Materialization *, 2> views{{&left, &right}};
    for (uint32_t side = 0; side < 2; ++side) {
        if(native)ports[side]=side?native->build_port:native->probe_port;
        else {
            auto child = join->children[side];
            while (true) {
                const auto node = std::find_if(stage->local_plan->nodes.begin(), stage->local_plan->nodes.end(), [&](const auto &n) { return n.id == child; });
                if (node->kind == LocalNodeKind::Input) { ports[side] = node->input_port; break; }
                if (node->kind != LocalNodeKind::Filter) return {};
                child = node->children.front();
            }
        }
        const auto read = std::find_if(stage->tasks[0].input_ports.begin(), stage->tasks[0].input_ports.end(), [&](const auto &p) { return p.port == ports[side]; });
        if (read == stage->tasks[0].input_ports.end() || read->kind != PartitionReadKind::Shuffle) return {};
        exchanges[side] = read->exchange;
        parents[side] = views[side]->statistics.stage_id;
        const auto parent = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == parents[side]; });
        require(parent != plan.stages.end(), "unknown Join materialization stage");
        const auto exchange = std::find_if(parent->exchanges.begin(), parent->exchanges.end(), [&](const auto &e) { return e.id == exchanges[side]; });
        if (exchange == parent->exchanges.end() || exchange->kind != ExchangeKind::Hash || (side && exchange->buckets != buckets)) return {};
        buckets = exchange->buckets;
        DataType type;
        if(native) {
            const auto key=side?native->build_key:native->probe_key;
            if(!exchange->key_fields.empty() || key.field!=exchange->key_field)return {};
            const auto source=std::find_if(stage->native_fragment->sources.begin(),stage->native_fragment->sources.end(),[&](const auto &s){return s.port==key.port;});
            require(source!=stage->native_fragment->sources.end(),"native adaptive source missing");
            const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==key.field;});
            require(field!=source->schema.end(),"native adaptive key missing");type=field->type;
        } else {
            const auto key=condition->children[0]->relation_id==side?condition->children[0]:condition->children[1];
            if(!exchange->key_fields.empty() || key->relation_id!=side || key->column_id!=exchange->key_field)return {};type=key->type;
        }
        if(key_type && !(*key_type==type))return {};key_type=type;
        std::map<uint32_t, ResultManifest> manifests;
        for (const auto &block : views[side]->blocks) {
            auto inserted = manifests.emplace(block.producer.task_id, ResultManifest{block.producer, parent->operation, {}});
            require(inserted.first->second.identity == block.producer, "mixed Join producer attempts");
            inserted.first->second.outputs.push_back(block.output);
            require(sizes[side].emplace(JoinReadProof::Block{block.producer.task_id, block.output.port, block.output.partition}, block.output.bytes).second,
                "duplicate Join materialization block");
        }
        std::vector<ResultManifest> selected;
        for (const auto &entry : manifests) selected.push_back(entry.second);
        const auto checked = summarize_stage(plan, views[side]->statistics.query_id, views[side]->statistics.plan_sha256, parent->id, selected);
        require(encode_stage_statistics(checked) == encode_stage_statistics(views[side]->statistics), "Join statistics differ from complete blocks");
    }
    for (const auto &task : stage->tasks) {
        if (task.input_ports.size() != 2) return {};
        uint64_t bytes = 0;
        std::array<std::set<uint32_t>, 2> buckets_read;
        for (uint32_t side = 0; side < 2; ++side) {
            const auto read = std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == ports[side]; });
            if (read == task.input_ports.end() || read->kind != PartitionReadKind::Shuffle || read->exchange != exchanges[side]) return {};
            for (auto index : read->inputs) {
                const auto &ref = *task.inputs[index].producer;
                if (ref.stage_id != parents[side]) return {};
                const auto block = sizes[side].find(JoinReadProof::Block{ref.task_id, ref.port, ref.partition});
                require(block != sizes[side].end() && block->second <= UINT64_MAX - bytes, "missing or oversized Join input");
                bytes += block->second; buckets_read[side].insert(ref.partition);
            }
        }
        if (buckets_read[0] != buckets_read[1]) return {};
        proof.task_bytes.emplace(task.id, bytes);
    }
    return proof;
}
std::optional<CoalescedResultPlan> coalesce_join_impl(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &left, const Materialization &right, uint64_t target_bytes,
    const std::optional<JoinReadProof> &proof) {
    require(target_bytes > 0, "zero Join coalescing target");
    if (!proof) return {};
    const auto stage = proof->stage;
    if (stage->tasks.size() < 2 || !stage->exchanges.empty()) return {};
    if(stage->local_plan)for (const auto &node : stage->local_plan->nodes) if (node.kind == LocalNodeKind::Aggregate) return {};
    const auto &ports = proof->ports;
    CoalescedResultPlan result{plan, left.statistics.stage_id, left.generation, left.statistics.query_id,
        left.statistics.plan_sha256, left.statistics.selected, {}};
    result.consumer_stage = stage_id; result.target_bytes = target_bytes; result.revised_stages = {stage_id};
    result.secondary_source = AdaptiveSourceBinding{right.statistics.stage_id, right.generation, right.statistics.selected};
    auto &tasks = std::find_if(result.plan.stages.begin(), result.plan.stages.end(), [&](const auto &s) { return s.id == stage_id; })->tasks;
    tasks.clear();
    PlanTask merged; std::vector<uint32_t> group; uint64_t bytes = 0;
    const auto flush = [&] {
        if (group.empty()) return;
        tasks.push_back(std::move(merged)); result.task_groups.push_back(std::move(group)); group.clear(); bytes = 0;
    };
    for (const auto &task : stage->tasks) {
        if (task.input_ports.size() != 2 || task.output_ports.size() != 1 || task.output_ports[0].layout != OutputLayout::Single ||
            task.output_ports[0].buckets != 1 || task.output_ports[0].partition != 0) return {};
        const auto task_bytes = proof->task_bytes.at(task.id);
        std::array<const PlanInputPort *, 2> reads{};
        for (uint32_t side = 0; side < 2; ++side)
            reads[side] = &*std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == ports[side]; });
        if (!group.empty() && (task_bytes > target_bytes || bytes > target_bytes - task_bytes || merged.inputs.size()+task.inputs.size()>10000)) flush();
        if (group.empty()) {
            merged = task; merged.inputs.clear(); merged.input_ports.clear();
            for (uint32_t side = 0; side < 2; ++side) { auto port = *reads[side]; port.inputs.clear(); merged.input_ports.push_back(std::move(port)); }
        }
        for (uint32_t side = 0; side < 2; ++side) for (auto index : reads[side]->inputs) {
            merged.input_ports[side].inputs.push_back(static_cast<uint32_t>(merged.inputs.size())); merged.inputs.push_back(task.inputs[index]);
        }
        group.push_back(task.id); bytes = task_bytes > UINT64_MAX-bytes ? UINT64_MAX : bytes+task_bytes;
    }
    flush();
    if (tasks.size() == stage->tasks.size() || !remap_consumer_chain(plan, result)) return {};
    validate_plan(result.plan);
    return result;
}
std::optional<CoalescedResultPlan> broadcast_join_impl(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &left, const Materialization &right, uint64_t max_bytes,
    const std::optional<JoinReadProof> &binding) {
    require(max_bytes > 0, "zero adaptive broadcast limit");
    if (!binding) return {};
    const auto stage = binding->stage;
    if (stage->tasks.size() < 2) return {}; // No distribution benefit for one consumer.
    const auto port = binding->ports[1];
    const auto read = std::find_if(stage->tasks[0].input_ports.begin(), stage->tasks[0].input_ports.end(), [&](const auto &p) { return p.port == port; });
    const auto output_port = stage->tasks[0].inputs[read->inputs[0]].producer->port;
    uint64_t bytes = 0, rows = 0;
    std::vector<PlanInput> blocks;
    for (const auto &block : right.blocks) if (block.output.port == output_port) {
        if (block.output.bytes > max_bytes - bytes || block.output.rows > 100000 - rows) return {};
        bytes += block.output.bytes; rows += block.output.rows;
        PlanInput input; input.producer = ProducerPartition{block.producer.stage_id, block.producer.task_id, block.output.partition, block.output.port};
        blocks.push_back(std::move(input));
    }
    if (blocks.empty() || bytes > (64ULL * 1024 * 1024) / stage->tasks.size()) return {};
    std::sort(blocks.begin(), blocks.end(), [](const auto &a, const auto &b) {
        return std::tie(a.producer->task_id,a.producer->partition) < std::tie(b.producer->task_id,b.producer->partition);
    });
    CoalescedResultPlan decision{plan, left.statistics.stage_id, left.generation, left.statistics.query_id,
        left.statistics.plan_sha256, left.statistics.selected, {}};
    decision.consumer_stage = stage_id;
    decision.secondary_source = AdaptiveSourceBinding{right.statistics.stage_id, right.generation, right.statistics.selected};
    decision.broadcast_right = true; decision.target_bytes = max_bytes;
    decision.revised_stages = {stage_id};
    size_t total_inputs = 0;
    for (const auto &other : plan.stages) if (other.id != stage_id)
        for (const auto &task : other.tasks) total_inputs += task.inputs.size();
    auto &updated = *std::find_if(decision.plan.stages.begin(), decision.plan.stages.end(), [&](const auto &s) { return s.id == stage_id; });
    const bool native_binding=bool(binding->native);
    if(native_binding)updated.native_fragment=binding->native->broadcast_fragment;
    for (auto &task : updated.tasks) {
        const auto original = task.inputs; task.inputs.clear();
        for (auto &binding : task.input_ports) {
            const auto indices = binding.inputs; binding.inputs.clear();
            if (binding.port == port) {
                binding.kind = PartitionReadKind::Broadcast;
                for (const auto &block : blocks) { binding.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(block); }
            } else {
                if(native_binding){binding.kind=PartitionReadKind::Narrow;binding.exchange=0;}
                for (auto index : indices) { binding.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(original.at(index)); }
            }
        }
        if (task.inputs.size() > 10000) return {};
        total_inputs += task.inputs.size();
        if (total_inputs > 100000) return {}; // An optimization must not exceed the physical-plan metadata budget.
        decision.task_groups.push_back({task.id});
    }
    validate_plan(decision.plan);
    return decision;
}
std::optional<CoalescedResultPlan> split_skew_join_impl(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &left, const Materialization &right, uint64_t target_bytes, bool paired, bool remap,
    const std::optional<JoinReadProof> &proof) {
    require(target_bytes > 0, "zero skew split target");
    if (!proof || (!remap && (stage_id != plan.result_stage || !proof->stage->exchanges.empty()))) return {};
    const auto &stage = *proof->stage;
    if (stage.local_plan) for (const auto &node : stage.local_plan->nodes) if (node.kind == LocalNodeKind::Aggregate) return {};
    const auto read_for = [&](const PlanTask &task, uint32_t side) -> const PlanInputPort & {
        return *std::find_if(task.input_ports.begin(), task.input_ports.end(), [&](const auto &p) { return p.port == proof->ports[side]; });
    };
    const auto block_bytes = [&](const PlanInput &input, uint32_t side) {
        const auto &ref = *input.producer;
        return proof->sizes[side].at({ref.task_id, ref.port, ref.partition});
    };
    std::array<std::vector<uint64_t>, 2> weights;
    uint64_t next_id = 0;
    for (const auto &task : stage.tasks) {
        if (task.output_ports.size() != 1 || ((!remap || proof->native) && task.output_ports[0].layout != OutputLayout::Single) ||
            (task.output_ports[0].layout == OutputLayout::Single && task.output_ports[0].partition != 0)) return {};
        std::set<uint32_t> buckets;
        for (uint32_t side = 0; side < 2; ++side) {
            uint64_t bytes = 0;
            for (auto index : read_for(task, side).inputs) {
                buckets.insert(task.inputs[index].producer->partition); bytes += block_bytes(task.inputs[index], side);
            }
            weights[side].push_back(bytes);
        }
        if (buckets.size() != 1) return {};
        next_id = std::max(next_id, uint64_t(task.id) + 1);
    }
    std::array<uint64_t, 2> thresholds{};
    for (uint32_t side = 0; side < 2; ++side) {
        std::sort(weights[side].begin(), weights[side].end());
        const auto median = weights[side][(weights[side].size()-1)/2];
        thresholds[side] = std::max(target_bytes, median > UINT64_MAX/4 ? UINT64_MAX : median*4);
    }
    CoalescedResultPlan decision{plan, left.statistics.stage_id, left.generation, left.statistics.query_id,
        left.statistics.plan_sha256, left.statistics.selected, {}};
    decision.consumer_stage = stage_id; decision.target_bytes = target_bytes; decision.revised_stages = {stage_id};
    decision.secondary_source = AdaptiveSourceBinding{right.statistics.stage_id, right.generation, right.statistics.selected};
    decision.skew_left = !paired; decision.skew_pair = paired && !remap; decision.skew_consumers = remap;
    auto &tasks = std::find_if(decision.plan.stages.begin(), decision.plan.stages.end(), [&](const auto &s) { return s.id == stage_id; })->tasks;
    tasks.clear();
    if (proof->native) {
        auto revised=std::find_if(decision.plan.stages.begin(),decision.plan.stages.end(),[&](const auto &s){return s.id==stage_id;});
        revised->native_fragment=proof->native->skew_fragment;
    }
    uint64_t replicated = 0, total_inputs = 0, total_blocks = 0;
    for (const auto &other : plan.stages) for (const auto &task : other.tasks) {
        if (other.id != stage_id) total_inputs += task.inputs.size();
        for (const auto &output : task.output_ports) total_blocks += output.layout == OutputLayout::Hash ? output.buckets : 1;
    }
    for (size_t ordinal = 0; ordinal < stage.tasks.size(); ++ordinal) {
        const auto &original = stage.tasks[ordinal];
        std::array<std::vector<std::vector<PlanInput>>, 2> groups;
        std::array<uint64_t, 2> sizes{};
        for (uint32_t side = 0; side < 2; ++side) {
            std::vector<PlanInput> blocks;
            for (auto index : read_for(original, side).inputs) { blocks.push_back(original.inputs[index]); sizes[side] += block_bytes(blocks.back(), side); }
            std::sort(blocks.begin(), blocks.end(), [](const auto &a, const auto &b) { return a.producer->task_id < b.producer->task_id; });
            // Keep historical left-only v5 decisions byte-for-byte replayable.
            if (sizes[side] > thresholds[side] && (!side || paired)) {
                uint64_t bytes = 0;
                for (const auto &input : blocks) {
                    const auto size = block_bytes(input, side);
                    if (!groups[side].empty() && !groups[side].back().empty() && (size > target_bytes || bytes > target_bytes-size)) {
                        groups[side].push_back({}); bytes = 0;
                    }
                    if (groups[side].empty()) groups[side].push_back({});
                    groups[side].back().push_back(input); bytes += size;
                }
            } else {
                // The original right input order is part of v5 serialization.
                if (side && !paired) { blocks.clear(); for (auto index : read_for(original, side).inputs) blocks.push_back(original.inputs[index]); }
                groups[side].push_back(std::move(blocks));
            }
        }
        if (groups[0].size() > 10000/groups[1].size()) return {};
        const auto pairs = groups[0].size()*groups[1].size(), extra = pairs-1;
        const auto outputs = original.output_ports[0].layout == OutputLayout::Hash ? original.output_ports[0].buckets : 1;
        if (extra > (100000-total_blocks)/outputs || tasks.size()+pairs > 10000) return {};
        const uint64_t limit = (paired ? 256ULL : 64ULL)*1024*1024;
        for (uint32_t side = 0; side < 2; ++side) {
            const auto repeats = groups[1-side].size()-1;
            if (repeats && sizes[side] > (limit-replicated)/repeats) return {};
            replicated += sizes[side]*repeats;
        }
        total_blocks += extra*outputs;
        size_t part = 0;
        for (const auto &left_group : groups[0]) for (const auto &right_group : groups[1]) {
            auto task = original;
            if (part++) { if (next_id > UINT32_MAX) return {}; task.id = static_cast<uint32_t>(next_id++); }
            task.inputs.clear(); task.input_ports.clear();
            for (uint32_t side = 0; side < 2; ++side) {
                auto port = read_for(original, side); port.inputs.clear();
                port.kind = paired ? (side ? PartitionReadKind::SkewPairRight : PartitionReadKind::SkewPairLeft) :
                    (side ? PartitionReadKind::SkewBuild : PartitionReadKind::SkewProbe);
                for (const auto &input : (side ? right_group : left_group)) { port.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(input); }
                task.input_ports.push_back(std::move(port));
            }
            total_inputs += task.inputs.size();
            if (task.inputs.size() > 10000 || total_inputs > 100000 || tasks.size() >= 10000) return {};
            tasks.push_back(std::move(task)); decision.task_groups.push_back({original.id});
        }
    }
    if (tasks.size() == stage.tasks.size()) return {};
    if (remap) {
        std::map<uint32_t, std::vector<uint32_t>> replacements;
        for (size_t i = 0; i < tasks.size(); ++i) replacements[decision.task_groups[i][0]].push_back(tasks[i].id);
        for (auto &consumer : decision.plan.stages) {
            if (consumer.id == stage_id) continue;
            bool changed = false;
            for (auto &task : consumer.tasks) {
                bool expands = false;
                for (const auto &input : task.inputs) if (input.producer && input.producer->stage_id == stage_id)
                    expands |= replacements.at(input.producer->task_id).size() > 1;
                if (!expands) continue;
                if (consumer.operation != TaskOperation::LocalPlan) return {};
                const auto original = task.inputs;
                std::vector<std::vector<uint32_t>> indices(original.size());
                task.inputs.clear();
                for (size_t i = 0; i < original.size(); ++i) {
                    const auto &input = original[i];
                    if (input.producer && input.producer->stage_id == stage_id) {
                        for (auto id : replacements.at(input.producer->task_id)) {
                            auto replacement = input; replacement.producer->task_id = id;
                            indices[i].push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(std::move(replacement));
                        }
                    } else { indices[i].push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(input); }
                }
                for (auto &port : task.input_ports) {
                    const auto original_indices = port.inputs; port.inputs.clear();
                    for (auto index : original_indices) port.inputs.insert(port.inputs.end(), indices[index].begin(), indices[index].end());
                }
                total_inputs += task.inputs.size()-original.size();
                if (task.inputs.size() > 10000 || total_inputs > 100000) return {};
                changed = true;
            }
            if (changed) decision.revised_stages.push_back(consumer.id);
        }
    }
    validate_plan(decision.plan);
    return decision;
}
} // namespace
std::optional<CoalescedResultPlan> coalesce_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes, const NativeAdaptiveInspector &inspector) {
    require(target_bytes > 0, "zero Join coalescing target");
    return coalesce_join_impl(plan, stage, left, right, target_bytes, join_read_proof(plan, stage, left, right, inspector));
}
std::optional<CoalescedResultPlan> broadcast_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t max_bytes, const NativeAdaptiveInspector &inspector) {
    require(max_bytes > 0, "zero adaptive broadcast limit");
    return broadcast_join_impl(plan, stage, left, right, max_bytes, join_read_proof(plan, stage, left, right, inspector));
}
std::optional<CoalescedResultPlan> split_skew_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes, const NativeAdaptiveInspector &inspector) {
    require(target_bytes > 0, "zero skew split target");
    return split_skew_join_impl(plan, stage, left, right, target_bytes, false, false, join_read_proof(plan, stage, left, right, inspector));
}
std::optional<CoalescedResultPlan> split_paired_skew_join_partitions(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes, const NativeAdaptiveInspector &inspector) {
    require(target_bytes > 0, "zero skew split target");
    return split_skew_join_impl(plan, stage, left, right, target_bytes, true, false, join_read_proof(plan, stage, left, right, inspector));
}
std::optional<CoalescedResultPlan> split_skew_join_with_consumers(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization &right, uint64_t target_bytes, const NativeAdaptiveInspector &inspector) {
    require(target_bytes > 0, "zero skew split target");
    return split_skew_join_impl(plan, stage, left, right, target_bytes, true, true, join_read_proof(plan, stage, left, right, inspector));
}
std::optional<CoalescedResultPlan> select_adaptive_plan(const ExecutionPlan &plan, uint32_t stage,
    const Materialization &left, const Materialization *right, AdaptiveOptimizationOptions options, AdaptiveDecisionDiagnostic *diagnostic, const NativeAdaptiveInspector &inspector) {
    AdaptiveDecisionDiagnostic local;auto &trace=diagnostic?*diagnostic:local;trace={};trace.stage=stage;trace.paired=right;
    trace.candidates={{options.skew?AdaptiveCandidateResult::NotReached:AdaptiveCandidateResult::Disabled,
        options.broadcast?AdaptiveCandidateResult::NotReached:AdaptiveCandidateResult::Disabled,
        options.coalesce?AdaptiveCandidateResult::NotReached:AdaptiveCandidateResult::Disabled}};
    const auto consumer = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == stage;});
    if (consumer != plan.stages.end() && !consumer->shuffle_reads.empty()) {
        trace.candidates[0] = trace.candidates[1] = AdaptiveCandidateResult::NotApplicable;
        if (!options.coalesce) return {};
        auto decision = coalesce_shuffle_reads(plan,stage,left,right,64ULL*1024*1024,&trace.coalesce_reason);
        trace.candidates[2] = decision ? AdaptiveCandidateResult::Selected : AdaptiveCandidateResult::NoCandidate;
        return decision;
    }
    if(!right) {
        trace.candidates[0]=trace.candidates[1]=AdaptiveCandidateResult::NotApplicable;
        if(!options.coalesce)return std::nullopt;
        auto decision=coalesce_stage_partitions(plan,stage,left);
        trace.candidates[2]=decision?AdaptiveCandidateResult::Selected:AdaptiveCandidateResult::NoCandidate;return decision;
    }
    // A decision sees one immutable plan and pair of selected materializations.
    // Keep this proof local: a later decision must validate its own generation,
    // selected Attempts and plan again, including a previously rejected shape.
    if (!options.skew && !options.broadcast && !options.coalesce) return std::nullopt;
    const auto proof = join_read_proof(plan, stage, left, *right, inspector);
    if(options.skew) {
        auto decision=split_skew_join_impl(plan,stage,left,*right,64ULL*1024*1024,true,true,proof);
        trace.candidates[0]=decision?AdaptiveCandidateResult::Selected:AdaptiveCandidateResult::NoCandidate;
        if(decision)return decision;
    }
    if (options.broadcast) {if (auto decision = broadcast_join_impl(plan, stage, left, *right, 8ULL*1024*1024, proof)) {
        bool sparse = false;
        if (options.avoid_sparse_broadcast) {
            const auto &consumer = *std::find_if(decision->plan.stages.begin(), decision->plan.stages.end(),
                [&](const auto &s) { return s.id == stage; });
            const auto &task = consumer.tasks.front();
            const auto read = std::find_if(task.input_ports.begin(), task.input_ports.end(),
                [](const auto &p) { return p.kind == PartitionReadKind::Broadcast; });
            const auto port = task.inputs.at(read->inputs.front()).producer->port;
            uint64_t total = 0, nonempty = 0;
            for (const auto &[key, statistics] : right->statistics.port_partitions) if (key.first == port) {
                ++total; nonempty += statistics.rows > 0;
            }
            // Unlike Spark byte statistics, Parquet empty blocks contain headers.
            // Use validated selected row counts; all-empty is not a sparse bag.
            sparse = total && nonempty && static_cast<long double>(nonempty) / total < 0.2L;
        }
        trace.candidates[1]=sparse?AdaptiveCandidateResult::SparseRejected:AdaptiveCandidateResult::Selected;
        if (!sparse) return decision;
    } else trace.candidates[1]=AdaptiveCandidateResult::NoCandidate;}
    if(!options.coalesce)return std::nullopt;
    auto decision=coalesce_join_impl(plan,stage,left,*right,64ULL*1024*1024,proof);
    trace.candidates[2]=decision?AdaptiveCandidateResult::Selected:AdaptiveCandidateResult::NoCandidate;
    return decision;
}
} // namespace cspark
