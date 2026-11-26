#pragma once
#include "lemo/plan/plan.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <sstream>
#include <type_traits>
namespace lemo::plan_analysis_detail {
template<class Plan,class Stage>
PhysicalShuffleReadAnalysis analyze(const Plan &plan,const Stage &stage) {
    PhysicalShuffleReadAnalysis result;
    if (!stage.native_fragment || stage.table_output) return result;
    using Task=std::decay_t<decltype(stage.tasks.front())>;
    using Handle=std::conditional_t<std::is_reference_v<decltype(stage.tasks.front())>,const Task *,Task>;
    const auto handle=[](const Task &task)->Handle {if constexpr(std::is_pointer_v<Handle>)return &task;else return task;};
    const auto task_id=[](const Handle &task) {if constexpr(std::is_pointer_v<Handle>)return task->id;else return task.id;};
    struct Member { Handle task; std::set<uint32_t> buckets; };
    struct Group { uint32_t buckets = 0; std::vector<PhysicalShuffleReadInput> inputs; std::vector<Member> members; };
    std::map<std::string,Group> groups;
    std::map<uint32_t,bool> region_compatibility;
    std::map<uint32_t,std::string> region_rejections;
    for (const auto &task : stage.tasks) {
        const auto &fragment = plan_native_fragment(stage,task);
        const auto scope = fragment.partitioning.scope;
        bool region_compatible = false;
        if (is_native_region(fragment)) {
            auto cached = region_compatibility.find(task.native_variant);
            if (cached == region_compatibility.end()) {
                const auto computation = checked_stage_computation(stage,task.native_variant);
                const auto &region = *computation->region();
                const bool sort_final=coalescible_sort_final_region(region);
                region_compatible = std::all_of(region.nodes.begin(), region.nodes.end(), [&](const auto &node) {
                    const auto &part = node.fragment; const auto scope = part.partitioning.scope;
                    // PartialWindow retains candidates only; the final Window/Filter
                    // recomputes ranks after the unchanged output Exchange.
                    const bool compatible = !part.partition_pairs && !part.topn && !part.range && (part.output_lineage.empty() || sort_final) &&
                        (scope == NativePartitionScope::RowLocal || scope == NativePartitionScope::HashAggregate ||
                         scope == NativePartitionScope::PartialAggregate || scope == NativePartitionScope::PartialWindow ||
                         scope == NativePartitionScope::HashDistinct ||
                         scope == NativePartitionScope::HashWindow || scope == NativePartitionScope::HashJoin ||
                         scope == NativePartitionScope::BroadcastJoin || scope == NativePartitionScope::MapPipeline);
                    if (!compatible) region_rejections[task.native_variant] =
                        " node=" + std::to_string(node.identity) + " scope=" + std::to_string(unsigned(scope));
                    return compatible;
                });
                cached = region_compatibility.emplace(task.native_variant,region_compatible).first;
            }
            region_compatible = cached->second;
        }
        std::string reason;
        if (fragment.partition_pairs) reason = "partition-pair-read";
        else if (fragment.rank || fragment.topn || fragment.range || !fragment.output_lineage.empty()) reason = "ordering-or-lineage-boundary";
        else if (!region_compatible && scope != NativePartitionScope::RowLocal && scope != NativePartitionScope::HashAggregate &&
            scope != NativePartitionScope::PartialAggregate && scope != NativePartitionScope::PartialWindow &&
            scope != NativePartitionScope::HashDistinct &&
            scope != NativePartitionScope::HashWindow && scope != NativePartitionScope::HashJoin &&
            scope != NativePartitionScope::BroadcastJoin && scope != NativePartitionScope::MapPipeline)
            reason = "unsupported-computation-domain" + region_rejections[task.native_variant];
        std::ostringstream signature; signature << task.native_variant << ' ';
        std::set<uint32_t> owned;
        bool first = true;
        uint32_t buckets = 0;
        std::vector<PhysicalShuffleReadInput> inputs;
        if (reason.empty()) for (const auto &port : task.input_ports) {
            if (port.kind == PartitionReadKind::Broadcast && (region_compatible || native_build_port(fragment.partitioning,port.port))) {
                signature << "build " << port.port << ' ' << port.exchange << ' ' << bool(port.read_group) << ' ' << port.read_group.value_or(0) << ' ';
                for (auto index : port.inputs) {
                    const auto &ref = task.inputs.at(index).producer;
                    if (!ref) { reason = "missing-broadcast-producer"; break; }
                    signature << ref->stage_id << ' ' << ref->task_id << ' ' << ref->port << ' ' << ref->partition << ' ';
                }
                continue;
            }
            if (port.kind != PartitionReadKind::Shuffle || port.inputs.empty()) { reason = "non-shuffle-partition-input"; break; }
            const auto &ref = task.inputs.at(port.inputs.front()).producer;
            if (!ref) { reason = "missing-shuffle-producer"; break; }
            const auto parent = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id == ref->stage_id;});
            if (parent == plan.stages.end()) { reason = "missing-shuffle-producer"; break; }
            const auto exchange = std::find_if(parent->exchanges.begin(),parent->exchanges.end(),[&](const auto &e){
                return e.id == port.exchange && e.port == ref->port && e.kind == ExchangeKind::Hash;
            });
            if (exchange == parent->exchanges.end()) { reason = "non-hash-shuffle"; break; }
            std::set<uint32_t> actual;
            for (auto index : port.inputs) {
                const auto &input = task.inputs.at(index).producer;
                if (!input || input->stage_id != parent->id || input->port != exchange->port) {reason = "mixed-shuffle-producers";break;}
                const auto &entry = task.inputs.at(index);
                const auto end = entry.shuffle ? entry.shuffle->bucket_end : input->partition + 1;
                for (auto bucket = input->partition; bucket < end; ++bucket) actual.insert(bucket);
            }
            if (!reason.empty()) break;
            if (!first && (owned != actual || buckets != exchange->buckets)) {reason = "incompatible-input-buckets";break;}
            first = false; owned = std::move(actual); buckets = exchange->buckets;
            signature << port.port << ' ' << port.exchange << ' ' << bool(port.read_group) << ' ' << port.read_group.value_or(0) << ' ';
            inputs.push_back({port.port,port.exchange,port.read_group});
        }
        if (reason.empty() && (first || owned.empty())) reason = "no-shuffle-input";
        if (reason.empty() && (*owned.rbegin() >= buckets || *owned.rbegin() - *owned.begin() + 1 != owned.size()))
            reason = "non-contiguous-bucket-domain";
        if (!reason.empty()) { result.skipped.emplace(task.id,std::move(reason)); continue; }
        auto &group = groups[signature.str()]; group.buckets = buckets; group.inputs = std::move(inputs);
        group.members.push_back({handle(task),std::move(owned)});
    }
    uint32_t id = 0;
    for (auto &entry : groups) {
        auto &value = entry.second;
        std::sort(value.members.begin(),value.members.end(),[](const auto &a,const auto &b){return *a.buckets.begin() < *b.buckets.begin();});
        PhysicalShuffleReadGroup group; group.id = ++id; group.buckets = value.buckets; group.inputs = value.inputs;
        group.boundaries.push_back(0);
        bool complete = true;
        for (const auto &member : value.members) {
            if (*member.buckets.begin() != group.boundaries.back()) {complete=false;break;}
            group.tasks.push_back(task_id(member.task)); group.boundaries.push_back(*member.buckets.rbegin()+1);
            if (member.buckets.size() > 1) group.revision = 1;
        }
        if (!complete || group.boundaries.back() != group.buckets) {
            for (const auto &member : value.members) result.skipped.emplace(task_id(member.task),"incomplete-branch-bucket-domain");
        } else result.groups.push_back(std::move(group));
    }
    return result;
}
}
