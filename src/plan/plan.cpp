#include "cspark/plan/plan.hpp"

#include <algorithm>
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <set>
#include <map>
#include <tuple>

namespace cspark {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw std::runtime_error("execution plan: " + message);
}
}

PhysicalShuffleReadAnalysis analyze_physical_shuffle_reads(const ExecutionPlan &plan, const PlanStage &stage) {
    PhysicalShuffleReadAnalysis result;
    if (!stage.native_fragment || stage.table_output) return result;
    struct Member { const PlanTask *task; std::set<uint32_t> buckets; };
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
                region_compatible = std::all_of(region.nodes.begin(), region.nodes.end(), [&](const auto &node) {
                    const auto &part = node.fragment; const auto scope = part.partitioning.scope;
                    // PartialWindow retains candidates only; the final Window/Filter
                    // recomputes ranks after the unchanged output Exchange.
                    const bool compatible = !part.partition_pairs && !part.topn && !part.range && part.output_lineage.empty() &&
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
                actual.insert(input->partition);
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
        group.members.push_back({&task,std::move(owned)});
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
            group.tasks.push_back(member.task->id); group.boundaries.push_back(*member.buckets.rbegin()+1);
            if (member.buckets.size() > 1) group.revision = 1;
        }
        if (!complete || group.boundaries.back() != group.buckets) {
            for (const auto &member : value.members) result.skipped.emplace(member.task->id,"incomplete-branch-bucket-domain");
        } else result.groups.push_back(std::move(group));
    }
    return result;
}

void validate_plan_header(const ExecutionPlan &plan) {
    require(plan.partition_count > 0 && plan.partition_count <= 10000 &&
            plan.partition_rule == PartitionRule::DuckDBHash, "unsupported partition specification");
    for (const auto &snapshot : plan.snapshots)
        require(!snapshot.table_id.empty() && snapshot.catalog_revision > 0 && snapshot.snapshot_id >= 0 &&
                !snapshot.metadata_uri.empty(), "invalid source snapshot reference");
}

std::vector<uint32_t> validate_plan(const ExecutionPlan &plan) {
    validate_plan_header(plan);
    return validate_typed_execution_plan(plan);
}

static std::string describe_plan_impl(const ExecutionPlan &plan, const std::vector<uint32_t> &order,
    const ExecutionPlanSnapshot *definition = nullptr) {
    std::ostringstream out;
    out << "CSPARK_PLAN 1\npartitions " << plan.partition_count << "\nrule " << "duckdb_hash_2_0_0" << "\nresult_stage " << plan.result_stage << '\n';
    if (!plan.strategy_reason.empty()) out << "strategy " << std::quoted(plan.strategy_reason) << '\n';
    for (const auto &snapshot : plan.snapshots)
        out << "source_snapshot " << std::quoted(snapshot.table_id) << ' ' << snapshot.catalog_revision << ' '
            << snapshot.snapshot_id << ' ' << std::quoted(snapshot.metadata_uri) << '\n';
    out << "result_sql " << std::quoted("SELECT * FROM input") << '\n';
    for (auto id : order) {
        const auto &stage = *std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        if (stage.table_output) out << "table_output port " << stage.table_output->port << " schema "
            << std::quoted(describe_schema(stage.table_output->schema)) << '\n';
        out << "stage " << id;
        if (stage.native_fragment) {
            auto protocol=definition ? definition->task_base(stage.id,0)->required_protocol() : native_task_protocol(*stage.native_fragment);
            std::map<uint32_t,std::shared_ptr<const StageTaskBase>> bases;
            for (const auto &task : stage.tasks) {
                auto base = bases.find(task.native_variant);
                if (base == bases.end()) base = bases.emplace(
                    task.native_variant,definition ? definition->task_base(stage.id,task.native_variant) :
                        std::make_shared<const StageTaskBase>(stage,task.native_variant)).first;
                protocol = std::max(protocol,required_task_protocol(
                    base->second->bind(task,{"explain",stage.id,task.id,0},"/explain")));
            }
            out << " native_fragment\nformat " << stage.native_fragment->format_version
                << " scope " << unsigned(stage.native_fragment->partitioning.scope) << '\n'
                << "required_task_protocol " << protocol << '\n';
        }
        if(stage.native_fragment && stage.native_fragment->topn) {
            const auto &topn=*stage.native_fragment->topn;
            out << "topn " << (topn.role==NativeTopNRole::Local?"local":"global")
                << " limit " << topn.limit << " offset " << topn.offset << '\n';
            for(const auto &key:topn.keys)out << "topn_key " << key.column_index << " descending " << key.descending
                << " nulls_first " << key.nulls_first << '\n';
        }
        for (const auto &read : stage.shuffle_reads) {
            out << "shuffle_read_group " << read.id << " revision " << read.revision << " buckets " << read.buckets << " tasks " << read.tasks.size() << '\n';
            for (const auto &input : read.inputs) out << "shuffle_read_input " << input.port << " exchange " << input.exchange << '\n';
            out << "shuffle_read_boundaries"; for (auto boundary : read.boundaries) out << ' ' << boundary; out << '\n';
        }
        if (stage.native_fragment && stage.shuffle_reads.empty() && !stage.physical_read) {
            const auto analysis = definition ? definition->shuffle_read_analysis(stage.id) : analyze_physical_shuffle_reads(plan,stage);
            std::set<std::string> reasons; for (const auto &entry : analysis.skipped) reasons.insert(entry.second);
            for (const auto &reason : reasons) out << "shuffle_read_skipped " << reason << '\n';
        }
        for (const auto &exchange : stage.exchanges) {
            out << "exchange " << exchange.id << " output_port " << exchange.port
            << " kind " << unsigned(exchange.kind) << " buckets " << exchange.buckets << " key_field " << exchange.single_key();
            for (auto key : exchange.key_fields) out << " key " << key;
            out << '\n';
        }
        for (const auto &task : stage.tasks) {
            out << "task " << task.id << '\n';
            if (task.native_variant) out << "native_variant " << task.native_variant << '\n';
            if (task.partition_id) out << "logical_partition " << *task.partition_id << '\n';
            for (const auto &port : task.input_ports) {
                out << "read_port " << port.port << " kind " << unsigned(port.kind) << " exchange " << port.exchange;
                if(port.read_group)out << " dependency_group " << *port.read_group;
                out << '\n';
                for (auto index : port.inputs) {
                    const auto &input = task.inputs.at(index);
                    if (input.producer) out << "producer " << input.producer->stage_id << ' ' << input.producer->task_id << ' '
                        << input.producer->port << ' ' << input.producer->partition << '\n';
                    else if (input.empty) out << "empty_source\n";
                    else out << "source " << std::quoted(input.uri) << '\n';
                    if (input.range) out << "rows " << input.range->begin << ' ' << input.range->end << '\n';
                }
            }
            for (const auto &port : task.output_ports) out << "output_port " << port.port << " layout " << unsigned(port.layout)
                << " buckets " << port.buckets << " partition " << port.partition << " key_field " << port.single_key() << '\n';
        }
        continue;

    }
    return out.str();
}

std::string describe_plan(const ExecutionPlan &plan) {
    return describe_plan_impl(plan,validate_plan(plan));
}
std::string describe_plan(const ExecutionPlanSnapshot &plan) {
    return describe_plan_impl(plan.plan(),plan.topological_order(),&plan);
}
} // namespace cspark
