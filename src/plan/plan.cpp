#include "cspark/plan/plan.hpp"
#include "shuffle_read_analysis.hpp"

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

PhysicalShuffleReadAnalysis analyze_physical_shuffle_reads(const ExecutionPlan &plan,const PlanStage &stage) {
    return plan_analysis_detail::analyze(plan,stage);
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
    // Newly compiled plans store Stages in numbered dependency order. Older
    // plans can retain sparse IDs and use the validated traversal order.
    bool numbered = true;
    for (size_t i = 0; numbered && i < plan.stages.size(); ++i) {
        const auto &stage = plan.stages[i];
        numbered = stage.id == i;
        for (const auto &task : stage.tasks)
            for (const auto &input : task.inputs)
                if (input.producer && input.producer->stage_id >= stage.id) numbered = false;
    }
    for (size_t i = 0; i < order.size(); ++i) {
        const auto &stage = numbered ? plan.stages[i] : *std::find_if(plan.stages.begin(),
            plan.stages.end(), [&](const auto &s) { return s.id == order[i]; });
        const auto id = stage.id;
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
