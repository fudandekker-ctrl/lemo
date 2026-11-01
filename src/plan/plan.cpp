#include "cspark/plan/plan.hpp"

#include <algorithm>
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw std::runtime_error("execution plan: " + message);
}
}

std::vector<uint32_t> validate_plan(const ExecutionPlan &plan) {
    require(plan.partition_count > 0 && plan.partition_count <= 10000 &&
            (plan.partition_rule == PartitionRule::DuckDBHash || plan.partition_rule == PartitionRule::FileRoundRobin), "unsupported partition specification");
    for (const auto &snapshot : plan.snapshots)
        require(!snapshot.table_id.empty() && snapshot.catalog_revision > 0 && snapshot.snapshot_id >= 0 &&
                !snapshot.metadata_uri.empty(), "invalid source snapshot reference");
    return validate_typed_execution_plan(plan);
}

std::string describe_plan(const ExecutionPlan &plan) {
    const auto order = validate_plan(plan);
    std::ostringstream out;
    out << "CSPARK_PLAN 1\npartitions " << plan.partition_count << "\nrule " << (plan.partition_rule == PartitionRule::FileRoundRobin ? "file_round_robin" : "duckdb_hash_2_0_0") << "\nresult_stage " << plan.result_stage << '\n';
    if (!plan.strategy_reason.empty()) out << "strategy " << std::quoted(plan.strategy_reason) << '\n';
    for (const auto &snapshot : plan.snapshots)
        out << "source_snapshot " << std::quoted(snapshot.table_id) << ' ' << snapshot.catalog_revision << ' '
            << snapshot.snapshot_id << ' ' << std::quoted(snapshot.metadata_uri) << '\n';
    out << "result_sql " << std::quoted(plan.result_sql) << '\n';
    for (auto id : order) {
        const auto &stage = *std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        if (stage.table_output) out << "table_output port " << stage.table_output->port << " schema "
            << std::quoted(describe_schema(stage.table_output->schema)) << '\n';
        if (stage.operation == TaskOperation::LocalPlan) {
            out << "stage " << id;
            if (stage.native_fragment) {
                auto protocol=native_task_protocol(*stage.native_fragment);
                for(const auto &task:stage.tasks)protocol=std::max(protocol,required_task_protocol(
                    plan_task_spec(plan,stage,task,{"explain",stage.id,task.id,0},"/explain")));
                out << " native_fragment\nformat " << stage.native_fragment->format_version
                    << " scope " << unsigned(stage.native_fragment->partitioning.scope) << '\n'
                    << "required_task_protocol " << protocol << '\n';
            }
            else out << " local_plan\nfragment " << std::quoted(encode_local_plan(*stage.local_plan)) << '\n';
            if(stage.native_fragment && stage.native_fragment->topn) {
                const auto &topn=*stage.native_fragment->topn;
                out << "topn " << (topn.role==NativeTopNRole::Local?"local":"global")
                    << " limit " << topn.limit << " offset " << topn.offset << '\n';
                for(const auto &key:topn.keys)out << "topn_key " << key.column_index << " descending " << key.descending
                    << " nulls_first " << key.nulls_first << '\n';
            }
            for (const auto &exchange : stage.exchanges) out << "exchange " << exchange.id << " output_port " << exchange.port
                << " kind " << unsigned(exchange.kind) << " buckets " << exchange.buckets << " key_field " << exchange.key_field << '\n';
            for (const auto &task : stage.tasks) {
                out << "task " << task.id << '\n';
                if (task.native_variant) out << "native_variant " << task.native_variant << '\n';
                if (task.partition_id) out << "logical_partition " << *task.partition_id << '\n';
                if(task.local_plan)out << "task_fragment " << std::quoted(encode_local_plan(*task.local_plan)) << '\n';
                for (const auto &port : task.input_ports) {
                    out << "read_port " << port.port << " kind " << unsigned(port.kind) << " exchange " << port.exchange;
                    if(port.read_group)out << " dependency_group " << *port.read_group;
                    out << '\n';
                    for (auto index : port.inputs) {
                        const auto &input = task.inputs.at(index);
                        if (input.producer) out << "producer " << input.producer->stage_id << ' ' << input.producer->task_id << ' '
                            << input.producer->port << ' ' << input.producer->partition << '\n';
                        else if (input.empty) out << "empty_source\n";
                        else out << "source " << std::quoted(input.uri.empty() ? input.file.string() : input.uri) << '\n';
                        if (input.range) out << "rows " << input.range->begin << ' ' << input.range->end << '\n';
                    }
                }
                for (const auto &port : task.output_ports) out << "output_port " << port.port << " layout " << unsigned(port.layout)
                    << " buckets " << port.buckets << " partition " << port.partition << " key_field " << port.key_field << '\n';
            }
            continue;
        }

    }
    return out.str();
}

} // namespace cspark
