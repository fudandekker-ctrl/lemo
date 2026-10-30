#include "cspark/plan/plan.hpp"
#include "cspark/storage/uri.hpp"

#include <algorithm>
#include <functional>
#include <iomanip>
#include <map>
#include <set>
#include <tuple>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool value, const std::string &message) {
    if (!value) throw std::runtime_error("execution plan: " + message);
}
std::pair<Schema, Schema> schemas(TaskOperation op) {
    switch (op) {
    case TaskOperation::PartialSum: return {raw_schema(), partial_sum_schema()};
    case TaskOperation::FinalSum: return {partial_sum_schema(), total_schema()};
    case TaskOperation::PartitionRows: return {raw_schema(), raw_schema()};
    case TaskOperation::InnerJoin: return {raw_schema(), joined_schema()};
    case TaskOperation::ScanProject: case TaskOperation::HashProject: case TaskOperation::JoinProject: case TaskOperation::WriteTable: case TaskOperation::BroadcastRows: case TaskOperation::LocalPlan: break;
    }
    throw std::runtime_error("execution plan: unknown operation");
}
const char *operation_name(TaskOperation op) {
    switch (op) {
    case TaskOperation::PartialSum: return "partial_sum";
    case TaskOperation::FinalSum: return "final_sum";
    case TaskOperation::PartitionRows: return "partition_rows";
    case TaskOperation::InnerJoin: return "inner_join";
    case TaskOperation::ScanProject: return "scan_project";
    case TaskOperation::HashProject: return "hash_project";
    case TaskOperation::JoinProject: return "join_project";
    case TaskOperation::WriteTable: return "write_table";
    case TaskOperation::BroadcastRows: return "broadcast_rows";
    case TaskOperation::LocalPlan: return "local_plan";
    }
    throw std::runtime_error("execution plan: unknown operation");
}

}

const char *dataset_input_name(DatasetInputKind kind) {
    switch (kind) {
    case DatasetInputKind::None: return "none";
    case DatasetInputKind::Source: return "source";
    case DatasetInputKind::Narrow: return "narrow";
    case DatasetInputKind::HashExchange: return "hash_exchange";
    case DatasetInputKind::Gather: return "gather";
    }
    throw std::runtime_error("execution plan: unknown dataset dependency");
}

std::vector<uint32_t> validate_plan(const ExecutionPlan &plan) {
    require(plan.partition_count > 0 && plan.partition_count <= 10000 &&
            (plan.partition_rule == PartitionRule::UserIdModuloNullZero || plan.partition_rule == PartitionRule::DuckDBHash || plan.partition_rule == PartitionRule::FileRoundRobin), "unsupported partition specification");
    for (const auto &snapshot : plan.snapshots)
        require(!snapshot.table_id.empty() && snapshot.catalog_revision > 0 && snapshot.snapshot_id >= 0 &&
                !snapshot.metadata_uri.empty(), "invalid source snapshot reference");
    if (std::any_of(plan.stages.begin(), plan.stages.end(), [](const auto &stage) { return stage.operation == TaskOperation::LocalPlan; }))
        return validate_typed_execution_plan(plan);
    require(plan.result_port == 0, "result port on legacy plan");
    for (const auto &stage : plan.stages) {
        require(!stage.table_output && !stage.local_plan && !stage.native_fragment && stage.exchanges.empty(), "typed fields on legacy stage");
        for (const auto &task : stage.tasks) {
            require(task.input_ports.empty() && task.output_ports.empty() && !task.local_plan, "ports on legacy task");
            for (const auto &input : task.inputs) require(!input.producer || input.producer->port == 0, "nonzero legacy producer port");
        }
    }
    require(!plan.result_sql.empty() && plan.result_sql.find('\0') == std::string::npos, "invalid result SQL");
    require(!plan.stages.empty() && plan.stages.size() <= 10000, "invalid stage count");
    std::map<uint32_t, const PlanStage *> stages;
    std::map<std::pair<uint32_t, uint32_t>, const PlanTask *> tasks;
    for (const auto &stage : plan.stages) {
        require(!stage.legacy.explicit_read_sets || stage.operation == TaskOperation::ScanProject,
            "explicit read sets require unary scan/project");
        validate_schema(stage.legacy.input_schema);
        validate_schema(stage.legacy.output_schema);
        if (stage.operation == TaskOperation::WriteTable)
            for (const auto &column : stage.legacy.output_schema) require(column.id <= INT32_MAX, "table field ID exceeds signed int");
        if (stage.operation == TaskOperation::JoinProject) validate_schema(stage.legacy.right_input_schema);
        else require(stage.legacy.right_input_schema.empty(), "unexpected right input schema");
        require(stages.emplace(stage.id, &stage).second, "duplicate stage ID");
        if (!explicit_schema(stage.operation))
            require(std::make_pair(stage.legacy.input_schema, stage.legacy.output_schema) == schemas(stage.operation), "operation/schema mismatch");
        if (stage.operation == TaskOperation::HashProject) {
            require(plan.partition_rule == PartitionRule::DuckDBHash, "hash stage requires hash partition rule");
            find_column(stage.legacy.output_schema, stage.legacy.partition_key);
        } else require(stage.legacy.partition_key.empty(), "key on non-hash stage");
        require(!stage.legacy.local_sql.empty() && stage.legacy.local_sql.find('\0') == std::string::npos, "invalid stage SQL");
        require(!stage.tasks.empty() && stage.tasks.size() <= 10000, "invalid task count");
        for (const auto &task : stage.tasks) {
            require(tasks.emplace(std::make_pair(stage.id, task.id), &task).second, "duplicate task ID");
            require(!task.inputs.empty() && task.inputs.size() <= 10000, "invalid input count");
            require(task.legacy.output_partition < plan.partition_count, "invalid output partition");
            require(stage.operation != TaskOperation::BroadcastRows || task.legacy.output_partition == 0, "broadcast output must use partition zero");
            require(joins_inputs(stage.operation) ?
                    task.legacy.left_input_count > 0 && task.legacy.left_input_count < task.inputs.size() : task.legacy.left_input_count == 0,
                    "invalid join input boundary");
        }
    }
    require(stages.count(plan.result_stage), "missing result stage");
    std::map<uint32_t, std::set<uint32_t>> dependencies;
    for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) {
        for (size_t input_index = 0; input_index < task.inputs.size(); ++input_index) {
            const auto &input = task.inputs[input_index];
            require(static_cast<int>(!input.file.empty()) + static_cast<int>(input.producer.has_value()) +
                    static_cast<int>(!input.uri.empty()) + static_cast<int>(input.empty) == 1, "input must have exactly one source");
            require(!input.range, "Parquet ranges require typed execution");
            if (input.empty) {
                require(task.inputs.size() == 1 && (stage.operation == TaskOperation::ScanProject || stage.operation == TaskOperation::HashProject || stage.operation == TaskOperation::WriteTable || stage.operation == TaskOperation::BroadcastRows),
                        "invalid empty source");
                continue;
            }
            if (!input.uri.empty()) {
                validate_object_uri(input.uri);
                require(explicit_schema(stage.operation), "object scan requires explicit schema");
                continue;
            }
            if (!input.producer) {
                require(explicit_schema(stage.operation) || stage.legacy.input_schema == raw_schema(), "external files require raw input schema");
                require(input.file.is_absolute() && input.file == input.file.lexically_normal() &&
                        input.file.string().find('\0') == std::string::npos, "invalid source path");
                // Consumers must get all corresponding partitions through graph edges.
                require(explicit_schema(stage.operation) || partitions_output(stage.operation), "consumer requires shuffled input");
                continue;
            }
            const auto ref = *input.producer;
            auto producer = tasks.find({ref.stage_id, ref.task_id});
            require(producer != tasks.end(), "missing producer task");
            const auto &source = *stages.at(ref.stage_id);
            const auto &expected = stage.operation == TaskOperation::JoinProject && input_index >= task.legacy.left_input_count ?
                stage.legacy.right_input_schema : stage.legacy.input_schema;
            require(source.legacy.output_schema == expected, "edge schema mismatch");
            require(ref.partition < plan.partition_count &&
                    (partitions_output(source.operation) || ref.partition == producer->second->legacy.output_partition),
                    "producer does not emit requested partition");
            if (source.operation == TaskOperation::BroadcastRows)
                require(stage.operation == TaskOperation::JoinProject && input_index >= task.legacy.left_input_count,
                    "broadcast input is only supported on the right of JoinProject");
            else if (!partitions_output(stage.operation) && !stage.legacy.explicit_read_sets)
                require(ref.partition == task.legacy.output_partition, "consumer partition mismatch");
            dependencies[stage.id].insert(ref.stage_id);
        }
    }
    // Explicit consumers must cover every block of each parent exactly once.
    // This permits coalescing buckets without weakening legacy aligned edges.
    for (const auto &stage : plan.stages) if (stage.legacy.explicit_read_sets) {
        std::set<std::tuple<uint32_t, uint32_t, uint32_t>> actual, expected;
        std::set<uint32_t> parents;
        for (const auto &task : stage.tasks) for (const auto &input : task.inputs) {
            require(input.producer.has_value(), "read sets cannot mix external sources");
            const auto ref = *input.producer;
            require(actual.emplace(ref.stage_id, ref.task_id, ref.partition).second, "duplicate read block");
            parents.insert(ref.stage_id);
        }
        require(parents.size() == 1, "read sets require one parent dataset");
        const auto &parent = *stages.at(*parents.begin());
        require(parent.operation != TaskOperation::BroadcastRows, "read sets cannot consume broadcast");
        for (const auto &task : parent.tasks) {
            if (partitions_output(parent.operation))
                for (uint32_t bucket = 0; bucket < plan.partition_count; ++bucket)
                    expected.emplace(parent.id, task.id, bucket);
            else expected.emplace(parent.id, task.id, task.legacy.output_partition);
        }
        require(actual == expected, "incomplete read block coverage");
    }
    for (const auto &stage : plan.stages) {
        dataset_input_name(stage.legacy.dataset_input);
        if (stage.legacy.dataset_input == DatasetInputKind::None) continue;
        require(stage.operation == TaskOperation::ScanProject || stage.operation == TaskOperation::HashProject,
            "dataset requires unary compute fragment");
        const auto &parents = dependencies[stage.id];
        if (stage.legacy.dataset_input == DatasetInputKind::Source) {
            require(parents.empty() && !stage.legacy.explicit_read_sets, "source dataset has parent dependency");
            continue;
        }
        require(parents.size() == 1 && stage.operation == TaskOperation::ScanProject,
            "dependent dataset requires one parent and scan/project compute");
        const auto &parent = *stages.at(*parents.begin());
        std::set<std::tuple<uint32_t, uint32_t, uint32_t>> blocks;
        for (const auto &task : stage.tasks) for (const auto &input : task.inputs) {
            require(input.producer.has_value(), "dependent dataset mixes external sources");
            const auto ref = *input.producer;
            require(blocks.emplace(ref.stage_id, ref.task_id, ref.partition).second, "dataset repeats physical block");
        }
        if (stage.legacy.dataset_input == DatasetInputKind::Narrow) {
            require(!partitions_output(parent.operation) && stage.tasks.size() == parent.tasks.size() &&
                !stage.legacy.explicit_read_sets, "invalid narrow dependency");
            for (const auto &task : stage.tasks) {
                require(task.inputs.size() == 1 && task.inputs[0].producer->task_id == task.id,
                    "narrow dependency requires one-to-one partition identity");
            }
        } else {
            if (stage.legacy.dataset_input == DatasetInputKind::HashExchange)
                require(parent.operation == TaskOperation::HashProject && plan.partition_rule == PartitionRule::DuckDBHash,
                    "hash dependency distribution mismatch");
            else require(stage.tasks.size() == 1, "gather requires one consumer");
            if (stage.legacy.dataset_input == DatasetInputKind::HashExchange) {
                std::map<uint32_t, uint32_t> bucket_owner;
                for (const auto &task : stage.tasks) for (const auto &input : task.inputs) {
                    const auto bucket = input.producer->partition;
                    const auto owner = bucket_owner.emplace(bucket, task.id);
                    require(owner.second || owner.first->second == task.id,
                        "hash bucket split across consumers");
                }
            }
            size_t expected = 0;
            for (const auto &producer : parent.tasks) {
                const auto count = partitions_output(parent.operation) ? plan.partition_count : 1;
                for (uint32_t bucket = 0; bucket < count; ++bucket) {
                    const auto physical = partitions_output(parent.operation) ? bucket : producer.legacy.output_partition;
                    require(blocks.count({parent.id, producer.id, physical}), "dataset missing producer block");
                    ++expected;
                }
            }
            require(blocks.size() == expected, "dataset block coverage mismatch");
        }
    }
    std::vector<uint32_t> order;
    std::map<uint32_t, int> colors;
    std::function<void(uint32_t)> visit = [&](uint32_t id) {
        require(colors[id] != 1, "cyclic stage dependencies");
        if (colors[id] == 2) return;
        colors[id] = 1;
        for (auto parent : dependencies[id]) visit(parent);
        colors[id] = 2;
        order.push_back(id);
    };
    visit(plan.result_stage);
    require(order.size() == stages.size(), "stage is not an ancestor of the result");
    return order;
}

std::string describe_plan(const ExecutionPlan &plan) {
    const auto order = validate_plan(plan);
    std::ostringstream out;
    out << "CSPARK_PLAN 1\npartitions " << plan.partition_count << "\nrule " << (plan.partition_rule == PartitionRule::FileRoundRobin ? "file_round_robin" : (plan.partition_rule == PartitionRule::DuckDBHash ? "duckdb_hash_2_0_0" : "user_id_modulo_null_zero")) << "\nresult_stage " << plan.result_stage << '\n';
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
        out << "stage " << id << ' ' << operation_name(stage.operation) << "\ninput_schema " << std::quoted(describe_schema(stage.legacy.input_schema))
            << "\noutput_schema " << std::quoted(describe_schema(stage.legacy.output_schema)) << "\nsql " << std::quoted(stage.legacy.local_sql) << '\n';
        if (stage.legacy.dataset_input != DatasetInputKind::None)
            out << "dataset " << id << " dependency " << dataset_input_name(stage.legacy.dataset_input)
                << " read_sets " << (stage.legacy.explicit_read_sets ? "explicit" : "aligned") << '\n';
        if (!stage.legacy.right_input_schema.empty()) out << "right_input_schema " << std::quoted(describe_schema(stage.legacy.right_input_schema)) << '\n';
        if (!stage.legacy.partition_key.empty()) out << "partition_key " << std::quoted(stage.legacy.partition_key) << '\n';
        for (const auto &task : stage.tasks) {
            out << "  task " << task.id << " output_partition " << task.legacy.output_partition << " left_inputs " << task.legacy.left_input_count << '\n';
            for (const auto &input : task.inputs) {
                if (input.producer) out << "    producer " << input.producer->stage_id << ' ' << input.producer->task_id << ' ' << input.producer->partition << '\n';
                else if (input.empty) out << "    empty_source\n";
                else if (!input.uri.empty()) out << "    object " << std::quoted(input.uri) << '\n';
                else out << "    file " << std::quoted(input.file.string()) << '\n';
            }
        }
    }
    return out.str();
}

} // namespace cspark
