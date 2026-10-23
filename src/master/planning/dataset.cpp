#include "cspark/master/planning.hpp"

#include <map>
#include <algorithm>
#include <set>
#include <stdexcept>
#include <limits>
#include <tuple>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
}
std::optional<CoalescedResultPlan> coalesce_result_partitions(const ExecutionPlan &plan,
    const Materialization &producer, uint64_t target_bytes) {
    return coalesce_stage_partitions(plan, plan.result_stage, producer, target_bytes);
}
std::optional<CoalescedResultPlan> coalesce_stage_partitions(const ExecutionPlan &plan, uint32_t stage_id,
    const Materialization &producer, uint64_t target_bytes) {
    validate_plan(plan);
    require(target_bytes > 0, "zero adaptive target size");
    require(producer.generation > 0, "unversioned materialization");
    const auto sink = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == stage_id; });
    require(sink != plan.stages.end(), "unknown adaptive consumer stage");
    if (sink->operation != TaskOperation::LocalPlan || sink->tasks.size() < 2 || !sink->exchanges.empty() ||
        sink->local_plan->inputs.size() != 1 || sink->local_plan->outputs.size() != 1) return {};
    const auto &fragment = *sink->local_plan;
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
    for (const auto &node : fragment.nodes) {
        if (node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::UnionAll) return {};
        if (node.kind != LocalNodeKind::Aggregate) continue;
        if (!shuffled || node.expressions.size() != 1 || node.expressions[0]->kind != ExpressionKind::Column ||
            node.expressions[0]->column_id != exchange->key_field) return {};
        auto child = node.children.front();
        while (true) {
            const auto input = std::find_if(fragment.nodes.begin(), fragment.nodes.end(), [&](const auto &n) { return n.id == child; });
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
        if (!group.empty() && (input_bytes > target_bytes || bytes > target_bytes - input_bytes ||
            task.inputs.size() + original.inputs.size() > 10000)) flush();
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
    // Preserve the aggregate acceptance boundary. Downstream one-to-one
    // row-wise consumers get matching task groups and read each merged output
    // once, instead of duplicating the merged parent's entire result.
    std::map<uint32_t, uint32_t> task_map;
    for (const auto &ids : result.task_groups) for (auto id : ids) task_map.emplace(id, ids.front());
    auto current = stage_id;
    while (current != plan.result_stage) {
        const PlanStage *child = nullptr;
        for (const auto &candidate : plan.stages) {
            bool reads = false;
            for (const auto &t : candidate.tasks) for (const auto &input : t.inputs)
                reads |= input.producer && input.producer->stage_id == current;
            if (reads) { if (child) return {}; child = &candidate; }
        }
        if (!child || child->operation != TaskOperation::LocalPlan || !child->exchanges.empty() ||
            child->local_plan->inputs.size() != 1 || child->local_plan->outputs.size() != 1) return {};
        for (const auto &node : child->local_plan->nodes)
            if (node.kind != LocalNodeKind::Input && node.kind != LocalNodeKind::Filter && node.kind != LocalNodeKind::Project) return {};
        std::map<uint32_t, std::vector<const PlanTask *>> grouped;
        std::set<uint32_t> seen;
        for (const auto &t : child->tasks) {
            if (t.inputs.size() != 1 || !t.inputs[0].producer || t.inputs[0].producer->stage_id != current ||
                t.inputs[0].producer->partition != 0 || t.input_ports.size() != 1 || t.input_ports[0].kind != PartitionReadKind::Narrow ||
                t.output_ports.size() != 1 || t.output_ports[0].layout != OutputLayout::Single ||
                t.output_ports[0].buckets != 1 || t.output_ports[0].partition != 0) return {};
            const auto parent_task = t.inputs[0].producer->task_id;
            if (!task_map.count(parent_task) || !seen.insert(parent_task).second) return {};
            grouped[task_map.at(parent_task)].push_back(&t);
        }
        if (seen.size() != task_map.size()) return {};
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
    validate_plan(result.plan);
    return result;
}
std::vector<std::vector<PlanInput>> group_source_inputs(const std::vector<PlanInput> &inputs,
    uint64_t target_bytes, uint64_t open_cost_bytes, const std::map<std::string, TableStatistics> &file_statistics) {
    require(target_bytes > 0, "zero scan target size");
    struct File { PlanInput input; std::optional<uint64_t> bytes; };
    std::vector<File> files;
    for (const auto &input : inputs) {
        require(!input.producer, "producer output in source grouping");
        require(unsigned(!input.file.empty()) + unsigned(!input.uri.empty()) + unsigned(input.empty) == 1,
            "invalid source grouping input");
        std::optional<uint64_t> bytes;
        const auto known = file_statistics.find(input.uri.empty() ? input.file.string() : input.uri);
        if (!input.empty && known != file_statistics.end()) bytes = known->second.data_bytes;
        else if (!input.file.empty() && input.uri.empty() && !input.empty) {
            std::error_code error;
            const auto size = std::filesystem::file_size(input.file, error);
            // Planning can also carry symbolic or Worker-only local paths.
            // Missing metadata cannot justify grouping them as zero-byte files.
            if (!error && size <= std::numeric_limits<uint64_t>::max()) bytes = size;
        }
        files.push_back({input, bytes});
    }
    std::stable_sort(files.begin(), files.end(), [](const auto &a, const auto &b) {
        if (bool(a.bytes) != bool(b.bytes)) return bool(a.bytes);
        return a.bytes && *a.bytes > *b.bytes;
    });
    std::vector<std::vector<PlanInput>> groups;
    std::vector<PlanInput> current;
    uint64_t current_bytes = 0;
    const auto flush = [&] {
        if (!current.empty()) { groups.push_back(std::move(current)); current.clear(); }
        current_bytes = 0;
    };
    const auto add = [](uint64_t a, uint64_t b) {
        return a > std::numeric_limits<uint64_t>::max() - b ? std::numeric_limits<uint64_t>::max() : a + b;
    };
    for (const auto &file : files) {
        if (!file.bytes) { flush(); groups.push_back({file.input}); continue; }
        // Next-fit decreasing, counting opening cost after each addition.
        // Oversized whole files are isolated until a format-aware splitter exists.
        if (!current.empty() && (*file.bytes > target_bytes || current_bytes > target_bytes - *file.bytes)) flush();
        current.push_back(file.input);
        current_bytes = add(current_bytes, add(*file.bytes, open_cost_bytes));
        if (*file.bytes >= target_bytes) flush();
    }
    flush();
    return groups;
}
PartitionedDataset source_dataset(uint32_t id, const Schema &input, const Schema &output,
    const std::string &sql, const std::vector<PlanInput> &sources, const std::string &hash_key) {
    PartitionedDataset dataset;
    dataset.id = id; dataset.input_schema = input; dataset.output_schema = output;
    dataset.local_sql = sql; dataset.hash_key = hash_key;
    dataset.operation = hash_key.empty() ? TaskOperation::ScanProject : TaskOperation::HashProject;
    for (size_t i = 0; i < sources.size(); ++i)
        dataset.partitions.push_back({static_cast<uint32_t>(i), 0, {sources[i]}});
    return dataset;
}
PartitionedDataset dependent_dataset(uint32_t id, const PartitionedDataset &parent,
    DependencyKind dependency, uint32_t buckets, const Schema &output, const std::string &sql,
    const std::vector<std::vector<uint32_t>> &read_sets) {
    require(buckets > 0 && buckets <= 10000, "invalid bucket count");
    PartitionedDataset dataset;
    dataset.id = id; dataset.input_schema = parent.output_schema; dataset.output_schema = output;
    dataset.local_sql = sql; dataset.dependencies.push_back({parent.id, dependency});
    if (dependency == DependencyKind::Narrow) {
        require(read_sets.empty(), "narrow dependency has no bucket read sets");
        require(!partitions_output(parent.operation), "narrow dependency cannot discard exchange buckets");
        for (const auto &partition : parent.partitions)
            dataset.partitions.push_back({partition.id, partition.output_partition,
                {{{}, ProducerPartition{parent.id, partition.id, partition.output_partition}}}});
    } else {
        require(dependency == DependencyKind::HashExchange || dependency == DependencyKind::Gather,
            "unknown dependency kind");
        if (dependency == DependencyKind::HashExchange)
            require(parent.operation == TaskOperation::HashProject, "hash dependency requires hash producer");
        require(read_sets.empty() || dependency == DependencyKind::HashExchange,
            "custom bucket sets require hash exchange");
        dataset.explicit_read_sets = !read_sets.empty() ||
            (dependency == DependencyKind::Gather && partitions_output(parent.operation));
        const auto consumers = !read_sets.empty() ? static_cast<uint32_t>(read_sets.size()) :
            dependency == DependencyKind::Gather ? 1 : buckets;
        require(consumers > 0 && consumers <= buckets, "invalid consumer count");
        std::set<uint32_t> coverage;
        for (uint32_t consumer = 0; consumer < consumers; ++consumer) {
            DatasetPartition partition{consumer, consumer, {}};
            if (!read_sets.empty()) partition.read_buckets = read_sets[consumer];
            else if (dependency == DependencyKind::HashExchange) partition.read_buckets = {consumer};
            else if (partitions_output(parent.operation))
                for (uint32_t bucket = 0; bucket < buckets; ++bucket) partition.read_buckets.push_back(bucket);
            if (dependency == DependencyKind::HashExchange) {
                require(!partition.read_buckets.empty(), "empty bucket read set");
                for (auto bucket : partition.read_buckets)
                    require(bucket < buckets && coverage.insert(bucket).second, "duplicate or invalid read bucket");
            }
            for (const auto &producer : parent.partitions) {
                if (!partition.read_buckets.empty()) {
                    for (auto bucket : partition.read_buckets)
                        partition.inputs.push_back({{}, ProducerPartition{parent.id, producer.id, bucket}});
                } else partition.inputs.push_back({{}, ProducerPartition{parent.id, producer.id, producer.output_partition}});
            }
            dataset.partitions.push_back(std::move(partition));
        }
        if (dependency == DependencyKind::HashExchange)
            require(coverage.size() == buckets, "incomplete bucket coverage");
    }
    return dataset;
}
DatasetProperties dataset_properties(const DatasetGraph &graph, uint32_t id) {
    compile_dataset_graph(graph);
    const auto found = std::find_if(graph.datasets.begin(), graph.datasets.end(),
        [&](const auto &dataset) { return dataset.id == id; });
    require(found != graph.datasets.end(), "unknown dataset properties");
    DatasetProperties properties;
    if (graph.format_version == 2) {
        if (found->logical_partitions.size() == 1) properties.output = DistributionKind::Single;
        // A logical Dataset does not claim an existing physical materialization.
        return properties;
    }
    properties.physical_blocks = static_cast<uint32_t>(found->partitions.size());
    if (found->operation == TaskOperation::HashProject) {
        properties.output = DistributionKind::Hash;
        properties.buckets = graph.exchange_buckets;
        properties.hash_key = found->hash_key;
        properties.hash_semantics = "duckdb_hash_1_4_3";
        properties.physical_blocks *= graph.exchange_buckets;
    } else if (found->partitions.size() == 1) properties.output = DistributionKind::Single;
    return properties;
}
ExecutionPlan compile_dataset_graph(const DatasetGraph &graph) {
    if(graph.format_version==2)return compile_typed_dataset_graph(graph);
    require(graph.format_version==1 && graph.operators.empty() && graph.exchanges.empty(), "unsupported graph format");
    for(const auto &dataset:graph.datasets)
        require(dataset.schema.empty() && dataset.logical_partitions.empty() && dataset.source_partitions.empty(), "typed fields on legacy Dataset");
    require(!graph.datasets.empty() && graph.datasets.size() <= 10000, "invalid dataset count");
    ExecutionPlan plan;
    plan.snapshots = graph.snapshots; plan.partition_count = graph.exchange_buckets;
    plan.partition_rule = graph.hash_rule; plan.result_stage = graph.result_dataset;
    std::map<uint32_t, const PartitionedDataset *> datasets;
    for (const auto &dataset : graph.datasets)
        require(datasets.emplace(dataset.id, &dataset).second, "duplicate dataset ID");
    for (const auto &dataset : graph.datasets) {
        require(dataset.dependencies.size() <= 1, "multiple dependencies unsupported in this slice");
        std::set<uint32_t> parents;
        for (const auto &dependency : dataset.dependencies) {
            require(!dependency.port && dependency.partition_map.empty() && !dependency.exchange, "typed mapping on legacy dependency");
            const auto found = datasets.find(dependency.dataset_id);
            require(found != datasets.end(), "missing parent dataset");
            require(parents.insert(dependency.dataset_id).second, "duplicate dependency");
            std::vector<std::vector<uint32_t>> read_sets;
            if (dataset.explicit_read_sets && dependency.kind == DependencyKind::HashExchange)
                for (const auto &partition : dataset.partitions) read_sets.push_back(partition.read_buckets);
            const auto expected = dependent_dataset(dataset.id, *found->second, dependency.kind,
                graph.exchange_buckets, dataset.output_schema, dataset.local_sql, read_sets);
            require(dataset.input_schema == expected.input_schema && dataset.partitions.size() == expected.partitions.size() &&
                dataset.explicit_read_sets == expected.explicit_read_sets,
                "dependency partition/schema mismatch");
            for (size_t i = 0; i < expected.partitions.size(); ++i) {
                const auto &actual = dataset.partitions[i]; const auto &wanted = expected.partitions[i];
                require(actual.id == wanted.id && actual.output_partition == wanted.output_partition &&
                    actual.inputs.size() == wanted.inputs.size() && actual.read_buckets == wanted.read_buckets, "dependency partition mapping mismatch");
                for (size_t j = 0; j < actual.inputs.size(); ++j) {
                    const auto &a = actual.inputs[j]; const auto &w = wanted.inputs[j];
                    require(a.file.empty() && a.uri.empty() && !a.empty && a.producer &&
                        a.producer->stage_id == w.producer->stage_id && a.producer->task_id == w.producer->task_id &&
                        a.producer->partition == w.producer->partition, "dependency block mapping mismatch");
                }
            }
        }
        PlanStage stage{dataset.id, dataset.operation, dataset.input_schema, dataset.output_schema,
            dataset.local_sql, {}, dataset.hash_key};
        stage.explicit_read_sets = dataset.explicit_read_sets;
        stage.dataset_input = dataset.dependencies.empty() ? DatasetInputKind::Source :
            dataset.dependencies[0].kind == DependencyKind::Narrow ? DatasetInputKind::Narrow :
            dataset.dependencies[0].kind == DependencyKind::HashExchange ? DatasetInputKind::HashExchange : DatasetInputKind::Gather;
        for (const auto &partition : dataset.partitions) {
            if (dataset.dependencies.empty())
                for (const auto &input : partition.inputs) require(!input.producer, "undeclared parent dependency");
            stage.tasks.push_back({partition.id, partition.inputs, partition.output_partition, 0});
        }
        plan.stages.push_back(std::move(stage));
    }
    validate_plan(plan);
    return plan;
}
} // namespace cspark
