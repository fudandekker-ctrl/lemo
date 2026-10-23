#include "cspark/master/planning.hpp"

#include <map>
#include <algorithm>
#include <set>
#include <stdexcept>
#include <limits>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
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
