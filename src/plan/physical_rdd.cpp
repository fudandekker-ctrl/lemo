#include "cspark/plan/rdd.hpp"
#include <algorithm>
#include <limits>
#include <numeric>
#include <set>

namespace cspark::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan("physical RDD: " + message);
}
std::vector<uint32_t> bucket_domain(uint32_t count) {
    require(count > 0 && count <= 4096, "unsupported bucket count");
    std::vector<uint32_t> result(count); std::iota(result.begin(), result.end(), 0); return result;
}
bool contains(const std::vector<uint32_t> &domain, uint32_t partition) {
    return std::find(domain.begin(), domain.end(), partition) != domain.end();
}
} // namespace

std::vector<PhysicalSourcePartition> fixed_source_partitions(const FixedSource &source) {
    require(source.ranges.size() <= 10000, "default source partition limit");
    if (source.empty) return {{0, {}}};
    std::vector<PhysicalSourcePartition> result;
    for (size_t i = 0; i < source.ranges.size(); ++i)
        result.push_back({static_cast<uint32_t>(i), {{static_cast<uint32_t>(i), {}}}});
    return result;
}
void validate_source_partitions(const FixedSource &source, const std::vector<PhysicalSourcePartition> &partitions) {
    require(!partitions.empty() && partitions.size() <= 10000, "source partition count");
    require(source.ranges.size() <= std::numeric_limits<uint32_t>::max(), "source occurrence index overflow");
    std::set<uint32_t> ids;
    if (source.empty) {
        require(source.ranges.empty() && partitions.size() == 1 && partitions.front().slices.empty(),
            "empty source must have one typed empty partition and no ranges");
        return;
    }
    require(!source.ranges.empty(), "nonempty source has no fixed ranges");
    std::map<uint32_t, std::vector<ReadRange>> ranges;
    std::set<uint32_t> whole;
    size_t slices = 0;
    for (const auto &partition : partitions) {
        require(ids.insert(partition.id).second && !partition.slices.empty(), "duplicate or empty source partition");
        for (const auto &slice : partition.slices) {
            require(++slices <= 100000, "source slice metadata limit");
            require(slice.range < source.ranges.size(), "source slice has unknown occurrence");
            const auto &fixed = source.ranges[slice.range];
            require(!fixed.location.empty(), "source occurrence has no fixed location");
            if (!fixed.rows) {
                require(!slice.rows && whole.insert(slice.range).second,
                    "unbounded occurrence must be read whole exactly once");
            } else {
                const auto rows = slice.rows.value_or(*fixed.rows);
                require(fixed.rows->begin < fixed.rows->end && rows.begin < rows.end &&
                    rows.begin >= fixed.rows->begin && rows.end <= fixed.rows->end, "slice outside fixed row range");
                ranges[slice.range].push_back(rows);
            }
        }
    }
    require(whole.size() + ranges.size() == source.ranges.size(), "source occurrence coverage is incomplete");
    for (auto &entry : ranges) {
        auto &parts = entry.second;
        std::sort(parts.begin(), parts.end(), [](ReadRange a, ReadRange b) { return a.begin < b.begin; });
        auto position = source.ranges[entry.first].rows->begin;
        for (const auto &part : parts) {
            require(part.begin == position, "source row coverage has a gap or overlap"); position = part.end;
        }
        require(position == source.ranges[entry.first].rows->end, "source row coverage has a missing tail");
    }
}

std::vector<PhysicalPartitionRead> physical_partition_reads(
        const PhysicalRDDGraph &graph, RddId child_id, uint32_t port, uint32_t partition) {
    const auto &child = graph.rdds.at(child_id);
    require(contains(child.partitions, partition), "unknown child partition");
    const auto found = std::find_if(child.inputs.begin(), child.inputs.end(),
        [&](const PhysicalRDDDependency &input) { return input.port == port; });
    require(found != child.inputs.end(), "unknown input port");
    const auto &parent = graph.rdds.at(found->parent);
    if (found->kind == DependencyKind::Narrow) {
        require(contains(parent.partitions, partition), "narrow parent partition missing");
        return {{partition, {}}};
    }
    require(found->exchange.has_value(), "wide read has no physical Exchange");
    if (found->kind != DependencyKind::HashExchange && found->kind != DependencyKind::Gather)
        throw PhysicalCapabilityUnavailable("physical partition read kind is not connected");
    if (found->kind == DependencyKind::Gather) require(partition == 0, "Gather partition must be zero");
    std::vector<PhysicalPartitionRead> result;
    for (auto id : parent.partitions)
        result.push_back({id, found->kind == DependencyKind::HashExchange ? std::optional<uint32_t>(partition) : std::nullopt});
    return result;
}

void validate_physical_rdd_graph(const PreparedPhysicalPlan &prepared, const PhysicalRDDGraph &graph) {
    const auto &plan = prepared.plan(); plan.validate();
    require(graph.identity == plan.identity() && graph.session == plan.session(), "foreign plan revision or session");
    require(!graph.rdds.empty() && graph.rdds.size() <= 10000 && graph.outputs.size() == graph.rdds.size(), "graph size or output mapping");
    size_t output_count = 0; for (const auto &node : plan.nodes()) output_count += node.second->outputs().size();
    require(graph.outputs.size() == output_count, "missing physical output lineage");
    require(graph.outputs.at(plan.result().root) == graph.result, "result RDD differs from physical result");
    size_t partitions = 0;
    for (const auto &entry : graph.rdds) {
        const auto &rdd = entry.second;
        require(bool(rdd.id) && rdd.id == entry.first && graph.outputs.at(rdd.output) == rdd.id, "RDD/output identity mismatch");
        const auto &node = plan.node(rdd.output.node);
        const auto &output = plan.output(rdd.output);
        require(output.dataset == rdd.dataset, "RDD DatasetId differs from physical output");
        require(!rdd.partitions.empty() && rdd.partitions.size() <= 10000, "partition domain size");
        partitions += rdd.partitions.size(); require(partitions <= 100000, "partition metadata limit");
        const std::set<uint32_t> ids(rdd.partitions.begin(), rdd.partitions.end());
        require(ids.size() == rdd.partitions.size(), "duplicate RDD partition");
        require(rdd.inputs.size() == node.inputs().size(), "physical input arity differs");
        std::set<uint32_t> ports;
        ChildProperties properties;
        for (const auto &dependency : rdd.inputs) {
            require(ports.insert(dependency.port).second, "duplicate RDD input port");
            auto input = std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const InputPort &p) { return p.port == dependency.port; });
            require(input != node.inputs().end() && input->producer == dependency.producer, "input physical lineage differs");
            const auto &parent = graph.rdds.at(dependency.parent);
            require(parent.output == dependency.producer && graph.outputs.at(input->producer) == dependency.parent,
                "parent RDD differs from physical input");
            properties.emplace(dependency.port, prepared.properties().at(input->producer));
            if (node.kind() == PhysicalNodeKind::Exchange) {
                const auto &spec = dynamic_cast<const ExchangeNode &>(node).parameters();
                require(dependency.exchange && *dependency.exchange == node.id(), "Exchange identity mismatch");
                if (spec.mode == ExchangeMode::Hash) {
                    require(dependency.kind == DependencyKind::HashExchange && rdd.partitions == bucket_domain(spec.buckets),
                        "Hash dependency changed the selected bucket domain");
                } else if (spec.mode == ExchangeMode::Gather) {
                    require(dependency.kind == DependencyKind::Gather && rdd.partitions == std::vector<uint32_t>{0},
                        "Gather dependency changed its complete domain");
                } else throw PhysicalCapabilityUnavailable("physical RDD Exchange validation is not connected");
            } else {
                require(dependency.kind == DependencyKind::Narrow && !dependency.exchange,
                    "non-Exchange node introduced a wide dependency");
                require(rdd.partitions == parent.partitions, "narrow dependency changed partition identity or coverage");
            }
        }
        for (const auto &requirement : node.required_inputs()) {
            const auto &parent = properties.at(requirement.port);
            require(distribution_satisfies(parent, requirement.distribution) && ordering_satisfies(parent.ordering, requirement.ordering),
                "derived dependency does not satisfy prepared input contract");
        }
        const auto &guarantee = prepared.properties().at(rdd.output).partitioning;
        if (guarantee.kind == PartitioningKind::Single) require(rdd.partitions.size() == 1, "Single guarantee has multiple partitions");
        if (guarantee.kind == PartitioningKind::Hash) {
            require(guarantee.partitions && rdd.partitions == bucket_domain(*guarantee.partitions) && guarantee.bucket_groups.empty(),
                "Hash guarantee does not match actual bucket domain");
        }
        if (node.kind() == PhysicalNodeKind::Source) {
            const auto source = dynamic_cast<const SourceNode &>(node).parameters().source;
            require(rdd.source && *rdd.source == source, "SourceId differs from physical source");
            validate_source_partitions(plan.sources().at(source), rdd.source_partitions);
            std::vector<uint32_t> domain; for (const auto &split : rdd.source_partitions) domain.push_back(split.id);
            require(domain == rdd.partitions, "source partition/domain mismatch");
        } else {
            require(!rdd.source && rdd.source_partitions.empty(), "non-Source RDD owns source slices");
            if (node.inputs().empty()) {
                require(node.kind() == PhysicalNodeKind::Empty || node.kind() == PhysicalNodeKind::SingleRegion,
                    "unconnected source-free RDD");
                require(rdd.partitions == std::vector<uint32_t>{0}, "source-free computation must occur once");
            }
        }
    }
    if (plan.result().ordered_partition_consumption || !plan.result().ordering.empty())
        require(graph.rdds.at(graph.result).partitions.size() == 1, "ordered result requires the prepared Single domain");
}
} // namespace cspark::physical
