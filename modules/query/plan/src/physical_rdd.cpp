#include "lemo/plan/capacity.hpp"
#include "lemo/plan/rdd.hpp"
#include <algorithm>
#include <limits>
#include <map>
#include <numeric>
#include <set>

namespace lemo::physical {
namespace {
void require(bool condition, const std::string &message) {
    if (!condition) throw InvalidPhysicalPlan("physical RDD: " + message);
}
std::vector<uint32_t> bucket_domain(uint32_t count) {
    require(count > 0 && count <= 4096, "unsupported bucket count");
    std::vector<uint32_t> result(count); std::iota(result.begin(), result.end(), 0); return result;
}
bool contains(const std::vector<uint32_t> &domain, uint32_t partition) {
    // Dense output domains can confirm membership directly. Source and narrow
    // domains may carry arbitrary IDs in their original order.
    if (partition < domain.size() && domain[partition] == partition) return true;
    return std::find(domain.begin(), domain.end(), partition) != domain.end();
}
OutputRef evaluated_input(const PhysicalPlan &plan, OutputRef output) {
    for (;;) {
        const auto *exchange = dynamic_cast<const ExchangeNode *>(&plan.node(output.node));
        if (!exchange || exchange->parameters().mode != ExchangeMode::Gather) return output;
        output = exchange->inputs().front().producer;
    }
}
bool same_range_order(const SortKeys &left, const SortKeys &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) {
        const auto &a = left[i]; const auto &b = right[i];
        if (a.value.value != b.value.value || a.descending != b.descending || a.nulls_first != b.nulls_first ||
            a.comparison.domain != b.comparison.domain || a.comparison.collation != b.comparison.collation ||
            a.comparison.nulls_equal != b.comparison.nulls_equal || a.comparison.nans_equal != b.comparison.nans_equal || a.comparison.decoded_type != b.comparison.decoded_type)
            return false;
    }
    return true;
}
// Redistribute only the existing per-file slices. Byte targets are planning
// costs; row groups and occurrence identity remain the indivisible read units.
void balance_source_ranges(const std::vector<SourceRowGroup> &groups, std::vector<ReadRange> &ranges) {
    const auto count = ranges.size();
    if (count < 2 || count >= groups.size() || count > 10000) return;
    std::vector<uint64_t> prefix{0};
    prefix.reserve(groups.size() + 1);
    for (const auto &group : groups) {
        if (group.compressed_bytes > UINT64_MAX - prefix.back()) return;
        prefix.push_back(prefix.back() + group.compressed_bytes);
    }
    const auto total = prefix.back();
    if (!total) return;
    uint64_t old_max = 0, old_min = UINT64_MAX, begin_bytes = 0;
    size_t end = 0;
    for (const auto &range : ranges) {
        while (end < groups.size() && groups[end].rows.end <= range.end) ++end;
        const auto bytes = prefix[end] - begin_bytes;
        old_max = std::max(old_max, bytes); old_min = std::min(old_min, bytes);
        begin_bytes = prefix[end];
    }
    std::vector<ReadRange> balanced;
    balanced.reserve(count);
    uint64_t new_max = 0, new_min = UINT64_MAX;
    size_t first = 0;
    const auto distance = [](uint64_t a, uint64_t b) { return a > b ? a - b : b - a; };
    for (size_t part = 1; part <= count; ++part) {
        size_t cut = groups.size();
        if (part < count) {
            // Quotient/remainder avoids total * part overflowing uint64_t.
            const auto goal = (total / count) * part + std::min<uint64_t>(total % count, part);
            const auto last = groups.size() - (count - part);
            auto found = std::lower_bound(prefix.begin() + first + 1, prefix.begin() + last + 1, goal);
            cut = std::min<size_t>(static_cast<size_t>(found - prefix.begin()), last);
            if (cut > first + 1 && distance(prefix[cut - 1], goal) < distance(prefix[cut], goal)) --cut;
        }
        const auto bytes = prefix[cut] - prefix[first];
        new_max = std::max(new_max, bytes); new_min = std::min(new_min, bytes);
        balanced.push_back({groups[first].rows.begin, groups[cut - 1].rows.end});
        first = cut;
    }
    // Preserve the old byte bound, including indivisible oversized groups. If
    // nearest boundaries cannot improve the maximum/tail, retain the old map.
    if (new_max < old_max || (new_max == old_max && new_min > old_min)) ranges = std::move(balanced);
}
} // namespace

std::vector<PhysicalSourcePartition> fixed_source_domain_partitions(SourcePartitionDomain source) {
    require(source.ranges.size() <= 10000, "default source partition limit");
    if (source.empty) return {{0, {}}};
    std::vector<PhysicalSourcePartition> result;
    for (size_t i = 0; i < source.ranges.size(); ++i)
        result.push_back({static_cast<uint32_t>(i), {{static_cast<uint32_t>(i), {}}}});
    return result;
}
std::vector<PhysicalSourcePartition> parquet_source_domain_partitions(SourcePartitionDomain source, uint64_t target_bytes) {
    require(target_bytes > 0, "zero row-group partition target");
    auto whole = fixed_source_domain_partitions(source);
    if (source.empty) return whole;
    std::vector<PhysicalSourcePartition> result;
    for (size_t i = 0; i < source.ranges.size(); ++i) {
        const auto &fixed = source.ranges[i];
        std::vector<ReadRange> ranges;
        uint64_t bytes = 0;
        for (const auto &group : fixed.row_groups) {
            if (!ranges.empty() && group.compressed_bytes > target_bytes - std::min(bytes, target_bytes)) {
                ranges.push_back(group.rows); bytes = group.compressed_bytes;
            } else {
                if (ranges.empty()) ranges.push_back(group.rows);
                else ranges.back().end = group.rows.end;
                bytes = group.compressed_bytes > target_bytes - std::min(bytes, target_bytes) ?
                    target_bytes : bytes + group.compressed_bytes;
            }
        }
        balance_source_ranges(fixed.row_groups, ranges);
        // No small-file packing. A single row group is indivisible even above target.
        if (ranges.size() <= 1) result.push_back({static_cast<uint32_t>(result.size()), {{static_cast<uint32_t>(i), {}}}});
        else for (const auto &range : ranges)
            result.push_back({static_cast<uint32_t>(result.size()), {{static_cast<uint32_t>(i), range}}});
        // Preserve a readable whole-file plan when optional splitting exceeds the Task budget.
        if (result.size() > 10000) return whole;
    }
    validate_source_domain_partitions(source, result);
    return result;
}
std::vector<PhysicalSourcePartition> pack_source_domain_partitions(SourcePartitionDomain source,
        std::vector<PhysicalSourcePartition> partitions, uint64_t target_bytes, uint64_t open_cost_bytes, uint32_t minimum_partitions) {
    require(target_bytes > 0 && minimum_partitions > 0, "zero file packing target/parallelism");
    validate_source_domain_partitions(source, partitions);
    if (source.empty) return partitions;
    std::vector<SourceSlice> candidates;
    std::vector<PhysicalSourcePartition> result;
    for (auto &partition : partitions) {
        bool eligible = partition.slices.size() == 1;
        if (eligible) {
            const auto &slice = partition.slices.front();
            const auto &fixed = source.ranges.at(slice.range);
            eligible = !slice.rows && !fixed.rows && fixed.file_bytes && *fixed.file_bytes <= target_bytes;
        }
        if (eligible) candidates.push_back(partition.slices.front());
        else result.push_back(std::move(partition));
    }
    // Spark maxSplitBytes: use the existing query partition count as the
    // leaf parallelism reference, without introducing a resource-state owner.
    uint64_t total_bytes = 0;
    bool total_overflow = false;
    for (const auto &slice : candidates) for (auto value : {*source.ranges[slice.range].file_bytes, open_cost_bytes}) {
        if (value > UINT64_MAX - total_bytes) total_overflow = true;
        else total_bytes += value;
    }
    if (!total_overflow)
        target_bytes = std::min(target_bytes, std::max<uint64_t>(1, std::max(open_cost_bytes, total_bytes / minimum_partitions)));
    std::stable_sort(candidates.begin(), candidates.end(), [&](const auto &a, const auto &b) {
        return *source.ranges[a.range].file_bytes > *source.ranges[b.range].file_bytes;
    });
    PhysicalSourcePartition current;
    uint64_t bytes = 0;
    bool overflow = false;
    const auto close = [&] {
        if (!current.slices.empty()) result.push_back(std::move(current));
        current = {}; bytes = 0; overflow = false;
    };
    const auto charge = [&](uint64_t value) {
        if (value > UINT64_MAX - bytes) { bytes = UINT64_MAX; overflow = true; }
        else bytes += value;
    };
    for (const auto &slice : candidates) {
        const auto size = *source.ranges[slice.range].file_bytes;
        // Match Spark: admission checks the next file's length, then charges
        // its open cost. The last open charge may take a partition over target.
        if (!current.slices.empty() && (overflow || bytes > target_bytes || size > target_bytes - bytes)) close();
        current.slices.push_back(slice); charge(size); charge(open_cost_bytes);
    }
    close();
    for (size_t i = 0; i < result.size(); ++i) result[i].id = static_cast<uint32_t>(i);
    validate_source_domain_partitions(source, result);
    return result;
}
void validate_source_domain_partitions(SourcePartitionDomain source, const std::vector<PhysicalSourcePartition> &partitions) {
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
            if (!fixed.rows && !slice.rows) {
                require(whole.insert(slice.range).second && !ranges.count(slice.range),
                    "occurrence must be read whole exactly once without slices");
            } else {
                require(fixed.rows || !fixed.row_groups.empty(), "unbounded occurrence cannot be sliced");
                const auto domain = fixed.rows ? *fixed.rows : ReadRange{fixed.row_groups.front().rows.begin, fixed.row_groups.back().rows.end};
                const auto rows = slice.rows.value_or(domain);
                require(!whole.count(slice.range) && domain.begin < domain.end && rows.begin < rows.end &&
                    rows.begin >= domain.begin && rows.end <= domain.end, "slice outside fixed row range");
                if (!fixed.row_groups.empty()) {
                    const auto boundary = [&](uint64_t value) {
                        const auto found = std::lower_bound(fixed.row_groups.begin(), fixed.row_groups.end(), value,
                            [](const auto &group, uint64_t position) { return group.rows.begin < position; });
                        return value == domain.end || (found != fixed.row_groups.end() && found->rows.begin == value);
                    };
                    require(boundary(rows.begin) && boundary(rows.end), "slice splits a fixed row group");
                }
                ranges[slice.range].push_back(rows);
            }
        }
    }
    require(whole.size() + ranges.size() == source.ranges.size(), "source occurrence coverage is incomplete");
    for (auto &entry : ranges) {
        auto &parts = entry.second;
        std::sort(parts.begin(), parts.end(), [](ReadRange a, ReadRange b) { return a.begin < b.begin; });
        const auto &fixed = source.ranges[entry.first];
        const auto domain = fixed.rows ? *fixed.rows : ReadRange{fixed.row_groups.front().rows.begin, fixed.row_groups.back().rows.end};
        auto position = domain.begin;
        for (const auto &part : parts) {
            require(part.begin == position, "source row coverage has a gap or overlap"); position = part.end;
        }
        require(position == domain.end, "source row coverage has a missing tail");
    }
}

std::vector<PhysicalSourcePartition> fixed_source_partitions(const FixedSource &source) {
    return fixed_source_domain_partitions({source.ranges, source.empty});
}
std::vector<PhysicalSourcePartition> parquet_source_partitions(const FixedSource &source, uint64_t target_bytes) {
    return parquet_source_domain_partitions({source.ranges, source.empty}, target_bytes);
}
std::vector<PhysicalSourcePartition> pack_source_partitions(const FixedSource &source,
    std::vector<PhysicalSourcePartition> partitions, uint64_t target_bytes,
    uint64_t open_cost_bytes, uint32_t minimum_partitions) {
    return pack_source_domain_partitions({source.ranges, source.empty}, std::move(partitions),
        target_bytes, open_cost_bytes, minimum_partitions);
}
void validate_source_partitions(const FixedSource &source, const std::vector<PhysicalSourcePartition> &partitions) {
    validate_source_domain_partitions({source.ranges, source.empty}, partitions);
}

bool shared_union_partition_domain(const PreparedPhysicalPlan &prepared, const PhysicalRDDGraph &graph,
        const PhysicalNode &node) {
    if (node.kind()!=PhysicalNodeKind::UnionAll || node.inputs().size()<2) return false;
    // Union only needs a complete one-to-one input domain, not a common
    // value/Hash partitioner. Include independent branches in that mapping so
    // nested Unions do not renumber a shared producer into different Tasks.
    // A narrow DAG can reconverge on the same output. Reuse each search state
    // within this decision, including its remaining depth budget: a deeper
    // false result must not hide a SharedBoundary reached by a shorter path.
    std::map<std::pair<OutputRef,size_t>,bool> memo;
    const auto shared=[&](const auto &self,OutputRef ref,size_t depth)->bool {
        if(depth>128)return false;
        const auto key=std::make_pair(ref,depth);
        const auto cached=memo.find(key);
        if(cached!=memo.end())return cached->second;
        const auto search=[&] {
            const auto &current=prepared.plan().node(ref.node);
            if(current.kind()==PhysicalNodeKind::SharedBoundary)return true;
            if(current.kind()==PhysicalNodeKind::Exchange)return false;
            const auto &rdd=graph.rdds.at(graph.outputs.at(ref));
            if(rdd.concatenated_inputs)return false;
            for(const auto &input:current.inputs()) {
                const auto &parent=graph.rdds.at(graph.outputs.at(input.producer));
                if(parent.partitions==rdd.partitions && self(self,input.producer,depth+1))return true;
            }
            return false;
        };
        const bool result=search();
        memo.emplace(key,result);
        return result;
    };
    const std::vector<uint32_t> *domain=nullptr;
    for(const auto &input:node.inputs()) {
        const auto &partitions=graph.rdds.at(graph.outputs.at(input.producer)).partitions;
        if(!domain || partitions.size()>domain->size())domain=&partitions;
    }
    const std::set<uint32_t> covered(domain->begin(),domain->end());
    bool has_shared=false;
    for(const auto &input:node.inputs()) {
        if(prepared.plan().node(input.producer.node).kind()==PhysicalNodeKind::Exchange)return false;
        const auto &partitions=graph.rdds.at(graph.outputs.at(input.producer)).partitions;
        if(!std::all_of(partitions.begin(),partitions.end(),[&](auto id){return covered.count(id);}))return false;
        has_shared |= shared(shared,input.producer,0);
    }
    return has_shared;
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
        if(child.cartesian_inputs) {
            require(child.inputs.size()==2,"Cartesian input arity");
            const auto width=graph.rdds.at(child.inputs[1].parent).partitions.size();
            const auto ordinal=found==child.inputs.begin()?partition/width:partition%width;
            return {{parent.partitions.at(ordinal),{}}};
        }
        if (found->replicated_input) {
            require(parent.partitions == std::vector<uint32_t>{0}, "replicated input has an incomplete logical domain");
            return {{0, {}}};
        }
        // Only the explicitly marked UnionAll RDD remaps narrow partitions.
        if (child.concatenated_inputs) {
            uint64_t offset = 0;
            for (const auto &input : child.inputs) {
                const auto &branch = graph.rdds.at(input.parent).partitions;
                if (input.port == port) {
                    if (partition < offset || partition - offset >= branch.size()) return {};
                    return {{branch.at(partition - offset), {}}};
                }
                offset += branch.size();
            }
            throw InvalidPhysicalPlan("Union input port has no branch");
        }
        if(child.partition_local_union && !contains(parent.partitions,partition))return {};
        require(contains(parent.partitions, partition), "narrow parent partition missing");
        return {{partition, {}}};
    }
    require(found->exchange.has_value(), "wide read has no physical Exchange");
    if (found->kind != DependencyKind::HashExchange && found->kind != DependencyKind::RangeExchange && found->kind != DependencyKind::RoundRobinExchange && found->kind != DependencyKind::Gather &&
        found->kind != DependencyKind::Broadcast)
        throw PhysicalCapabilityUnavailable("physical partition read kind is not connected");
    if (found->kind == DependencyKind::Gather) require(partition == 0, "Gather partition must be zero");
    if (found->kind == DependencyKind::Broadcast) require(partition == 0, "Broadcast logical partition must be zero");
    std::vector<PhysicalPartitionRead> result;
    for (auto id : parent.partitions)
        result.push_back({id, found->kind == DependencyKind::HashExchange || found->kind == DependencyKind::RangeExchange ||
            found->kind == DependencyKind::RoundRobinExchange ?
            std::optional<uint32_t>(partition) : std::nullopt});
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
        require(rdd.cartesian_inputs==(node.kind()==PhysicalNodeKind::PartitionedNestedLoopJoin &&
            dynamic_cast<const PartitionedNestedLoopJoinNode &>(node).parameters().cartesian),"Cartesian domain marker differs");
        require(rdd.concatenated_inputs == (node.kind() == PhysicalNodeKind::UnionAll && !shared_union_partition_domain(prepared,graph,node)),
            "concatenated domain marker differs from physical kind");
        require(rdd.partition_local_union==(node.kind()==PhysicalNodeKind::UnionAll && !rdd.concatenated_inputs),
            "partition-local Union marker differs from physical kind");
        const auto &output = plan.output(rdd.output);
        if (node.kind() == PhysicalNodeKind::RangeRoute) {
            const auto &route = dynamic_cast<const RangeRouteNode &>(node).parameters();
            auto metadata = node.inputs()[1].producer;
            while (const auto *exchange = dynamic_cast<const ExchangeNode *>(&plan.node(metadata.node))) {
                require(exchange->parameters().mode == ExchangeMode::Broadcast, "Range Bounds metadata is not broadcast");
                metadata = exchange->inputs().front().producer;
            }
            const auto *bounds = dynamic_cast<const RangeBoundsNode *>(&plan.node(metadata.node));
            require(bounds && bounds->parameters().bounds==route.bounds && bounds->parameters().buckets==route.buckets,
                "Range Route differs from selected Bounds contract");
            auto origin=bounds->inputs().front().producer;
            if(bounds->parameters().phase==BoundsPhase::Final) {
                origin=evaluated_input(plan,origin);
                const auto *partial=dynamic_cast<const RangeBoundsNode *>(&plan.node(origin.node));
                require(partial && partial->parameters().phase==BoundsPhase::Partial &&
                    partial->parameters().buckets==route.buckets && same_range_order(partial->parameters().order,route.order),
                    "Range final bounds lost matching partition summaries");
                origin=partial->inputs().front().producer;
            } else require(same_range_order(bounds->parameters().order,route.order),"Range bounds key differs");
            require(evaluated_input(plan,origin)==evaluated_input(plan,node.inputs()[0].producer),
                "Range Bounds and Route read different evaluated bags");
        }
        require(output.dataset == rdd.dataset, "RDD DatasetId differs from physical output");
        require(!rdd.partitions.empty() && rdd.partitions.size() <= max_execution_partitions, "partition domain size");
        const size_t previous_partitions = partitions;
        partitions += rdd.partitions.size();
        if (partitions > max_rdd_partition_entries) {
            const auto describe = [&](const PhysicalRDD &contributor) {
                const auto &producer = plan.node(contributor.output.node);
                return "rdd=" + std::to_string(contributor.id.value) +
                    " node=" + std::to_string(producer.id().value) +
                    " port=" + std::to_string(contributor.output.port) +
                    " kind=" + std::string(node_descriptor(producer.kind()).name) +
                    " entries=" + std::to_string(contributor.partitions.size());
            };
            std::vector<const PhysicalRDD *> contributors;
            for (auto it = graph.rdds.begin(); it->first < rdd.id; ++it)
                contributors.push_back(&it->second);
            const auto top_end = contributors.begin() + std::min<size_t>(5, contributors.size());
            std::partial_sort(contributors.begin(), top_end, contributors.end(), [](const auto *a, const auto *b) {
                if (a->partitions.size() != b->partitions.size()) return a->partitions.size() > b->partitions.size();
                return a->id < b->id;
            });
            auto message = "physical RDD partition metadata limit: limit_entries=" + std::to_string(max_rdd_partition_entries) +
                " cumulative_before=" + std::to_string(previous_partitions) +
                " cumulative_after=" + std::to_string(partitions) + " crossing=[" + describe(rdd) + "]";
            message += " top_prior_contributors=[";
            for (auto it = contributors.begin(); it != top_end; ++it) {
                if (it != contributors.begin()) message += ", ";
                message += describe(**it);
            }
            throw PlanCapacityExceeded(message + "]");
        }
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
            const bool replicated = (node.kind()==PhysicalNodeKind::GlobalRank && dynamic_cast<const GlobalRankNode &>(node).parameters().role==GlobalRankPhase::Apply && dependency.port==node.inputs()[1].port) || (node.kind() == PhysicalNodeKind::Offset &&
                dynamic_cast<const OffsetNode &>(node).parameters().role == OffsetPhase::Apply && dependency.port == node.inputs()[1].port) || (node.kind() == PhysicalNodeKind::BroadcastJoin &&
                dependency.port == dynamic_cast<const BroadcastJoinNode &>(node).parameters().build_port) ||
                (node.kind() == PhysicalNodeKind::PartitionedNestedLoopJoin &&
                input->domain == ConsumptionDomain::ReplicatedBuild) ||
                (node.kind() == PhysicalNodeKind::RangeRoute && dependency.port == node.inputs()[1].port) ||
                (node.kind() == PhysicalNodeKind::ClosedSubquery && input->domain == ConsumptionDomain::ReplicatedBuild);
            require(dependency.replicated_input == replicated,
                "replicated read marker differs from the prepared input role");
            require(parent.output == dependency.producer && graph.outputs.at(input->producer) == dependency.parent,
                "parent RDD differs from physical input");
            properties.emplace(dependency.port, prepared.properties().at(input->producer));
            if (node.kind() == PhysicalNodeKind::Exchange) {
                const auto &spec = dynamic_cast<const ExchangeNode &>(node).parameters();
                require(dependency.exchange && *dependency.exchange == node.id(), "Exchange identity mismatch");
                if (spec.mode == ExchangeMode::Hash) {
                    require(dependency.kind == DependencyKind::HashExchange && rdd.partitions == bucket_domain(spec.buckets),
                        "Hash dependency changed the selected bucket domain");
                } else if (spec.mode == ExchangeMode::RoundRobin) {
                    require(dependency.kind == DependencyKind::RoundRobinExchange && rdd.partitions == bucket_domain(spec.buckets),
                        "RoundRobin dependency changed the selected bucket domain");
                } else if (spec.mode == ExchangeMode::Gather) {
                    require(dependency.kind == DependencyKind::Gather && rdd.partitions == std::vector<uint32_t>{0},
                        "Gather dependency changed its complete domain");
                } else if (spec.mode == ExchangeMode::Broadcast) {
                    require(dependency.kind == DependencyKind::Broadcast && rdd.partitions == std::vector<uint32_t>{0},
                        "Broadcast dependency changed its complete logical domain");
                } else if (spec.mode == ExchangeMode::Range) {
                    require(dependency.kind == DependencyKind::RangeExchange && rdd.partitions == bucket_domain(spec.buckets),
                        "Range dependency changed selected bucket domain");
                    const auto *route = dynamic_cast<const RangeRouteNode *>(&plan.node(dependency.producer.node));
                    require(spec.fixed_range_bounds || (route && route->parameters().buckets == spec.buckets &&
                        route->parameters().bounds == *spec.bounds && same_range_order(route->parameters().order, spec.range_order) &&
                        spec.keys.size() == 1 && spec.keys.front().value == route->parameters().bucket_output),
                        "Range Exchange differs from routed bucket/Bounds contract");
                } else throw PhysicalCapabilityUnavailable("physical RDD Exchange validation is not connected");
            } else {
                require(dependency.kind == DependencyKind::Narrow && !dependency.exchange,
                    "non-Exchange node introduced a wide dependency");
                if (rdd.cartesian_inputs) {
                    const uint64_t count=uint64_t(graph.rdds.at(rdd.inputs[0].parent).partitions.size())*
                        graph.rdds.at(rdd.inputs[1].parent).partitions.size();
                    require(count && count<=max_execution_partitions,"Cartesian partition count limit");
                    std::vector<uint32_t> domain(count);std::iota(domain.begin(),domain.end(),0);
                    require(rdd.partitions==domain,"Cartesian pair coverage differs");
                } else if (replicated) {
                    require(parent.partitions == std::vector<uint32_t>{0}, "Broadcast build domain is incomplete");
                } else if (node.kind() == PhysicalNodeKind::UnionAll && rdd.concatenated_inputs) {
                    size_t count = 0;
                    for (const auto &branch : rdd.inputs) count += graph.rdds.at(branch.parent).partitions.size();
                    require(count && count <= max_execution_partitions, "Union partition count limit");
                    std::vector<uint32_t> domain(count); std::iota(domain.begin(), domain.end(), 0);
                    require(rdd.partitions == domain, "Union changed concatenated partition domain");
                } else if(rdd.partition_local_union) {
                    const PhysicalRDD *largest=nullptr;
                    for(const auto &branch:rdd.inputs) {
                        const auto &candidate=graph.rdds.at(branch.parent);
                        if(!largest || candidate.partitions.size()>largest->partitions.size())largest=&candidate;
                    }
                    require(rdd.partitions==largest->partitions && std::all_of(parent.partitions.begin(),parent.partitions.end(),
                        [&](auto id){return ids.count(id);}),"Union changed narrow partition coverage");
                } else require(rdd.partitions == parent.partitions, "narrow dependency changed partition identity or coverage");
            }
        }
        for (const auto &requirement : node.required_inputs()) {
            const auto &parent = properties.at(requirement.port);
            require(distribution_satisfies(parent, requirement.distribution) && ordering_satisfies(parent.ordering, requirement.ordering),
                "derived dependency does not satisfy prepared input contract");
        }
        const auto &guarantee = prepared.properties().at(rdd.output).partitioning;
        if (guarantee.kind == PartitioningKind::Single) require(rdd.partitions.size() == 1, "Single guarantee has multiple partitions");
        if (guarantee.kind == PartitioningKind::Replicated)
            require(rdd.partitions == std::vector<uint32_t>{0}, "Replicated guarantee lacks its complete logical partition");
        if (guarantee.kind == PartitioningKind::Hash) {
            require(guarantee.partitions && rdd.partitions == bucket_domain(*guarantee.partitions) && guarantee.bucket_groups.empty(),
                "Hash guarantee does not match actual bucket domain");
        }
        if (guarantee.kind == PartitioningKind::Range)
            require(guarantee.partitions && guarantee.bounds &&
                rdd.partitions == bucket_domain(*guarantee.partitions) && guarantee.bucket_groups.empty(),
                "Range guarantee differs from selected Bounds/bucket domain");
        if (node.kind() == PhysicalNodeKind::Source) {
            const auto source = dynamic_cast<const SourceNode &>(node).parameters().source;
            require(rdd.source && *rdd.source == source, "SourceId differs from physical source");
            validate_source_partitions(plan.sources().at(source), rdd.source_partitions);
            std::vector<uint32_t> domain; for (const auto &split : rdd.source_partitions) domain.push_back(split.id);
            require(domain == rdd.partitions, "source partition/domain mismatch");
        } else {
            require(!rdd.source && rdd.source_partitions.empty(), "non-Source RDD owns source slices");
            if (node.inputs().empty()) {
                require(node.kind() == PhysicalNodeKind::Empty || node.kind() == PhysicalNodeKind::SingleRegion ||
                    node.kind() == PhysicalNodeKind::Values || node.kind() == PhysicalNodeKind::Generator ||
                    (node.kind() == PhysicalNodeKind::ClosedSubquery &&
                        dynamic_cast<const ClosedSubqueryNode &>(node).parameters().independent_evaluation),
                    "unconnected source-free RDD");
                require(rdd.partitions == std::vector<uint32_t>{0}, "source-free computation must occur once");
            }
        }
    }
    if (plan.result().ordered_partition_consumption || !plan.result().ordering.empty()) {
        const auto &result = graph.rdds.at(graph.result);
        const auto &properties = prepared.properties().at(result.output);
        if (properties.partitioning.kind == PartitioningKind::Range) {
            require(plan.result().ordered_partition_consumption && properties.partitioning.partitions &&
                (properties.partitioning.bounds || properties.partitioning.fixed_range_bounds) && result.partitions == bucket_domain(*properties.partitioning.partitions) &&
                ordering_satisfies(properties.ordering, plan.result().ordering),
                "ordered Range result lacks exact bucket/order proof");
        } else require(result.partitions.size() == 1, "ordered result requires the prepared Single domain");
    }
}
} // namespace lemo::physical
