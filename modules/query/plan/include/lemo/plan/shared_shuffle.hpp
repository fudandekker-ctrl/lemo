#pragma once
#include "lemo/plan/plan.hpp"
#include <algorithm>
#include <functional>
#include <set>
#include <tuple>

namespace lemo {
// Closed, single-key SortAggregate Final program. Constituent native codecs
// revalidate the actual sorts, state and key lineage; this only recognizes the
// supported composition, without granting output/Attempt ownership.
inline bool coalescible_sort_final_region(const NativeTaskRegion &region) {
    if (region.version!=3 || (region.nodes.size()!=3 && region.nodes.size()!=4) ||
            region.outputs.size()!=1 || region.outputs[0].port!=0 || region.outputs[0].node!=region.nodes.size()) return false;
    const size_t offset=region.nodes.size()-3;
    for (size_t i=0;i<region.nodes.size();++i) {
        const auto &node=region.nodes[i];const auto &fragment=node.fragment;
        if (!node.identity || node.shared || node.partition_id || node.computation_identity ||
                fragment.sources.size()!=1 || fragment.output_lineage.empty() || node.inputs.size()!=1 ||
                !node.inputs[0].nodes.empty() || node.inputs[0].port!=fragment.sources[0].port) return false;
        const auto scope=fragment.partitioning.scope;
        const auto format=fragment.format_version;
        if (i==offset+1) {
            // A scalar Final may combine native state inside the ordered core.
            // The driver must still authenticate the physical Spark Final.
            const bool hash_core=format==54 && scope==NativePartitionScope::HashAggregate &&
                fragment.partitioning.keys.size()==1;
            const bool state_core=format==56 && scope==NativePartitionScope::PartialAggregate &&
                fragment.state_codec && fragment.partitioning.keys.empty() && fragment.output_lineage.size()==1 &&
                fragment.output_lineage.front().source.port==fragment.sources.front().port;
            if (!hash_core && !state_core) return false;
        } else if (scope!=NativePartitionScope::RowLocal ||
                (i<offset ? (format!=21 && format!=28) : format!=66)) return false;
        const auto &input=node.inputs[0];
        if (i ? (input.node!=i || input.external || input.read_group.has_value()) : (input.node || !input.external)) return false;
    }
    return true;
}
// A fused projection followed by Partial still emits mergeable state for
// each group. The wrapper has no partition scope of its own.
inline bool coalescible_partial_region(const NativeTaskRegion &region) {
    if (region.version != 3 || region.nodes.size() != 2 ||
            region.outputs.size() != 1 || region.outputs[0].port != 0 || region.outputs[0].node != 2) return false;
    for (size_t i = 0; i < region.nodes.size(); ++i) {
        const auto &node = region.nodes[i];
        const auto &fragment = node.fragment;
        const auto scope = i == 0 ? NativePartitionScope::RowLocal : NativePartitionScope::PartialAggregate;
        if (!node.identity || node.shared || node.partition_id || node.computation_identity ||
                fragment.format_version != i + 2 || fragment.partitioning.scope != scope ||
                fragment.sources.size() != 1 || !fragment.output_lineage.empty() || node.inputs.size() != 1) return false;
        const auto &input = node.inputs.front();
        if (!input.nodes.empty() || input.read_group || input.port != fragment.sources.front().port ||
                (i == 0 ? (input.node != 0 || input.external == 0) : (input.node != 1 || input.external != 0))) return false;
    }
    return true;
}
// A closed linear aggregate pipeline can consume unions of complete reducer
// buckets. Each native node retains its checked computation; no aggregate state
// is decoded or merged by this layout proof. The source driver separately
// authenticates the physical grouped Final and Partial phases.
inline bool coalescible_aggregate_region(const NativeTaskRegion &region) {
    if (region.version != 3 || region.nodes.empty() || region.outputs.size() != 1 ||
            region.outputs[0].port != 0 || region.outputs[0].node != region.nodes.size()) return false;
    size_t aggregates = 0;
    for (size_t i = 0; i < region.nodes.size(); ++i) {
        const auto &node = region.nodes[i];
        const auto &fragment = node.fragment;
        const auto scope = fragment.partitioning.scope;
        const bool aggregate = fragment.format_version == 3 &&
            (scope == NativePartitionScope::PartialAggregate || scope == NativePartitionScope::HashAggregate);
        const bool local = fragment.format_version == 2 && scope == NativePartitionScope::RowLocal && !fragment.state_codec;
        if ((!aggregate && !local) || !node.identity || node.shared || node.partition_id || node.computation_identity ||
                fragment.sources.size() != 1 || !fragment.output_lineage.empty() || node.inputs.size() != 1 ||
                fragment.partition_pairs || fragment.topn || fragment.offset || fragment.rank || fragment.range) return false;
        const auto &input = node.inputs.front();
        if (!input.nodes.empty() || input.read_group || input.port != fragment.sources.front().port ||
                (i == 0 ? (input.node != 0 || input.external == 0) : (input.node != i || input.external != 0))) return false;
        aggregates += aggregate;
    }
    return aggregates >= 2;
}
inline bool coalescible_join_fragment(const NativeTaskFragment &fragment) {
    return fragment.partitioning.scope == NativePartitionScope::HashJoin &&
        (fragment.format_version == 2 || fragment.format_version == 65) && fragment.sources.size() == 2 &&
        fragment.output_lineage.empty() && !fragment.partition_pairs && !fragment.topn && !fragment.offset && !fragment.rank && !fragment.range;
}
// One qualified Hash Join leaf followed by a closed linear local/Partial
// pipeline. The source adapter separately authenticates physical Join/read
// identities and partial phases before granting a layout revision.
inline bool coalescible_join_region(const NativeTaskRegion &region) {
    if (region.version != 3 || region.nodes.empty() || region.outputs.size() != 1 ||
            region.outputs[0].port != 0 || region.outputs[0].node != region.nodes.size()) return false;
    for (size_t i = 0; i < region.nodes.size(); ++i) {
        const auto &node = region.nodes[i]; const auto &fragment = node.fragment;
        if (!node.identity || node.shared || node.partition_id || node.computation_identity ||
                !fragment.output_lineage.empty() || fragment.partition_pairs || fragment.topn || fragment.offset || fragment.rank || fragment.range)
            return false;
        if (i == 0) {
            if (!coalescible_join_fragment(fragment) || node.inputs.size() != 2) return false;
            std::set<uint32_t> external, ports;
            for (const auto &input : node.inputs) {
                if (input.node || !input.nodes.empty() || input.read_group || !input.external ||
                        !external.insert(input.external).second || !ports.insert(input.port).second ||
                        std::none_of(fragment.sources.begin(),fragment.sources.end(),[&](const auto &source) { return source.port == input.port; })) return false;
            }
        } else {
            const bool local = fragment.format_version == 2 && fragment.partitioning.scope == NativePartitionScope::RowLocal && !fragment.state_codec;
            const bool partial = fragment.format_version == 3 && fragment.partitioning.scope == NativePartitionScope::PartialAggregate;
            if ((!local && !partial) || fragment.sources.size() != 1 || node.inputs.size() != 1) return false;
            const auto &input = node.inputs.front();
            if (input.node != i || input.external || !input.nodes.empty() || input.read_group || input.port != fragment.sources.front().port) return false;
        }
    }
    return true;
}
// Within one terminal computation, a row-local reader must feed exactly
// one real Broadcast Hash Join probe and must not publish its own output.
inline bool broadcast_probe_leaf(const NativeTaskRegion &region, size_t leaf_index) {
    const auto &leaf = region.nodes.at(leaf_index);
    const auto &fragment = leaf.fragment;
    if (fragment.partitioning.scope != NativePartitionScope::RowLocal || fragment.sources.size() != 1 ||
            leaf.shared || leaf.partition_id || leaf.inputs.size() != 1 || fragment.topn ||
            fragment.offset || fragment.rank || fragment.range || !fragment.output_lineage.empty()) return false;
    const auto index = uint32_t(leaf_index + 1);
    if (std::any_of(region.outputs.begin(),region.outputs.end(),
            [&](const auto &output) { return output.node == index; })) return false;
    unsigned consumers = 0;
    for (const auto &node : region.nodes) for (const auto &binding : node.inputs) {
        if (std::find(binding.nodes.begin(),binding.nodes.end(),index) != binding.nodes.end()) return false;
        if (binding.node != index) continue;
        if (node.fragment.partitioning.scope != NativePartitionScope::BroadcastJoin ||
                !native_probe_port(node.fragment.partitioning,binding.port)) return false;
        ++consumers;
    }
    return consumers == 1;
}
// Derived immutable layout evidence. This owns no selected Attempt or location.
// Build once for a plan, not once for every reduce partition.
class PlanShuffleDomains {
public:
    struct Domain {
        uint32_t stage = 0, port = 0, exchange = 0, buckets = 0;
        ExchangeKind kind = ExchangeKind::Hash;
        std::shared_ptr<const std::vector<uint32_t>> maps;
    };
    template<class Plan> explicit PlanShuffleDomains(const Plan &plan, bool task_domains_checked = false) {
        for (const auto &stage : plan.stages) {
            if (task_domains_checked && stage.exchanges.empty()) continue;
            auto maps = std::make_shared<std::vector<uint32_t>>();
            for (const auto &task : stage.tasks) maps->push_back(task.id);
            std::sort(maps->begin(),maps->end());
            require(std::adjacent_find(maps->begin(),maps->end()) == maps->end(),
                "invalid producer Task domain");
            for (const auto &exchange : stage.exchanges) {
                Domain domain{stage.id,exchange.port,exchange.id,exchange.buckets,exchange.kind,maps};
                require(domains_.emplace(std::make_pair(stage.id,exchange.port),std::move(domain)).second,
                    "duplicate producing output domain");
            }
        }
    }
    const Domain &domain(const ProducerPartition &producer) const {
        const auto found = domains_.find({producer.stage_id,producer.port});
        if (found == domains_.end()) {
            std::string detail="shared Shuffle: shared read has no producing Exchange: stage="+
                std::to_string(producer.stage_id)+" port="+std::to_string(producer.port)+" domains=";
            size_t shown=0;
            for (const auto &entry:domains_) {
                if (shown++==8) {detail+="...";break;}
                detail+="("+std::to_string(entry.first.first)+","+std::to_string(entry.first.second)+")";
            }
            throw std::invalid_argument(detail);
        }
        return found->second;
    }
    template<class Input> const Domain &check(const Input &input) const {
        require(input.shuffle && input.producer && input.uri.empty() && !input.empty && !input.range,
            "shared read must name one whole Exchange domain");
        const auto &producer = *input.producer;
        const auto &read = *input.shuffle;
        const auto &value = domain(producer);
        require(read.map_begin <= read.map_end && read.map_end <= value.maps->size() &&
            (read.map_begin < read.map_end || value.maps->empty()),"shared map range outside domain");
        require(value.maps->empty() ? producer.task_id == 0 : producer.task_id == value.maps->at(read.map_begin),"shared map anchor differs from stable domain");
        require(producer.partition < read.bucket_end && read.bucket_end <= value.buckets,
            "shared bucket range outside Exchange");
        return value;
    }
    // Use only at a runtime read boundary. Planning/validation uses the domain
    // and interval proof directly; it must not collect this Cartesian traversal.
    template<class F> void for_each_block(const PlanInput &input, F visit) const {
        const auto &value = check(input);
        const auto &read = *input.shuffle;
        for (uint32_t bucket = input.producer->partition; bucket < read.bucket_end; ++bucket)
            for (uint32_t map = read.map_begin; map < read.map_end; ++map)
                visit(ProducerPartition{value.stage,value.maps->at(map),bucket,value.port});
    }
    uint64_t block_count(const PlanInput &input) const {
        check(input);
        return uint64_t(input.shuffle->map_end - input.shuffle->map_begin) *
            (input.shuffle->bucket_end - input.producer->partition);
    }
private:
    static void require(bool valid,const char *message) {
        if (!valid) throw std::invalid_argument(std::string("shared Shuffle: ") + message);
    }
    std::map<std::pair<uint32_t,uint32_t>,Domain> domains_;
};

// Sweep rectangles over original bucket boundaries. Storage is proportional to
// read specs, not maps*buckets. Non-overlap plus exact covered length proves the
// full stable map domain without enumerating its blocks.
class SharedShuffleCoverage {
public:
    template<class Input> void add(const PlanShuffleDomains::Domain &domain,const Input &input,uint32_t consumer) {
        if (domain_ && (domain_->stage != domain.stage || domain_->port != domain.port || domain_->exchange != domain.exchange))
            throw std::invalid_argument("shared coverage mixes Exchanges");
        domain_ = &domain;
        reads_.push_back({*input.shuffle,input.producer->partition,consumer});
    }
    bool complete(uint32_t first,uint32_t last,bool one_consumer_per_bucket,
            bool selected_buckets_only = false) const {
        if (!domain_ || first >= last || last > domain_->buckets) return false;
        struct Event {uint32_t bucket; bool add; size_t read;};
        std::vector<Event> events;
        for (size_t i = 0; i < reads_.size(); ++i) {
            const auto &read = reads_[i];
            if (read.begin < first || read.range.bucket_end > last) return false;
            events.push_back({read.begin,true,i}); events.push_back({read.range.bucket_end,false,i});
        }
        std::sort(events.begin(),events.end(),[](const auto &a,const auto &b) {
            return std::tie(a.bucket,a.add,a.read) < std::tie(b.bucket,b.add,b.read);
        });
        std::map<uint32_t,std::pair<uint32_t,uint32_t>> active;
        std::map<uint32_t,size_t> consumers;
        uint64_t covered = 0; uint32_t previous = first;
        for (const auto &event : events) {
            if (event.bucket != previous) {
                const bool omitted = selected_buckets_only && consumers.empty() && !covered && active.empty();
                if (!omitted && (consumers.empty() || covered != domain_->maps->size() || (one_consumer_per_bucket && consumers.size() != 1))) return false;
                previous = event.bucket;
            }
            const auto &read = reads_[event.read];
            const auto length = read.range.map_end-read.range.map_begin;
            if (event.add) {
                auto next = active.lower_bound(read.range.map_begin);
                if ((next != active.end() && next->first < read.range.map_end) ||
                    (next != active.begin() && std::prev(next)->second.first > read.range.map_begin)) return false;
                if (!active.emplace(read.range.map_begin,std::make_pair(read.range.map_end,read.consumer)).second) return false;
                covered += length; ++consumers[read.consumer];
            } else {
                auto found = active.find(read.range.map_begin);
                if (found == active.end() || found->second != std::make_pair(read.range.map_end,read.consumer)) return false;
                active.erase(found); covered -= length;
                if (!--consumers.at(read.consumer)) consumers.erase(read.consumer);
            }
        }
        return (previous == last || selected_buckets_only) && covered == 0 && active.empty();
    }
    const PlanShuffleDomains::Domain &domain() const { return *domain_; }
private:
    struct Read {SharedShuffleRead range; uint32_t begin,consumer;};
    const PlanShuffleDomains::Domain *domain_ = nullptr;
    std::vector<Read> reads_;
};

// AQE combines logical intervals, never their per-map block lists. Exact
// duplicates are the same repeated build domain, not repeated rows to consume.
inline void append_shared_plan_input(PlanTask &task,PlanInputPort &port,PlanInput input) {
    if (input.shuffle) for (auto index : port.inputs) {
        auto &previous = task.inputs.at(index);
        if (!previous.shuffle || !previous.producer || !input.producer ||
            previous.producer->stage_id != input.producer->stage_id || previous.producer->port != input.producer->port) continue;
        auto &a = *previous.shuffle; const auto &b = *input.shuffle;
        if (a.map_begin == b.map_begin && a.map_end == b.map_end) {
            if (previous.producer->partition == input.producer->partition && a.bucket_end == b.bucket_end) return;
            if (a.bucket_end == input.producer->partition) { a.bucket_end = b.bucket_end; return; }
            if (b.bucket_end == previous.producer->partition) { previous.producer->partition=input.producer->partition; return; }
        }
        if (previous.producer->partition == input.producer->partition && a.bucket_end == b.bucket_end) {
            if (a.map_end == b.map_begin) { a.map_end=b.map_end; return; }
            if (b.map_end == a.map_begin) { a.map_begin=b.map_begin; previous.producer->task_id=input.producer->task_id; return; }
        }
    }
    port.inputs.push_back(static_cast<uint32_t>(task.inputs.size())); task.inputs.push_back(std::move(input));
}
} // namespace lemo
