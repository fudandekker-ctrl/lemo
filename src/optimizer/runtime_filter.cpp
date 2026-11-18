#include "cspark/optimizer/runtime_filter.hpp"
#include "cspark/common/log_record.hpp"
#include <algorithm>
#include <set>

namespace cspark::physical {
namespace {
bool integer_key(const duckdb::LogicalType &type) {
    using T = duckdb::LogicalTypeId;
    return type.id() == T::TINYINT || type.id() == T::SMALLINT ||
        type.id() == T::INTEGER || type.id() == T::BIGINT;
}
const PhysicalColumn *column(const Columns &columns, ValueId value) {
    const PhysicalColumn *found = nullptr;
    for (const auto &candidate : columns) if (candidate.value == value) {
        if (found) return nullptr; // Repeated values require an explicit slot proof.
        found = &candidate;
    }
    return found;
}
// Equality lineage and a worklist over existing small broadcast domains. A
// reduced dimension can publish another key without copying a Join subtree or
// introducing a new execution owner. Only single-consumer, safe paths qualify.
void propagate_domains(const PhysicalPlan &plan, const RuntimeFilterPathProof &prove,
    const RuntimeFilterOptions &options, std::vector<RuntimeFilterCandidate> &result) {
    struct Key { SourceId source; ValueId value; uint32_t column; duckdb::LogicalType type; };
    struct Edge { Key from, to; NodeId join; };
    struct Domain { OutputRef output; NodeId join; bool filtered; bool row_filter; };
    std::map<OutputRef,size_t> consumers;
    for(const auto &entry:plan.nodes())for(const auto &in:entry.second->inputs())++consumers[in.producer];
    const auto spec=[](const PhysicalNode &node)->const JoinSpec * {
        if(node.kind()==PhysicalNodeKind::HashPartitionedJoin)
            return &dynamic_cast<const HashPartitionedJoinNode &>(node).parameters();
        if(node.kind()==PhysicalNodeKind::BroadcastJoin)
            return &dynamic_cast<const BroadcastJoinNode &>(node).parameters().join;
        return nullptr;
    };
    const auto resolve=[&](const auto &self,OutputRef output,ValueId value,bool restrict_source)->std::optional<Key> {
        if(consumers[output]!=1)return {};
        const auto &node=plan.node(output.node);
        const auto *field=column(plan.output(output).columns,value);
        if(!field || field->role!=ValueRole::Business || !integer_key(field->type))return {};
        if(node.kind()==PhysicalNodeKind::Source) {
            const auto id=dynamic_cast<const SourceNode &>(node).parameters().source;
            const auto &columns=plan.sources().at(id).columns;
            const auto *source=column(columns,value);
            if(source)return Key{id,value,static_cast<uint32_t>(source-columns.data()),field->type};
            return {};
        }
        const auto *join=spec(node);
        if(node.kind()!=PhysicalNodeKind::Exchange && node.kind()!=PhysicalNodeKind::PartitionLocal && !join)return {};
        if(restrict_source && node.kind()!=PhysicalNodeKind::Exchange && !prove(node,value))return {};
        std::optional<Key> found;
        for(size_t i=0;i<node.inputs().size();++i) {
            // Filtering a preserved outer side is safe; its null-supplying
            // side must never be pruned using a predicate above that Join.
            if(join && join->type!=JoinType::Inner &&
                !(join->type==JoinType::Left && i==0) && !(join->type==JoinType::Right && i==1))continue;
            const auto &in=node.inputs()[i];
            if(!column(in.columns,value))continue;
            auto key=self(self,in.producer,value,restrict_source);
            if(key) {if(found)return {};found=std::move(key);}
        }
        return found;
    };
    std::map<SourceId,Domain> domains;
    std::vector<Edge> edges;
    for(const auto &entry:plan.nodes()) {
        const auto &node=*entry.second;
        if(node.kind()==PhysicalNodeKind::BroadcastJoin) {
            const auto &broadcast=dynamic_cast<const BroadcastJoinNode &>(node).parameters();
            const auto input=std::find_if(node.inputs().begin(),node.inputs().end(),[&](const auto &in){return in.port==broadcast.build_port;});
            auto output=input->producer, estimated=output;
            auto estimate=plan.estimates().find(estimated);
            while(estimate==plan.estimates().end()) {
                const auto &current=plan.node(estimated.node);
                if(current.kind()!=PhysicalNodeKind::Exchange || current.inputs().size()!=1)break;
                estimated=current.inputs().front().producer;estimate=plan.estimates().find(estimated);
            }
            if(estimate!=plan.estimates().end() && estimate->second.bytes && *estimate->second.bytes<=options.maximum_bridge_bytes) {
                bool filtered=false;
                for(;;) {
                    const auto &current=plan.node(output.node);
                    filtered=filtered || (options.build_has_filter && options.build_has_filter(current));
                    if(current.kind()==PhysicalNodeKind::Source) {
                        const auto source=dynamic_cast<const SourceNode &>(current).parameters().source;
                        domains.emplace(source,Domain{input->producer, node.id(), filtered,
                            *estimate->second.bytes<=options.maximum_build_bytes});
                        break;
                    }
                    if((current.kind()!=PhysicalNodeKind::Exchange && current.kind()!=PhysicalNodeKind::PartitionLocal) ||
                        current.inputs().size()!=1 || (current.kind()==PhysicalNodeKind::PartitionLocal && !prove(current,ValueId{})))break;
                    output=current.inputs().front().producer;
                }
            }
        }
        const auto *join=spec(node);
        if(!join || join->type!=JoinType::Inner || !prove(node,ValueId{}))continue;
        for(const auto &key:join->keys) {
            if(key.equality!=EqualityMode::Ordinary)continue;
            // Reading a superset from the producer is not a pruning action.
            // Only the target route must be movable across evaluation barriers;
            // never suppress an unrelated throwing producer to filter its peer.
            const auto add=[&](const PhysicalValueRef &from,const PhysicalValueRef &to) {
                auto origin=resolve(resolve,from.output,from.value,false);
                // A non-movable producer must finish behind an existing
                // materialization boundary. Otherwise an empty filtered peer
                // could short-circuit evaluation of its throwing pipeline.
                if(origin && !resolve(resolve,from.output,from.value,true) &&
                    plan.node(from.output.node).kind()!=PhysicalNodeKind::Exchange)return;
                auto target=resolve(resolve,to.output,to.value,true);
                if(origin && target && origin->source!=target->source && origin->type==target->type)
                    edges.push_back({*origin,*target,node.id()});
            };
            add(key.left,key.right);add(key.right,key.left);
        }
    }
    std::map<SourceId,unsigned> reached;
    for(const auto &entry:domains)if(entry.second.filtered && entry.second.row_filter)reached.emplace(entry.first,0);
    unsigned maximum_hops=0;
    bool changed=true;
    while(changed && result.size()<options.maximum_filters) {
        changed=false;
        for(const auto &edge:edges) {
            if(result.size()>=options.maximum_filters)break;
            const auto root=reached.find(edge.from.source);
            const auto domain=domains.find(edge.from.source);
            if(root==reached.end() || domain==domains.end() || reached.count(edge.to.source))continue;
            const auto &columns=plan.output(domain->second.output).columns;
            const auto *field=column(columns,edge.from.value);
            if(!field || field->type!=edge.from.type)continue;
            const auto ordinal=static_cast<uint32_t>(field-columns.data());
            const auto duplicate=std::any_of(result.begin(),result.end(),[&](const auto &candidate) {
                return candidate.build==domain->second.output && candidate.build_column==ordinal &&
                    candidate.source==edge.to.source && candidate.source_column==edge.to.column;
            });
            if(!duplicate)result.push_back({edge.join,domain->second.output,ordinal,edge.to.source,edge.to.column,edge.to.type});
            const auto depth=root->second+1;
            reached.emplace(edge.to.source,depth);maximum_hops=std::max(maximum_hops,depth);changed=true;
        }
    }
    if (options.partition_target) for (const auto &edge : edges) {
        if (result.size() >= options.maximum_filters) break;
        const auto domain = domains.find(edge.from.source);
        if (domain == domains.end() || !domain->second.filtered || domain->second.join != edge.join ||
            !options.partition_target(plan.sources().at(edge.to.source),edge.to.column)) continue;
        const auto &columns = plan.output(domain->second.output).columns;
        const auto *field = column(columns,edge.from.value);
        if (!field || field->type != edge.from.type) continue;
        const auto ordinal = static_cast<uint32_t>(field - columns.data());
        if (std::none_of(result.begin(),result.end(),[&](const auto &candidate) {
            return candidate.build == domain->second.output && candidate.build_column == ordinal &&
                candidate.source == edge.to.source && candidate.source_column == edge.to.column;
        })) result.push_back({edge.join,domain->second.output,ordinal,edge.to.source,edge.to.column,edge.to.type,true});
    }
    capture_log([&] {
        LogRecord record("master","runtime_filter","INFO","runtime_filter_propagation");
        record.field("domains",domains.size()).field("equality_edges",edges.size()).field("reached_sources",reached.size())
            .field("maximum_hops",maximum_hops);emit_log(std::clog,std::move(record));
    });
}

}
std::vector<RuntimeFilterCandidate> select_runtime_filters(const PhysicalPlan &plan,
    const RuntimeFilterPathProof &prove, const RuntimeFilterOptions &options) {
    std::vector<RuntimeFilterCandidate> result;
    if (!options.enabled || !options.maximum_filters || !options.maximum_build_bytes || !prove) return result;
    plan.validate();
    uint64_t skipped_no_reduction=0;
    std::map<OutputRef,size_t> consumers;
    for(const auto &entry:plan.nodes())for(const auto &input:entry.second->inputs())++consumers[input.producer];
    for (const auto &entry : plan.nodes()) {
        const auto &node = *entry.second;
        if (node.kind() != PhysicalNodeKind::BroadcastJoin) continue;
        const auto &spec = dynamic_cast<const BroadcastJoinNode &>(node).parameters();
        if (spec.join.type != JoinType::Inner) continue;
        if(!prove(node,ValueId{}))continue;
        const auto port = [&](uint32_t id) -> const InputPort & {
            return *std::find_if(node.inputs().begin(), node.inputs().end(),
                [&](const auto &input) { return input.port == id; });
        };
        const auto &build = port(spec.build_port), &probe = port(spec.probe_port);
        const auto filtering_semi = [](const PhysicalNode &current) {
            return current.kind() == PhysicalNodeKind::HashPartitionedJoin &&
                dynamic_cast<const HashPartitionedJoinNode &>(current).parameters().type == JoinType::RightSemi;
        };
        const auto safe_build=[&](const auto &self,OutputRef output)->bool {
            const auto &current=plan.node(output.node);
            // A selected RIGHT_SEMI output is already the complete filtered
            // business key domain. Its producer must finish before optional
            // scan pruning; no predicate is re-evaluated on the Master.
            if(current.kind()==PhysicalNodeKind::Source || current.kind()==PhysicalNodeKind::Empty || filtering_semi(current))return true;
            if(current.kind()==PhysicalNodeKind::Exchange)
                return current.inputs().size()==1 && self(self,current.inputs().front().producer);
            if(current.kind()!=PhysicalNodeKind::PartitionLocal || !prove(current,ValueId{}))return false;
            return current.inputs().size()==1 && self(self,current.inputs().front().producer);
        };
        if(!safe_build(safe_build,build.producer))continue;
        auto estimated_output=build.producer;
        auto estimate=plan.estimates().find(estimated_output);
        while(estimate==plan.estimates().end()) {
            const auto &current=plan.node(estimated_output.node);
            if(current.kind()!=PhysicalNodeKind::Exchange || current.inputs().size()!=1)break;
            estimated_output=current.inputs().front().producer;
            estimate=plan.estimates().find(estimated_output);
        }
        if (estimate == plan.estimates().end() || !estimate->second.bytes ||
            *estimate->second.bytes > options.maximum_build_bytes) continue;
        // Like Doris' effective-source pruning, require a reducing business
        // predicate on the safe build chain. A small unfiltered dimension is
        // not evidence of useful probe reduction. Unknown statistics do not
        // justify inventing an NDV or a selectivity estimate.
        const auto filtered_build=[&](const auto &self,OutputRef output)->bool {
            const auto &current=plan.node(output.node);
            if(filtering_semi(current) || (options.build_has_filter && options.build_has_filter(current)))return true;
            if((current.kind()==PhysicalNodeKind::Exchange || current.kind()==PhysicalNodeKind::PartitionLocal) &&
                current.inputs().size()==1)return self(self,current.inputs().front().producer);
            return false;
        };
        if(!filtered_build(filtered_build,build.producer)) {++skipped_no_reduction;continue;}
        for (const auto &key : spec.join.keys) {
            if (key.equality != EqualityMode::Ordinary) continue;
            const auto &build_key = build.producer == key.left.output ? key.left : key.right;
            const auto &probe_key = probe.producer == key.left.output ? key.left : key.right;
            const auto *build_type = column(build.columns, build_key.value);
            const auto *probe_type = column(probe.columns, probe_key.value);
            if (!build_type || !probe_type || !integer_key(build_type->type) ||
                build_type->type != probe_type->type || build_type->role != ValueRole::Business ||
                probe_type->role != ValueRole::Business) continue;
            std::set<OutputRef> visited;
            const auto walk = [&](const auto &self, OutputRef output, ValueId value) -> void {
                if (result.size() >= options.maximum_filters || !visited.insert(output).second) return;
                if(consumers[output]!=1)return; // Do not filter a shared evaluation for just one consumer.
                const auto &current = plan.node(output.node);
                if (!column(plan.output(output).columns, value)) return;
                if (current.kind() == PhysicalNodeKind::Source) {
                    const auto source = dynamic_cast<const SourceNode &>(current).parameters().source;
                    const auto &fixed = plan.sources().at(source);
                    const auto *target = column(fixed.columns, value);
                    if (!target || target->type != build_type->type) return;
                    const auto ordinal = static_cast<uint32_t>(target - fixed.columns.data());
                    result.push_back({node.id(), build.producer, build_key.ordinal, source, ordinal, target->type});
                    return;
                }
                bool transparent = current.kind() == PhysicalNodeKind::Exchange;
                if (current.kind() == PhysicalNodeKind::PartitionLocal) transparent = prove(current, value);
                if (current.kind() == PhysicalNodeKind::HashPartitionedJoin)
                    transparent = dynamic_cast<const HashPartitionedJoinNode &>(current).parameters().type == JoinType::Inner && prove(current, value);
                if (current.kind() == PhysicalNodeKind::BroadcastJoin)
                    transparent = dynamic_cast<const BroadcastJoinNode &>(current).parameters().join.type == JoinType::Inner && prove(current, value);
                if (!transparent) return;
                for (const auto &input : current.inputs()) {
                    if (!column(input.columns, value)) continue;
                    const auto binding = std::find_if(input.bindings.begin(), input.bindings.end(),
                        [&](const auto &slot) { return slot.value == value; });
                    if (binding != input.bindings.end()) self(self, input.producer, value);
                }
            };
            walk(walk, probe.producer, probe_key.value);
        }
    }
    propagate_domains(plan,prove,options,result);
    capture_log([&] {
        LogRecord record("master","runtime_filter","INFO","runtime_filter_admission");
        record.field("skipped_no_reduction",skipped_no_reduction).field("candidates",result.size());
        emit_log(std::clog,std::move(record));
    });
    return result;
}
} // namespace cspark::physical
