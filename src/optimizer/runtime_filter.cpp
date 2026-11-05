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
        const auto safe_build=[&](const auto &self,OutputRef output)->bool {
            const auto &current=plan.node(output.node);
            if(current.kind()==PhysicalNodeKind::Source || current.kind()==PhysicalNodeKind::Empty)return true;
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
            if(options.build_has_filter && options.build_has_filter(current))return true;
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
                    const auto &columns = plan.sources().at(source).columns;
                    const auto *target = column(columns, value);
                    if (target && target->type == build_type->type)
                        result.push_back({node.id(), build.producer, build_key.ordinal, source,
                            static_cast<uint32_t>(target - columns.data()), target->type});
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
    capture_log([&] {
        LogRecord record("master","runtime_filter","INFO","runtime_filter_admission");
        record.field("skipped_no_reduction",skipped_no_reduction).field("candidates",result.size());
        emit_log(std::clog,std::move(record));
    });
    return result;
}
} // namespace cspark::physical
