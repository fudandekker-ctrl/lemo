#include "lemo/native_planning/physical.hpp"
#include <algorithm>
#include <stdexcept>

namespace lemo {
std::optional<physical::AdaptiveFragmentTemplate> prepare_native_adaptive_fragment(
    std::shared_ptr<NativePlanningSession> session, std::shared_ptr<const TaskComputationBase> checked) {
    if(!checked)throw std::invalid_argument("missing checked adaptive computation");
    const auto &original=checked->fragment();
    const auto &program=checked->region();
    if (program && program->version >= 4) return {};
    const auto &join = program ? program->nodes.front().fragment : original;
    if (join.partitioning.scope != NativePartitionScope::HashJoin ||
        join.partitioning.keys.size() != 2) return {};
    if (program) for (size_t i = 0; i < program->nodes.size(); ++i) {
        const auto &node = program->nodes[i];
        // V4 may concatenate distinct original partition recipes. The current
        // adaptive join template only rewrites one fixed input per port.
        if (node.partition_id || node.computation_identity ||
            std::any_of(node.inputs.begin(),node.inputs.end(),[](const auto &input) { return !input.nodes.empty(); })) return {};
        if (!i) {
            for (const auto &input : node.inputs)
                if (!input.external || input.node || input.read_group) return {};
        } else if (node.fragment.partitioning.scope != NativePartitionScope::RowLocal ||
                   node.inputs.size() != 1 || node.inputs.front().node != i ||
                   node.inputs.front().external) return {};
    }
    physical::AdaptiveFragmentTemplate result;
    if (program) result.computation = program->nodes.front().identity;
    result.keys = join.partitioning.keys;
    if (program) for (auto &key : result.keys) {
        const auto binding = std::find_if(program->nodes.front().inputs.begin(),
            program->nodes.front().inputs.end(), [&](const auto &p) { return p.port == key.port; });
        if (binding == program->nodes.front().inputs.end())
            throw physical::InvalidPhysicalPlan("adaptive region key binding missing");
        key.port = binding->external;
    }
    result.ordinary_join = !join.join_keys && !join.state_codec && !join.composition &&
        !join.window && !join.window_frames && !join.window_values && !join.window_ranges &&
        !join.topn && !join.range && !join.any_join && !join.set_operations &&
        !join.values && !join.subqueries && !join.generators && join.output_lineage.empty();
    result.encode = [session = std::move(session), checked = std::move(checked)](const physical::FragmentRequest &request) {
        auto encoded = encode_native_region(*session, request);
        if (const auto &program=checked->region()) {
            auto revised = *program;
            const auto &previous = revised.nodes.front().fragment;
            if (previous.sources.size() != encoded.fragment.sources.size())
                throw physical::InvalidPhysicalPlan("adaptive region input arity changed");
            for (size_t i = 0; i < previous.sources.size(); ++i)
                if (previous.sources[i].port != encoded.fragment.sources[i].port ||
                    previous.sources[i].identity != encoded.fragment.sources[i].identity ||
                    previous.sources[i].schema != encoded.fragment.sources[i].schema)
                    throw physical::InvalidPhysicalPlan("adaptive region input binding changed");
            for (auto &port : encoded.ports) {
                const auto binding = std::find_if(revised.nodes.front().inputs.begin(),
                    revised.nodes.front().inputs.end(), [&](const auto &p) { return p.port == port.native_port; });
                if (binding == revised.nodes.front().inputs.end())
                    throw physical::InvalidPhysicalPlan("adaptive region external binding missing");
                port.native_port = binding->external;
            }
            revised.nodes.front().fragment = encoded.fragment;
            auto children=checked->children();
            children.front()=encoded.checked;
            auto result=make_native_region_base(std::move(revised),checked->fragment().sources,std::move(children));
            encoded.fragment=result->fragment();
            encoded.checked=std::move(result);
        }
        return encoded;
    };
    return result;
}
} // namespace lemo
