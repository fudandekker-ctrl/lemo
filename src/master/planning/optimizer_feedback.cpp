#include "cspark/master/optimizer_feedback.hpp"
#include "cspark/master/relational_planning.hpp"
#include <algorithm>
#include <set>
#include <iostream>
#include <stdexcept>

namespace cspark {
std::shared_ptr<const OptimizerFeedbackPlan> make_optimizer_feedback_plan(const RelationalCompilation &compiled, size_t max_nodes) {
    if (max_nodes > 10000) throw std::invalid_argument("feedback node budget exceeds 10000");
    validate_relational_compilation(compiled);
    auto result = std::shared_ptr<OptimizerFeedbackPlan>(new OptimizerFeedbackPlan);
    // Codec round-trip detaches caller-owned expression aliases as well as values.
    encode_plan(compiled.plan, "optimizer-feedback", &result->original_);
    std::map<uint32_t, OptimizerFeedbackNode> nodes;
    for (const auto &binding : compiled.bindings) {
        OptimizerFeedbackNode value;
        value.node = value.canonical_node = binding.node;
        value.estimated_rows = binding.statistics.rows;
        value.estimated_logical_bytes = binding.statistics.logical_bytes;
        value.rows_upper_bound = binding.statistics.rows_upper_bound;
        value.unavailable = "no-complete-materialized-boundary";
        // Links describe local values. Require a producer (not a repeated Stage read),
        // the same output port, and exactly every original task of one Stage.
        std::map<std::pair<uint32_t,uint32_t>, std::set<uint32_t>> coverage;
        for (const auto &link : compiled.links) {
            if (link.logical_node != binding.node || link.reused_exchange) continue;
            if (link.input_port) {
                const auto stage = std::find_if(compiled.plan.stages.begin(), compiled.plan.stages.end(),
                    [&](const auto &s) { return s.id == link.stage; });
                const auto task = std::find_if(stage->tasks.begin(), stage->tasks.end(),
                    [&](const auto &t) { return t.id == link.task; });
                const auto read = std::find_if(task->input_ports.begin(), task->input_ports.end(),
                    [&](const auto &p) { return p.port == *link.input_port; });
                if (read == task->input_ports.end() || std::any_of(read->inputs.begin(), read->inputs.end(),
                    [&](auto index) { return bool(task->inputs.at(index).producer); })) continue;
            }
            for (auto port : link.output_ports) coverage[{link.stage,port}].insert(link.task);
        }
        for (const auto &candidate : coverage) {
            const auto stage = std::find_if(compiled.plan.stages.begin(), compiled.plan.stages.end(),
                [&](const auto &s) { return s.id == candidate.first.first; });
            if (stage == compiled.plan.stages.end() || is_table_output(*stage) || stage->tasks.empty()) continue;
            if (candidate.second.size() != stage->tasks.size()) continue;
            if (!std::all_of(stage->tasks.begin(), stage->tasks.end(),
                [&](const auto &task) { return candidate.second.count(task.id); })) continue;
            if (value.boundary) {
                value.boundary.reset(); value.unavailable = "ambiguous-materialized-boundary"; break;
            }
            value.boundary = OptimizerFeedbackBoundary{candidate.first.first,candidate.first.second};
            value.unavailable.clear();
        }
        nodes.emplace(value.node, std::move(value));
        if (binding.decision.fused_sort) {
            OptimizerFeedbackNode fused;
            fused.node = fused.canonical_node = *binding.decision.fused_sort;
            fused.unavailable = "fused-logical-output";
            nodes.emplace(fused.node, std::move(fused));
        }
    }
    for (const auto &alias : compiled.identity_aliases) {
        if (nodes.count(alias.first)) continue;
        auto target = alias.second;
        std::set<uint32_t> seen{alias.first};
        while (compiled.identity_aliases.count(target) && !nodes.count(target)) {
            if (!seen.insert(target).second) throw std::invalid_argument("cyclic feedback identity alias");
            target = compiled.identity_aliases.at(target);
        }
        const auto found = nodes.find(target);
        OptimizerFeedbackNode value;
        if (found != nodes.end()) value = found->second;
        else { value.canonical_node = target; value.unavailable = "retired-logical-output"; }
        value.node = alias.first; nodes.emplace(value.node, std::move(value));
    }
    for (auto node : compiled.original_logical_nodes) if (!nodes.count(node)) {
        OptimizerFeedbackNode retired;
        retired.node = retired.canonical_node = node;
        retired.unavailable = "retired-logical-output"; nodes.emplace(retired.node, std::move(retired));
    }
    for (const auto &entry : nodes) {
        if (result->nodes_.size() < max_nodes) result->nodes_.push_back(entry.second);
        else ++result->omitted_;
    }
    return result;
}
CompiledQuery compile_feedback_query(const BoundPlan &bound, const TableCatalog &sources, uint32_t partitions,
    JoinStrategy strategy, ScanPlanningOptions scan, RelationalOptimizerOptions optimizer) {
    if (!bound.graph) return lower_bound_plan(bound, sources, partitions, strategy, scan, optimizer);
    auto compiled = compile_bound_graph(bound, sources, partitions, strategy, scan, optimizer);
    std::shared_ptr<const OptimizerFeedbackPlan> feedback;
    try { feedback = make_optimizer_feedback_plan(compiled); }
    catch (const std::exception &error) { std::cerr << "Optimizer feedback snapshot unavailable: " << error.what() << '\n'; }
    return {std::move(compiled.plan), std::move(feedback)};
}
} // namespace cspark
