#include "cspark/master/optimizer_feedback.hpp"
#include "cspark/master/plan_comparison.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
const char *kind_name(StatisticsKind kind) {
    switch (kind) {
    case StatisticsKind::Exact: return "exact";
    case StatisticsKind::UpperBound: return "upper";
    case StatisticsKind::Estimated: return "estimated";
    default: return "unknown";
    }
}
void count(std::ostream &out, const CountEstimate &estimate) {
    if (estimate.value) out << *estimate.value; else out << "unknown";
    static const char *origins[] = {"unknown", "provided", "parquet-footer", "full-scan", "derived", "type-model"};
    static const char *reasons[] = {"none", "not-collected", "not-in-metadata", "requires-scan", "unsupported-type",
        "unsupported-source", "unsupported-value", "incomplete-metadata", "invalid-metadata", "budget-exceeded",
        "no-non-null-values", "not-applicable", "missing-input", "overflow"};
    const auto origin = size_t(estimate.evidence.origin), reason = size_t(estimate.evidence.unavailable);
    out << ' ' << kind_name(estimate.kind) << " origin " << (origin < std::size(origins) ? origins[origin] : "unknown")
        << " unavailable " << (reason < std::size(reasons) ? reasons[reason] : "unknown");
}
void add(uint64_t &value, uint64_t increment) {
    if (increment > UINT64_MAX - value) throw std::invalid_argument("optimizer feedback count overflow");
    value += increment;
}
}
OptimizerFeedbackReport collect_optimizer_feedback(const OptimizerFeedbackPlan &evidence,
    const ExecutionPlan &original, const ExecutionPlan &effective, const std::string &query,
    const std::string &digest, const std::map<uint32_t, std::vector<ResultManifest>> &selected) {
    if (!same_adaptive_plan(evidence.original_, original))
        throw std::invalid_argument("optimizer feedback original plan mismatch");
    // Use the same closed selected-layout/identity/overflow validation as Stage
    // statistics. A caller cannot supply failed or duplicate attempts as totals.
    const auto statistics = summarize_stages(effective, query, digest, selected);
    // Equal consumer definitions do not prove equal upstream production. Keep
    // the complete fixed-source context and transitive producer closure stable.
    const bool same_sources = adaptive_comparison_detail::Comparison::sequence(original.snapshots,effective.snapshots);
    std::map<uint32_t, const PlanStage *> before, after;
    for (const auto &stage : original.stages) before.emplace(stage.id,&stage);
    for (const auto &stage : effective.stages) after.emplace(stage.id,&stage);
    std::map<uint32_t, bool> stable_lineage;
    for (auto id : validate_plan(effective)) {
        const auto &stage = *after.at(id);
        bool stable = same_sources && before.count(id) && adaptive_comparison_detail::Comparison::same(*before.at(id),stage);
        for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
            if (input.producer) stable = stable && stable_lineage.at(input.producer->stage_id);
        stable_lineage.emplace(id,stable);
    }
    OptimizerFeedbackReport result{query, digest, "available", {}, evidence.omitted_};
    for (const auto &expected : evidence.nodes_) {
        OptimizerNodeFeedback value;
        value.expected = expected;
        value.observation = expected.unavailable;
        value.row_comparison = "actual-unknown";
        if (expected.boundary) {
            const auto id = expected.boundary->stage, port = expected.boundary->port;
            const auto old = std::find_if(original.stages.begin(), original.stages.end(), [&](const auto &s) { return s.id == id; });
            const auto now = std::find_if(effective.stages.begin(), effective.stages.end(), [&](const auto &s) { return s.id == id; });
            const auto actual = statistics.find(id);
            if (now == effective.stages.end() || old == original.stages.end() ||
                !adaptive_comparison_detail::Comparison::same(*old, *now)) {
                value.observation = "effective-stage-changed";
            } else if (!same_sources) {
                value.observation = "effective-source-context-changed";
            } else if (!stable_lineage.at(id)) {
                value.observation = "effective-input-lineage-changed";
            } else if (actual == statistics.end()) {
                value.observation = "missing-selected-stage";
            } else {
                uint64_t rows = 0, bytes = 0;
                bool found = false;
                for (const auto &partition : actual->second.port_partitions) if (partition.first.first == port) {
                    found = true; add(rows, partition.second.rows); add(bytes, partition.second.stored_bytes);
                }
                if (!found) value.observation = "missing-selected-port";
                else {
                    value.actual_rows = rows; value.actual_stored_bytes = bytes;
                    value.observation = "complete-selected-stage-output";
                    value.selected_tasks = actual->second.selected.size();
                    const auto end = actual->second.selected.begin() + std::min<size_t>(64, value.selected_tasks);
                    value.selected.assign(actual->second.selected.begin(), end);
                    if (expected.rows_upper_bound) value.within_upper_bound = rows <= *expected.rows_upper_bound;
                    if (!expected.estimated_rows.value || expected.estimated_rows.kind == StatisticsKind::Unknown)
                        value.row_comparison = "estimate-unknown";
                    else {
                        const auto estimate = *expected.estimated_rows.value;
                        if (expected.estimated_rows.kind == StatisticsKind::UpperBound)
                            value.row_comparison = rows <= estimate ? "within-upper" : "exceeds-upper";
                        else if (expected.estimated_rows.kind == StatisticsKind::Exact)
                            value.row_comparison = rows == estimate ? "exact-match" : "exact-mismatch";
                        else if (!rows || !estimate) {
                            value.row_comparison = rows == estimate ? "estimated" : "zero-mismatch";
                            if (rows == estimate) value.row_q_error = 1;
                        } else {
                            value.row_comparison = "estimated";
                            value.row_q_error = static_cast<long double>(std::max(rows, estimate)) / std::min(rows, estimate);
                        }
                    }
                }
            }
        }
        result.nodes.push_back(std::move(value));
    }
    return result;
}
std::string encode_optimizer_feedback(const OptimizerFeedbackReport &report) {
    constexpr size_t max_bytes = 1024 * 1024;
    std::ostringstream out;
    out << "cspark_optimizer_feedback 1\nvalidity published_computation_only\nquery " << std::quoted(report.query_id)
        << " original_plan_sha256 " << report.original_plan_sha256 << "\navailability " << report.availability
        << " nodes " << report.nodes.size() << " omitted_nodes " << report.omitted_nodes << '\n';
    size_t rendered = 0;
    for (const auto &node : report.nodes) {
        std::ostringstream entry;
        entry << "node " << node.expected.node << " canonical " << node.expected.canonical_node
            << " observation " << node.observation;
        if (node.expected.boundary) entry << " stage " << node.expected.boundary->stage << " port " << node.expected.boundary->port;
        entry << "\nestimated_rows "; count(entry, node.expected.estimated_rows);
        entry << "\nestimated_logical_bytes "; count(entry, node.expected.estimated_logical_bytes);
        entry << "\nactual_rows "; if (node.actual_rows) entry << *node.actual_rows; else entry << "unknown";
        entry << " actual_stored_bytes "; if (node.actual_stored_bytes) entry << *node.actual_stored_bytes; else entry << "unknown";
        entry << " actual_logical_bytes unknown not-collected\nrow_comparison " << node.row_comparison << " q_error ";
        if (node.row_q_error) entry << std::setprecision(18) << *node.row_q_error; else entry << "unknown";
        entry << " within_upper_bound ";
        if (node.within_upper_bound) entry << (*node.within_upper_bound ? "yes" : "no"); else entry << "unknown";
        entry << "\nselected_tasks " << node.selected_tasks << " omitted_identities " << node.selected_tasks-node.selected.size() << '\n';
        for (const auto &id : node.selected) entry << "selected " << id.stage_id << ' ' << id.task_id << ' ' << id.attempt_id << '\n';
        entry << "end_node\n";
        const auto text = entry.str();
        if (static_cast<size_t>(out.tellp()) + text.size() + 100 > max_bytes) break;
        out << text; ++rendered;
    }
    out << "omitted_rendered_nodes " << report.nodes.size()-rendered << "\nend_feedback\n";
    return out.str();
}
} // namespace cspark
