#pragma once
#include "cspark/master/relational_statistics.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/stage_statistics.hpp"
#include <memory>

namespace cspark {
struct RelationalCompilation;
struct OptimizerFeedbackBoundary {
    uint32_t stage = 0, port = 0;
};
struct OptimizerFeedbackNode {
    uint32_t node = 0, canonical_node = 0;
    CountEstimate estimated_rows, estimated_logical_bytes;
    std::optional<uint64_t> rows_upper_bound;
    std::optional<OptimizerFeedbackBoundary> boundary;
    std::string unavailable;
};
struct OptimizerNodeFeedback {
    OptimizerFeedbackNode expected;
    std::optional<uint64_t> actual_rows, actual_stored_bytes;
    // No logical payload bytes are measured by the selected-file manifests.
    std::optional<long double> row_q_error;
    std::optional<bool> within_upper_bound;
    std::string observation, row_comparison;
    std::vector<TaskIdentity> selected; // At most 64 identities per node.
    size_t selected_tasks = 0;
};
struct OptimizerFeedbackReport {
    std::string query_id, original_plan_sha256, availability;
    std::vector<OptimizerNodeFeedback> nodes;
    size_t omitted_nodes = 0;
};
// Immutable master-local evidence; never serialized into Task/ExecutionPlan or
// used as an output/recovery authority. Only the checked compiler can mint it.
class OptimizerFeedbackPlan {
    friend std::shared_ptr<const OptimizerFeedbackPlan> make_optimizer_feedback_plan(const RelationalCompilation &, size_t);
    friend OptimizerFeedbackReport collect_optimizer_feedback(const OptimizerFeedbackPlan &, const ExecutionPlan &,
        const ExecutionPlan &, const std::string &, const std::string &,
        const std::map<uint32_t, std::vector<ResultManifest>> &);
    OptimizerFeedbackPlan() = default;
    ExecutionPlan original_;
    std::vector<OptimizerFeedbackNode> nodes_;
    size_t omitted_ = 0;
};
std::shared_ptr<const OptimizerFeedbackPlan> make_optimizer_feedback_plan(const RelationalCompilation &, size_t max_nodes = 256);
OptimizerFeedbackReport collect_optimizer_feedback(const OptimizerFeedbackPlan &, const ExecutionPlan &original,
    const ExecutionPlan &effective, const std::string &query, const std::string &original_plan_sha256,
    const std::map<uint32_t, std::vector<ResultManifest>> &selected);
std::string encode_optimizer_feedback(const OptimizerFeedbackReport &);

// Compatible legacy compilers may return only an ExecutionPlan; their feedback
// is explicitly unavailable. Ordinary graph compilation carries both values.
struct CompiledQuery {
    ExecutionPlan plan;
    std::shared_ptr<const OptimizerFeedbackPlan> feedback;
    CompiledQuery(ExecutionPlan value) : plan(std::move(value)) {}
    CompiledQuery(ExecutionPlan value, std::shared_ptr<const OptimizerFeedbackPlan> evidence)
        : plan(std::move(value)), feedback(std::move(evidence)) {}
};
CompiledQuery compile_feedback_query(const BoundPlan &, const TableCatalog &, uint32_t partitions,
    JoinStrategy strategy, ScanPlanningOptions scan = {}, RelationalOptimizerOptions optimizer = {});
} // namespace cspark
