#pragma once
#include "cspark/plan/plan.hpp"

namespace cspark {
// Only runtime owners can issue evidence. A proof retains its immutable version
// and computation-change domain even after the issuing writer advances/exits.
class ValidatedAdaptivePlan {
    friend class AdaptivePlanState;
    friend class MaterializationState;
    ValidatedAdaptivePlan(std::shared_ptr<const ExecutionPlanSnapshot> snapshot,
        std::shared_ptr<const ExecutionPlanSnapshot> base, const std::vector<uint32_t> &computations)
        : snapshot_(std::move(snapshot)), base_(std::move(base)), computations_(computations) {}
public:
    bool matches(const ExecutionPlan &plan, const std::string &query) const;
    const std::shared_ptr<const ExecutionPlanSnapshot> &snapshot() const { return snapshot_; }
private:
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot_, base_;
    std::vector<uint32_t> computations_;
};
namespace adaptive_comparison_detail {
// Exact execution-contract comparison, not semantic SQL equivalence. ExecutionPlan and its
// nested computation contracts contain owned values only.
// Keep every member when the owned plan structs evolve. Persisted input still
// goes through the normal codec/graph checks, never through this comparator.
struct Comparison {
    template<class T> static bool sequence(const std::vector<T> &a, const std::vector<T> &b) {
        if (a.size() != b.size()) return false;
        for (size_t i = 0; i < a.size(); ++i) if (!same(a[i], b[i])) return false;
        return true;
    }
    template<class T> static bool optional(const std::optional<T> &a, const std::optional<T> &b) {
        return bool(a) == bool(b) && (!a || same(*a, *b));
    }
    static bool same(const SourceSnapshot &a, const SourceSnapshot &b) {
        return a.table_id == b.table_id && a.catalog_revision == b.catalog_revision &&
            a.metadata_uri == b.metadata_uri && a.snapshot_id == b.snapshot_id;
    }
    static bool same(const ProducerPartition &a, const ProducerPartition &b) {
        return a.stage_id == b.stage_id && a.task_id == b.task_id && a.port == b.port && a.partition == b.partition;
    }
    static bool same(const PlanInput &a, const PlanInput &b) {
        return optional(a.producer, b.producer) && a.uri == b.uri &&
            a.empty == b.empty && a.range == b.range;
    }
    static bool same(const PlanInputPort &a, const PlanInputPort &b) {
        return a.port == b.port && a.inputs == b.inputs && a.kind == b.kind &&
            a.exchange == b.exchange && a.read_group == b.read_group;
    }
    static bool same(const TaskOutputPort &a, const TaskOutputPort &b) {
        return a.port == b.port && a.layout == b.layout && a.buckets == b.buckets &&
            a.partition == b.partition && a.key_field == b.key_field && a.key_fields == b.key_fields;
    }
    static bool same(const PlanTask &a, const PlanTask &b) {
        return a.id == b.id && sequence(a.inputs, b.inputs) &&
            sequence(a.input_ports, b.input_ports) && sequence(a.output_ports, b.output_ports) &&
             a.native_variant == b.native_variant && a.partition_id == b.partition_id;
    }
    static bool same(const PlanExchange &a, const PlanExchange &b) {
        return a.id == b.id && a.port == b.port && a.kind == b.kind && a.buckets == b.buckets && a.key_field == b.key_field && a.key_fields == b.key_fields;
    }
    static bool same(const TableOutput &a, const TableOutput &b) {
        return a.port == b.port && a.schema == b.schema;
    }
    static bool same(const NativeTaskFragment &a, const NativeTaskFragment &b) {
        return same_native_task_fragment(a,b);
    }
    static bool same(const PlanStage &a, const PlanStage &b) {
        return a.id == b.id &&
            sequence(a.tasks, b.tasks) &&
            sequence(a.exchanges, b.exchanges) && optional(a.table_output, b.table_output) &&
            a.physical_read == b.physical_read && a.shuffle_reads == b.shuffle_reads &&
            sequence(a.native_variants,b.native_variants) && optional(a.native_fragment,b.native_fragment);
    }
    static bool same_header(const ExecutionPlan &a, const ExecutionPlan &b) {
        return a.partition_count == b.partition_count && a.partition_rule == b.partition_rule &&
            a.strategy_reason == b.strategy_reason && a.result_stage == b.result_stage &&
            a.result_port == b.result_port && sequence(a.snapshots, b.snapshots);
    }
    static bool same(const ExecutionPlan &a, const ExecutionPlan &b) {
        return same_header(a, b) && sequence(a.stages, b.stages);
    }
};
} // namespace adaptive_comparison_detail
inline bool same_adaptive_plan(const ExecutionPlan &a, const ExecutionPlan &b) {
    return adaptive_comparison_detail::Comparison::same(a, b);
}
inline bool ValidatedAdaptivePlan::matches(const ExecutionPlan &plan, const std::string &query) const {
    return query == snapshot_->query() &&
        (&plan == &snapshot_->plan() || same_adaptive_plan(plan,snapshot_->plan()));
}
} // namespace cspark
