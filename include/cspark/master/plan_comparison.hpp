#pragma once
#include "cspark/plan/plan.hpp"

namespace cspark {
// Borrowed only while the query state lock fences the writer. The writer owns
// a separately decoded, codec-validated snapshot; callers cannot mint evidence
// from arbitrary plans or mutable expression aliases.
class ValidatedAdaptivePlan {
    friend class AdaptivePlanState;
    friend class MaterializationState;
    ValidatedAdaptivePlan(const ExecutionPlan &plan, const std::string &query) : plan_(plan), query_(query) {}
    const ExecutionPlan &plan_;
    const std::string &query_;
};
namespace adaptive_comparison_detail {
// Exact execution-contract comparison, not semantic SQL equivalence. Expressions are
// shared_ptr<const BoundExpression>; identical pointers denote immutable values.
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
    static bool same(const Expression &a, const Expression &b) {
        if (a == b) return true;
        return a && b && a->kind == b->kind && a->type == b->type && a->nullable == b->nullable &&
            a->relation_id == b->relation_id && a->column_id == b->column_id &&
            a->qualifier == b->qualifier && a->name == b->name && a->integer == b->integer &&
            sequence(a->children, b->children);
    }
    static bool same(const LocalInputPort &a, const LocalInputPort &b) {
        return a.id == b.id && a.schema == b.schema;
    }
    static bool same(const LocalOutputPort &a, const LocalOutputPort &b) {
        return a.id == b.id && a.node == b.node && a.required == b.required;
    }
    static bool same(const LocalAggregate &a, const LocalAggregate &b) {
        return a.kind == b.kind && a.distinct == b.distinct && optional(a.argument, b.argument) &&
            sequence(a.arguments, b.arguments);
    }
    static bool same(const LocalSortKey &a, const LocalSortKey &b) {
        return a.descending == b.descending && a.nulls_first == b.nulls_first && same(a.expression, b.expression);
    }
    static bool same(const LocalCalendarOffset &a,const LocalCalendarOffset &b) {
        return a.months==b.months && a.days==b.days && a.micros==b.micros && a.infinity==b.infinity;
    }
    static bool same(const LocalRangeFrame &a,const LocalRangeFrame &b) {
        return a.start==b.start && a.end==b.end && optional(a.start_offset,b.start_offset) && optional(a.end_offset,b.end_offset) && optional(a.start_calendar,b.start_calendar) && optional(a.end_calendar,b.end_calendar);
    }
    static bool same(const LocalRowsFrame &a, const LocalRowsFrame &b) {
        return a.start == b.start && a.end == b.end && a.start_offset == b.start_offset && a.end_offset == b.end_offset && a.groups == b.groups;
    }
    static bool same(const LocalOffsetWindow &a, const LocalOffsetWindow &b) {
        return a.lead == b.lead && same(a.value, b.value) && same(a.offset, b.offset) && same(a.default_value, b.default_value);
    }
    static bool same(const LocalValueWindow &a, const LocalValueWindow &b) {
        return a.kind == b.kind && same(a.value,b.value) && optional(a.index,b.index);
    }
    static bool same(const LocalPlanNode &a, const LocalPlanNode &b) {
        return a.id == b.id && a.kind == b.kind && a.children == b.children && a.input_port == b.input_port &&
            a.schema == b.schema && optional(a.predicate, b.predicate) && sequence(a.expressions, b.expressions) &&
            sequence(a.aggregates, b.aggregates) && a.grouping_sets == b.grouping_sets &&
            a.grouping_functions == b.grouping_functions && sequence(a.sort_keys, b.sort_keys) &&
            a.limit == b.limit && a.offset == b.offset && a.window_rankings == b.window_rankings &&
            a.window_exclusion == b.window_exclusion && optional(a.rows_frame, b.rows_frame) && optional(a.range_frame,b.range_frame) && sequence(a.window_offsets, b.window_offsets) && sequence(a.window_values,b.window_values);
    }
    static bool same(const LocalPlan &a, const LocalPlan &b) {
        return a.version == b.version && sequence(a.inputs, b.inputs) && sequence(a.nodes, b.nodes) &&
            sequence(a.outputs, b.outputs);
    }
    static bool same(const SourceSnapshot &a, const SourceSnapshot &b) {
        return a.table_id == b.table_id && a.catalog_revision == b.catalog_revision &&
            a.metadata_uri == b.metadata_uri && a.snapshot_id == b.snapshot_id;
    }
    static bool same(const ProducerPartition &a, const ProducerPartition &b) {
        return a.stage_id == b.stage_id && a.task_id == b.task_id && a.port == b.port && a.partition == b.partition;
    }
    static bool same(const PlanInput &a, const PlanInput &b) {
        return a.file.native() == b.file.native() && optional(a.producer, b.producer) && a.uri == b.uri &&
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
            optional(a.local_plan, b.local_plan) && a.native_variant == b.native_variant && a.partition_id == b.partition_id;
    }
    static bool same(const PlanExchange &a, const PlanExchange &b) {
        return a.id == b.id && a.port == b.port && a.kind == b.kind && a.buckets == b.buckets && a.key_field == b.key_field && a.key_fields == b.key_fields;
    }
    static bool same(const TableOutput &a, const TableOutput &b) {
        return a.port == b.port && a.schema == b.schema;
    }
    static bool same(const NativeTaskFragment &a, const NativeTaskFragment &b) {
        return encode_native_task_fragment(a) == encode_native_task_fragment(b);
    }
    static bool same(const PlanStage &a, const PlanStage &b) {
        return a.id == b.id && a.operation == b.operation &&
            sequence(a.tasks, b.tasks) && optional(a.local_plan, b.local_plan) &&
            sequence(a.exchanges, b.exchanges) && optional(a.table_output, b.table_output) &&
            a.physical_read == b.physical_read && a.shuffle_reads == b.shuffle_reads &&
            sequence(a.native_variants,b.native_variants) && bool(a.native_fragment) == bool(b.native_fragment) &&
            (!a.native_fragment || encode_native_task_fragment(*a.native_fragment) == encode_native_task_fragment(*b.native_fragment));
    }
    static bool same(const ExecutionPlan &a, const ExecutionPlan &b) {
        return a.partition_count == b.partition_count && a.partition_rule == b.partition_rule &&
            a.strategy_reason == b.strategy_reason && a.result_stage == b.result_stage &&
            a.result_sql == b.result_sql && a.result_port == b.result_port &&
            sequence(a.snapshots, b.snapshots) && sequence(a.stages, b.stages);
    }
};
} // namespace adaptive_comparison_detail
inline bool same_adaptive_plan(const ExecutionPlan &a, const ExecutionPlan &b) {
    return adaptive_comparison_detail::Comparison::same(a, b);
}
} // namespace cspark
