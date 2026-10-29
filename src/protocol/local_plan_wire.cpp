#include "local_plan_wire.hpp"
#include <stdexcept>
namespace cspark::protobuf {
wire::Expression to_wire(const Expression &value) {
    wire::Expression result;
    if (!value) return result;
    result.set_kind(static_cast<wire::ExpressionKindValue>(value->kind));
    *result.mutable_type() = to_wire(value->type);
    result.set_nullable(value->nullable);
    result.set_relation_id(value->relation_id);
    result.set_column_id(value->column_id);
    result.set_qualifier(value->qualifier);
    result.set_name(value->name);
    result.set_integer(value->integer);
    for (const auto &item : value->children) *result.add_children() = to_wire(item);
    return result;
}
Expression from_wire(const wire::Expression &value) {
    if (!value.has_type()) return {};
    BoundExpression decoded{};
    if (!wire::ExpressionKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid ExpressionKind");
    decoded.kind = static_cast<ExpressionKind>(value.kind());
    decoded.type = from_wire(value.type());
    decoded.nullable = value.nullable();
    decoded.relation_id = value.relation_id();
    decoded.column_id = value.column_id();
    decoded.qualifier = value.qualifier();
    decoded.name = value.name();
    decoded.integer = value.integer();
    for (const auto &item : value.children()) decoded.children.push_back(from_wire(item));
    return std::make_shared<const BoundExpression>(std::move(decoded));
}
wire::LocalSortKey to_wire(const LocalSortKey &value) {
    wire::LocalSortKey result;
    if (value.expression) *result.mutable_expression() = to_wire(value.expression);
    result.set_descending(value.descending);
    result.set_nulls_first(value.nulls_first);
    return result;
}
LocalSortKey from_wire(const wire::LocalSortKey &value) {
    LocalSortKey decoded{};
    decoded.expression = from_wire(value.expression());
    decoded.descending = value.descending();
    decoded.nulls_first = value.nulls_first();
    return decoded;
}
wire::LocalInputPort to_wire(const LocalInputPort &value) {
    wire::LocalInputPort result;
    result.set_id(value.id);
    for (const auto &item : value.schema) *result.add_schema() = to_wire(item);
    return result;
}
LocalInputPort from_wire(const wire::LocalInputPort &value) {
    LocalInputPort decoded{};
    decoded.id = value.id();
    for (const auto &item : value.schema()) decoded.schema.push_back(from_wire(item));
    return decoded;
}
wire::LocalAggregate to_wire(const LocalAggregate &value) {
    wire::LocalAggregate result;
    result.set_kind(static_cast<wire::LocalAggregateKindValue>(value.kind));
    if (value.argument) *result.mutable_argument() = to_wire(*value.argument);
    result.set_distinct(value.distinct);
    for (const auto &item : value.arguments) *result.add_arguments() = to_wire(item);
    return result;
}
LocalAggregate from_wire(const wire::LocalAggregate &value) {
    LocalAggregate decoded{};
    if (!wire::LocalAggregateKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid LocalAggregateKind");
    decoded.kind = static_cast<LocalAggregateKind>(value.kind());
    if (value.has_argument()) decoded.argument = from_wire(value.argument());
    decoded.distinct = value.distinct();
    for (const auto &item : value.arguments()) decoded.arguments.push_back(from_wire(item));
    return decoded;
}
wire::LocalRowsFrame to_wire(const LocalRowsFrame &value) {
    wire::LocalRowsFrame result;
    result.set_start(static_cast<wire::LocalWindowBoundaryValue>(value.start));
    result.set_end(static_cast<wire::LocalWindowBoundaryValue>(value.end));
    result.set_start_offset(value.start_offset);
    result.set_end_offset(value.end_offset);
    result.set_groups(value.groups);
    if (value.start_expression) *result.mutable_start_expression() = to_wire(*value.start_expression);
    if (value.end_expression) *result.mutable_end_expression() = to_wire(*value.end_expression);
    return result;
}
LocalRowsFrame from_wire(const wire::LocalRowsFrame &value) {
    LocalRowsFrame decoded{};
    if (!wire::LocalWindowBoundaryValue_IsValid(value.start())) throw std::invalid_argument("invalid LocalWindowBoundary");
    decoded.start = static_cast<LocalWindowBoundary>(value.start());
    if (!wire::LocalWindowBoundaryValue_IsValid(value.end())) throw std::invalid_argument("invalid LocalWindowBoundary");
    decoded.end = static_cast<LocalWindowBoundary>(value.end());
    decoded.start_offset = value.start_offset();
    decoded.end_offset = value.end_offset();
    decoded.groups = value.groups();
    if (value.has_start_expression()) decoded.start_expression = from_wire(value.start_expression());
    if (value.has_end_expression()) decoded.end_expression = from_wire(value.end_expression());
    return decoded;
}
wire::LocalCalendarOffset to_wire(const LocalCalendarOffset &value) {
    wire::LocalCalendarOffset result;
    result.set_months(value.months);
    result.set_days(value.days);
    result.set_micros(value.micros);
    result.set_infinity(value.infinity);
    result.set_operation(value.operation);
    for (const auto &item : value.arguments) *result.add_arguments() = to_wire(item);
    if (value.factor) *result.mutable_factor() = to_wire(*value.factor);
    return result;
}
LocalCalendarOffset from_wire(const wire::LocalCalendarOffset &value) {
    LocalCalendarOffset decoded{};
    decoded.months = value.months();
    decoded.days = value.days();
    decoded.micros = value.micros();
    decoded.infinity = value.infinity();
    decoded.operation = value.operation();
    for (const auto &item : value.arguments()) decoded.arguments.push_back(from_wire(item));
    if (value.has_factor()) decoded.factor = from_wire(value.factor());
    return decoded;
}
wire::LocalRangeFrame to_wire(const LocalRangeFrame &value) {
    wire::LocalRangeFrame result;
    result.set_start(static_cast<wire::LocalWindowBoundaryValue>(value.start));
    result.set_end(static_cast<wire::LocalWindowBoundaryValue>(value.end));
    if (value.start_offset) *result.mutable_start_offset() = to_wire(*value.start_offset);
    if (value.end_offset) *result.mutable_end_offset() = to_wire(*value.end_offset);
    if (value.start_calendar) *result.mutable_start_calendar() = to_wire(*value.start_calendar);
    if (value.end_calendar) *result.mutable_end_calendar() = to_wire(*value.end_calendar);
    return result;
}
LocalRangeFrame from_wire(const wire::LocalRangeFrame &value) {
    LocalRangeFrame decoded{};
    if (!wire::LocalWindowBoundaryValue_IsValid(value.start())) throw std::invalid_argument("invalid LocalWindowBoundary");
    decoded.start = static_cast<LocalWindowBoundary>(value.start());
    if (!wire::LocalWindowBoundaryValue_IsValid(value.end())) throw std::invalid_argument("invalid LocalWindowBoundary");
    decoded.end = static_cast<LocalWindowBoundary>(value.end());
    if (value.has_start_offset()) decoded.start_offset = from_wire(value.start_offset());
    if (value.has_end_offset()) decoded.end_offset = from_wire(value.end_offset());
    if (value.has_start_calendar()) decoded.start_calendar = from_wire(value.start_calendar());
    if (value.has_end_calendar()) decoded.end_calendar = from_wire(value.end_calendar());
    return decoded;
}
wire::LocalOffsetWindow to_wire(const LocalOffsetWindow &value) {
    wire::LocalOffsetWindow result;
    result.set_lead(value.lead);
    if (value.value) *result.mutable_value() = to_wire(value.value);
    if (value.offset) *result.mutable_offset() = to_wire(value.offset);
    if (value.default_value) *result.mutable_default_value() = to_wire(value.default_value);
    return result;
}
LocalOffsetWindow from_wire(const wire::LocalOffsetWindow &value) {
    LocalOffsetWindow decoded{};
    decoded.lead = value.lead();
    decoded.value = from_wire(value.value());
    decoded.offset = from_wire(value.offset());
    decoded.default_value = from_wire(value.default_value());
    return decoded;
}
wire::LocalValueWindow to_wire(const LocalValueWindow &value) {
    wire::LocalValueWindow result;
    result.set_kind(static_cast<wire::LocalValueWindowKindValue>(value.kind));
    if (value.value) *result.mutable_value() = to_wire(value.value);
    if (value.index) *result.mutable_index() = to_wire(*value.index);
    return result;
}
LocalValueWindow from_wire(const wire::LocalValueWindow &value) {
    LocalValueWindow decoded{};
    if (!wire::LocalValueWindowKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid LocalValueWindowKind");
    decoded.kind = static_cast<LocalValueWindowKind>(value.kind());
    decoded.value = from_wire(value.value());
    if (value.has_index()) decoded.index = from_wire(value.index());
    return decoded;
}
wire::LocalPlanNode to_wire(const LocalPlanNode &value) {
    wire::LocalPlanNode result;
    result.set_id(value.id);
    result.set_kind(static_cast<wire::LocalNodeKindValue>(value.kind));
    for (const auto &item : value.children) result.add_children(item);
    result.set_input_port(value.input_port);
    for (const auto &item : value.schema) *result.add_schema() = to_wire(item);
    if (value.predicate) *result.mutable_predicate() = to_wire(*value.predicate);
    for (const auto &item : value.expressions) *result.add_expressions() = to_wire(item);
    for (const auto &item : value.aggregates) *result.add_aggregates() = to_wire(item);
    for (const auto &item : value.grouping_sets) { auto *entry = result.add_grouping_sets(); for (auto index : item) entry->add_values(index); }
    for (const auto &item : value.grouping_functions) { auto *entry = result.add_grouping_functions(); for (auto index : item) entry->add_values(index); }
    for (const auto &item : value.sort_keys) *result.add_sort_keys() = to_wire(item);
    if (value.limit) result.set_limit(*value.limit);
    result.set_offset(value.offset);
    for (const auto &item : value.window_rankings) result.add_window_rankings(static_cast<wire::LocalNodeKindValue>(item));
    if (value.rows_frame) *result.mutable_rows_frame() = to_wire(*value.rows_frame);
    if (value.range_frame) *result.mutable_range_frame() = to_wire(*value.range_frame);
    result.set_mark_true_only(value.mark_true_only);
    result.set_frame_initialization_only(value.frame_initialization_only);
    result.set_window_exclusion(static_cast<wire::LocalWindowExclusionValue>(value.window_exclusion));
    for (const auto &item : value.window_offsets) *result.add_window_offsets() = to_wire(item);
    for (const auto &item : value.window_values) *result.add_window_values() = to_wire(item);
    return result;
}
LocalPlanNode from_wire(const wire::LocalPlanNode &value) {
    LocalPlanNode decoded{};
    decoded.id = value.id();
    if (!wire::LocalNodeKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid LocalNodeKind");
    decoded.kind = static_cast<LocalNodeKind>(value.kind());
    for (const auto &item : value.children()) decoded.children.push_back(item);
    decoded.input_port = value.input_port();
    for (const auto &item : value.schema()) decoded.schema.push_back(from_wire(item));
    if (value.has_predicate()) decoded.predicate = from_wire(value.predicate());
    for (const auto &item : value.expressions()) decoded.expressions.push_back(from_wire(item));
    for (const auto &item : value.aggregates()) decoded.aggregates.push_back(from_wire(item));
    for (const auto &item : value.grouping_sets()) decoded.grouping_sets.emplace_back(item.values().begin(), item.values().end());
    for (const auto &item : value.grouping_functions()) decoded.grouping_functions.emplace_back(item.values().begin(), item.values().end());
    for (const auto &item : value.sort_keys()) decoded.sort_keys.push_back(from_wire(item));
    if (value.has_limit()) decoded.limit = value.limit();
    decoded.offset = value.offset();
    for (auto item : value.window_rankings()) if (!wire::LocalNodeKindValue_IsValid(item)) throw std::invalid_argument("invalid LocalNodeKind");
    for (const auto &item : value.window_rankings()) decoded.window_rankings.push_back(static_cast<LocalNodeKind>(item));
    if (value.has_rows_frame()) decoded.rows_frame = from_wire(value.rows_frame());
    if (value.has_range_frame()) decoded.range_frame = from_wire(value.range_frame());
    decoded.mark_true_only = value.mark_true_only();
    decoded.frame_initialization_only = value.frame_initialization_only();
    if (!wire::LocalWindowExclusionValue_IsValid(value.window_exclusion())) throw std::invalid_argument("invalid LocalWindowExclusion");
    decoded.window_exclusion = static_cast<LocalWindowExclusion>(value.window_exclusion());
    for (const auto &item : value.window_offsets()) decoded.window_offsets.push_back(from_wire(item));
    for (const auto &item : value.window_values()) decoded.window_values.push_back(from_wire(item));
    return decoded;
}
wire::LocalOutputPort to_wire(const LocalOutputPort &value) {
    wire::LocalOutputPort result;
    result.set_id(value.id);
    result.set_node(value.node);
    result.set_required(value.required);
    return result;
}
LocalOutputPort from_wire(const wire::LocalOutputPort &value) {
    LocalOutputPort decoded{};
    decoded.id = value.id();
    decoded.node = value.node();
    decoded.required = value.required();
    return decoded;
}
wire::LocalPlan to_wire(const LocalPlan &value) {
    wire::LocalPlan result;
    result.set_version(value.version);
    for (const auto &item : value.inputs) *result.add_inputs() = to_wire(item);
    for (const auto &item : value.nodes) *result.add_nodes() = to_wire(item);
    for (const auto &item : value.outputs) *result.add_outputs() = to_wire(item);
    return result;
}
LocalPlan from_wire(const wire::LocalPlan &value) {
    LocalPlan decoded{};
    decoded.version = value.version();
    for (const auto &item : value.inputs()) decoded.inputs.push_back(from_wire(item));
    for (const auto &item : value.nodes()) decoded.nodes.push_back(from_wire(item));
    for (const auto &item : value.outputs()) decoded.outputs.push_back(from_wire(item));
    return decoded;
}
} // namespace cspark::protobuf
