#include "query_wire.hpp"
#include <stdexcept>
namespace cspark::protobuf {
wire::SourceSnapshot to_wire(const SourceSnapshot &value) {
    wire::SourceSnapshot result;
    result.set_table_id(value.table_id);
    result.set_catalog_revision(value.catalog_revision);
    result.set_metadata_uri(value.metadata_uri);
    result.set_snapshot_id(value.snapshot_id);
    return result;
}
SourceSnapshot from_wire(const wire::SourceSnapshot &value) {
    SourceSnapshot decoded{};
    decoded.table_id = value.table_id();
    decoded.catalog_revision = value.catalog_revision();
    decoded.metadata_uri = value.metadata_uri();
    decoded.snapshot_id = value.snapshot_id();
    return decoded;
}
wire::TableDefinition to_wire(const TableDefinition &value) {
    wire::TableDefinition result;
    for (const auto &item : value.schema) *result.add_schema() = to_wire(item);
    if (value.snapshot) *result.mutable_snapshot() = to_wire(*value.snapshot);
    result.set_empty_source(value.empty_source);
    return result;
}
TableDefinition from_wire(const wire::TableDefinition &value) {
    TableDefinition decoded{};
    decoded.schema.clear();
    for (const auto &item : value.schema()) decoded.schema.push_back(from_wire(item));
    if (value.has_snapshot()) decoded.snapshot = from_wire(value.snapshot());
    decoded.empty_source = value.empty_source();
    return decoded;
}
wire::BoundRelation to_wire(const BoundRelation &value) {
    wire::BoundRelation result;
    result.set_id(value.id);
    result.set_table(value.table);
    result.set_alias(value.alias);
    *result.mutable_definition() = to_wire(value.definition);
    return result;
}
BoundRelation from_wire(const wire::BoundRelation &value) {
    BoundRelation decoded{};
    decoded.id = value.id();
    decoded.table = value.table();
    decoded.alias = value.alias();
    decoded.definition = from_wire(value.definition());
    return decoded;
}
wire::BoundProjection to_wire(const BoundProjection &value) {
    wire::BoundProjection result;
    result.set_name(value.name);
    if (value.expression) *result.mutable_expression() = to_wire(value.expression);
    result.set_aggregate(static_cast<wire::AggregateFunctionValue>(value.aggregate));
    return result;
}
BoundProjection from_wire(const wire::BoundProjection &value) {
    BoundProjection decoded{};
    decoded.name = value.name();
    decoded.expression = from_wire(value.expression());
    if (!wire::AggregateFunctionValue_IsValid(value.aggregate())) throw std::invalid_argument("invalid AggregateFunction");
    decoded.aggregate = static_cast<AggregateFunction>(value.aggregate());
    return decoded;
}
wire::LogicalPlan to_wire(const LogicalPlan &value) {
    wire::LogicalPlan result;
    for (const auto &item : value.relations) *result.add_relations() = to_wire(item);
    if (value.join_condition) *result.mutable_join_condition() = to_wire(value.join_condition);
    if (value.filter) *result.mutable_filter() = to_wire(value.filter);
    if (value.group_key) *result.mutable_group_key() = to_wire(value.group_key);
    for (const auto &item : value.projections) *result.add_projections() = to_wire(item);
    for (const auto &item : value.output_schema) *result.add_output_schema() = to_wire(item);
    return result;
}
LogicalPlan from_wire(const wire::LogicalPlan &value) {
    LogicalPlan decoded{};
    for (const auto &item : value.relations()) decoded.relations.push_back(from_wire(item));
    decoded.join_condition = from_wire(value.join_condition());
    decoded.filter = from_wire(value.filter());
    decoded.group_key = from_wire(value.group_key());
    for (const auto &item : value.projections()) decoded.projections.push_back(from_wire(item));
    for (const auto &item : value.output_schema()) decoded.output_schema.push_back(from_wire(item));
    return decoded;
}
wire::PlanExpression to_wire(const PlanExpression &value) {
    wire::PlanExpression result;
    result.set_kind(static_cast<wire::BoundExprKindValue>(value.kind));
    *result.mutable_type() = to_wire(value.type);
    result.set_field_id(value.field_id);
    result.set_value(value.value);
    for (const auto &item : value.children) *result.add_children() = to_wire(item);
    return result;
}
PlanExpression from_wire(const wire::PlanExpression &value) {
    PlanExpression decoded{};
    if (!wire::BoundExprKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid BoundExprKind");
    decoded.kind = static_cast<BoundExprKind>(value.kind());
    decoded.type = from_wire(value.type());
    decoded.field_id = value.field_id();
    decoded.value = value.value();
    for (const auto &item : value.children()) decoded.children.push_back(from_wire(item));
    return decoded;
}
wire::PlanOutput to_wire(const PlanOutput &value) {
    wire::PlanOutput result;
    *result.mutable_field() = to_wire(value.field);
    *result.mutable_expression() = to_wire(value.expression);
    return result;
}
PlanOutput from_wire(const wire::PlanOutput &value) {
    PlanOutput decoded{};
    decoded.field = from_wire(value.field());
    decoded.expression = from_wire(value.expression());
    return decoded;
}
wire::PlanAggregate to_wire(const PlanAggregate &value) {
    wire::PlanAggregate result;
    result.set_function(static_cast<wire::BoundAggregateFunctionValue>(value.function));
    *result.mutable_field() = to_wire(value.field);
    if (value.argument) *result.mutable_argument() = to_wire(*value.argument);
    return result;
}
PlanAggregate from_wire(const wire::PlanAggregate &value) {
    PlanAggregate decoded{};
    if (!wire::BoundAggregateFunctionValue_IsValid(value.function())) throw std::invalid_argument("invalid BoundAggregateFunction");
    decoded.function = static_cast<BoundAggregateFunction>(value.function());
    decoded.field = from_wire(value.field());
    if (value.has_argument()) decoded.argument = from_wire(value.argument());
    return decoded;
}
wire::BoundPlanNode to_wire(const BoundPlanNode &value) {
    wire::BoundPlanNode result;
    result.set_id(value.id);
    result.set_kind(static_cast<wire::BoundNodeKindValue>(value.kind));
    result.set_input(value.input);
    if (value.predicate) *result.mutable_predicate() = to_wire(*value.predicate);
    for (const auto &item : value.outputs) *result.add_outputs() = to_wire(item);
    if (value.group) *result.mutable_group() = to_wire(*value.group);
    for (const auto &item : value.aggregates) *result.add_aggregates() = to_wire(item);
    if (value.having) *result.mutable_having() = to_wire(*value.having);
    return result;
}
BoundPlanNode from_wire(const wire::BoundPlanNode &value) {
    BoundPlanNode decoded{};
    decoded.id = value.id();
    if (!wire::BoundNodeKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid BoundNodeKind");
    decoded.kind = static_cast<BoundNodeKind>(value.kind());
    decoded.input = value.input();
    if (value.has_predicate()) decoded.predicate = from_wire(value.predicate());
    for (const auto &item : value.outputs()) decoded.outputs.push_back(from_wire(item));
    if (value.has_group()) decoded.group = from_wire(value.group());
    for (const auto &item : value.aggregates()) decoded.aggregates.push_back(from_wire(item));
    if (value.has_having()) decoded.having = from_wire(value.having());
    return decoded;
}
wire::BoundScalarSubquery to_wire(const BoundScalarSubquery &value) {
    wire::BoundScalarSubquery result;
    result.set_id(value.id);
    result.set_root(value.root);
    for (const auto &item : value.parameters) *result.add_parameters() = to_wire(item);
    result.set_kind(static_cast<wire::BoundSubqueryKindValue>(value.kind));
    return result;
}
BoundScalarSubquery from_wire(const wire::BoundScalarSubquery &value) {
    BoundScalarSubquery decoded{};
    decoded.id = value.id();
    decoded.root = value.root();
    for (const auto &item : value.parameters()) decoded.parameters.push_back(from_wire(item));
    if (!wire::BoundSubqueryKindValue_IsValid(value.kind())) throw std::invalid_argument("invalid BoundSubqueryKind");
    decoded.kind = static_cast<BoundSubqueryKind>(value.kind());
    return decoded;
}
wire::BoundUniqueOrder to_wire(const BoundUniqueOrder &value) {
    wire::BoundUniqueOrder result;
    result.set_field(value.field);
    result.set_descending(value.descending);
    result.set_nulls_first(value.nulls_first);
    return result;
}
BoundUniqueOrder from_wire(const wire::BoundUniqueOrder &value) {
    BoundUniqueOrder decoded{};
    decoded.field = value.field();
    decoded.descending = value.descending();
    decoded.nulls_first = value.nulls_first();
    return decoded;
}
wire::BoundUnique to_wire(const BoundUnique &value) {
    wire::BoundUnique result;
    result.set_node(value.node);
    for (const auto &item : value.keys) result.add_keys(item);
    for (const auto &item : value.order) *result.add_order() = to_wire(item);
    return result;
}
BoundUnique from_wire(const wire::BoundUnique &value) {
    BoundUnique decoded{};
    decoded.node = value.node();
    for (const auto &item : value.keys()) decoded.keys.push_back(item);
    for (const auto &item : value.order()) decoded.order.push_back(from_wire(item));
    return decoded;
}
wire::BoundSharedScope to_wire(const BoundSharedScope &value) {
    wire::BoundSharedScope result;
    result.set_root(value.root);
    result.set_scope(value.scope);
    return result;
}
BoundSharedScope from_wire(const wire::BoundSharedScope &value) {
    BoundSharedScope decoded{};
    decoded.root = value.root();
    decoded.scope = value.scope();
    return decoded;
}
wire::BoundSlice to_wire(const BoundSlice &value) {
    wire::BoundSlice result;
    result.set_node(value.node);
    if (value.limit) *result.mutable_limit() = to_wire(*value.limit);
    if (value.offset) *result.mutable_offset() = to_wire(*value.offset);
    result.set_with_ties(value.with_ties);
    return result;
}
BoundSlice from_wire(const wire::BoundSlice &value) {
    BoundSlice decoded{};
    decoded.node = value.node();
    if (value.has_limit()) decoded.limit = from_wire(value.limit());
    if (value.has_offset()) decoded.offset = from_wire(value.offset());
    decoded.with_ties = value.with_ties();
    return decoded;
}
wire::BoundBlockingDemand to_wire(const BoundBlockingDemand &value) {
    wire::BoundBlockingDemand result;
    result.set_node(value.node);
    result.set_complete(value.complete);
    return result;
}
BoundBlockingDemand from_wire(const wire::BoundBlockingDemand &value) {
    BoundBlockingDemand decoded{};
    decoded.node = value.node();
    decoded.complete = value.complete();
    return decoded;
}
wire::BoundAggregateDemand to_wire(const BoundAggregateDemand &value) {
    wire::BoundAggregateDemand result;
    result.set_node(value.node);
    for (const auto &item : value.transitions) result.add_transitions(item);
    return result;
}
BoundAggregateDemand from_wire(const wire::BoundAggregateDemand &value) {
    BoundAggregateDemand decoded{};
    decoded.node = value.node();
    for (const auto &item : value.transitions()) decoded.transitions.push_back(item);
    return decoded;
}
wire::BoundAggregatePassthrough to_wire(const BoundAggregatePassthrough &value) {
    wire::BoundAggregatePassthrough result;
    result.set_node(value.node);
    if (value.expression) *result.mutable_expression() = to_wire(value.expression);
    *result.mutable_field() = to_wire(value.field);
    result.set_global(value.global);
    return result;
}
BoundAggregatePassthrough from_wire(const wire::BoundAggregatePassthrough &value) {
    BoundAggregatePassthrough decoded{};
    decoded.node = value.node();
    decoded.expression = from_wire(value.expression());
    decoded.field = from_wire(value.field());
    decoded.global = value.global();
    return decoded;
}
wire::BoundProjectSet to_wire(const BoundProjectSet &value) {
    wire::BoundProjectSet result;
    result.set_node(value.node);
    *result.mutable_output_field() = to_wire(value.output_field);
    if (value.start) *result.mutable_start() = to_wire(value.start);
    if (value.end) *result.mutable_end() = to_wire(value.end);
    if (value.step) *result.mutable_step() = to_wire(value.step);
    return result;
}
BoundProjectSet from_wire(const wire::BoundProjectSet &value) {
    BoundProjectSet decoded{};
    decoded.node = value.node();
    decoded.output_field = from_wire(value.output_field());
    decoded.start = from_wire(value.start());
    decoded.end = from_wire(value.end());
    decoded.step = from_wire(value.step());
    return decoded;
}
wire::BoundAggregateFilter to_wire(const BoundAggregateFilter &value) {
    wire::BoundAggregateFilter result;
    result.set_node(value.node);
    result.set_index(value.index);
    if (value.predicate) *result.mutable_predicate() = to_wire(value.predicate);
    return result;
}
BoundAggregateFilter from_wire(const wire::BoundAggregateFilter &value) {
    BoundAggregateFilter decoded{};
    decoded.node = value.node();
    decoded.index = value.index();
    decoded.predicate = from_wire(value.predicate());
    return decoded;
}
wire::BoundAggregateCardinality to_wire(const BoundAggregateCardinality &value) {
    wire::BoundAggregateCardinality result;
    result.set_node(value.node);
    *result.mutable_field() = to_wire(value.field);
    return result;
}
BoundAggregateCardinality from_wire(const wire::BoundAggregateCardinality &value) {
    BoundAggregateCardinality decoded{};
    decoded.node = value.node();
    decoded.field = from_wire(value.field());
    return decoded;
}
wire::BoundOperatorGraph to_wire(const BoundOperatorGraph &value) {
    wire::BoundOperatorGraph result;
    for (const auto &item : value.sources) *result.add_sources() = to_wire(item);
    *result.mutable_operators() = to_wire(value.operators);
    for (const auto &item : value.shared_roots) result.add_shared_roots(item);
    for (const auto &item : value.subqueries) *result.add_subqueries() = to_wire(item);
    for (const auto &item : value.uniques) *result.add_uniques() = to_wire(item);
    for (const auto &item : value.shared_scopes) *result.add_shared_scopes() = to_wire(item);
    for (const auto &item : value.slices) *result.add_slices() = to_wire(item);
    for (const auto &item : value.aggregate_demands) *result.add_aggregate_demands() = to_wire(item);
    for (const auto &item : value.blocking_demands) *result.add_blocking_demands() = to_wire(item);
    for (const auto &item : value.aggregate_passthroughs) *result.add_aggregate_passthroughs() = to_wire(item);
    for (const auto &item : value.project_sets) *result.add_project_sets() = to_wire(item);
    for (const auto &item : value.aggregate_filters) *result.add_aggregate_filters() = to_wire(item);
    for (const auto &item : value.empty_aggregates) *result.add_empty_aggregates() = to_wire(item);
    return result;
}
BoundOperatorGraph from_wire(const wire::BoundOperatorGraph &value) {
    BoundOperatorGraph decoded{};
    for (const auto &item : value.sources()) decoded.sources.push_back(from_wire(item));
    decoded.operators = from_wire(value.operators());
    for (const auto &item : value.shared_roots()) decoded.shared_roots.push_back(item);
    for (const auto &item : value.subqueries()) decoded.subqueries.push_back(from_wire(item));
    for (const auto &item : value.uniques()) decoded.uniques.push_back(from_wire(item));
    for (const auto &item : value.shared_scopes()) decoded.shared_scopes.push_back(from_wire(item));
    for (const auto &item : value.slices()) decoded.slices.push_back(from_wire(item));
    for (const auto &item : value.aggregate_demands()) decoded.aggregate_demands.push_back(from_wire(item));
    for (const auto &item : value.blocking_demands()) decoded.blocking_demands.push_back(from_wire(item));
    for (const auto &item : value.aggregate_passthroughs()) decoded.aggregate_passthroughs.push_back(from_wire(item));
    for (const auto &item : value.project_sets()) decoded.project_sets.push_back(from_wire(item));
    for (const auto &item : value.aggregate_filters()) decoded.aggregate_filters.push_back(from_wire(item));
    for (const auto &item : value.empty_aggregates()) decoded.empty_aggregates.push_back(from_wire(item));
    return decoded;
}
wire::BoundPlan to_wire(const BoundPlan &value) {
    validate_bound_plan(value);
    wire::BoundPlan result;
    if(value.native_query) {
        auto payload=encode_bound_plan(value);
        if(payload.size()>512*1024)throw std::invalid_argument("native plan exceeds RPC budget");
        result.set_native_plan(std::move(payload));return result;
    }
    result.set_format_version(value.format_version);
    result.set_semantic_version(value.semantic_version);
    result.set_source_name(value.source_name);
    if (value.snapshot) *result.mutable_snapshot() = to_wire(*value.snapshot);
    for (const auto &item : value.source_schema) *result.add_source_schema() = to_wire(item);
    for (const auto &item : value.nodes) *result.add_nodes() = to_wire(item);
    if (value.relational) *result.mutable_relational() = to_wire(*value.relational);
    if (value.graph) *result.mutable_graph() = to_wire(*value.graph);
    return result;
}
BoundPlan from_wire(const wire::BoundPlan &value) {
    if(!value.native_plan().empty()) {
        if(value.native_plan().size()>512*1024 || value.format_version() || value.semantic_version() ||
           !value.source_name().empty() || value.has_snapshot() || value.source_schema_size() ||
           value.nodes_size() || value.has_relational() || value.has_graph())
            throw std::invalid_argument("invalid mixed native plan RPC envelope");
        auto decoded=decode_bound_plan(value.native_plan());
        if(!decoded.native_query)throw std::invalid_argument("native RPC payload contains historical plan");
        return decoded;
    }
    BoundPlan decoded{};
    decoded.format_version = value.format_version();
    decoded.semantic_version = value.semantic_version();
    decoded.source_name = value.source_name();
    if (value.has_snapshot()) decoded.snapshot = from_wire(value.snapshot());
    for (const auto &item : value.source_schema()) decoded.source_schema.push_back(from_wire(item));
    for (const auto &item : value.nodes()) decoded.nodes.push_back(from_wire(item));
    if (value.has_relational()) decoded.relational = from_wire(value.relational());
    if (value.has_graph()) decoded.graph = from_wire(value.graph());
    return decoded;
}
} // namespace cspark::protobuf
