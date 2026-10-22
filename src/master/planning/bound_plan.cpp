#include "cspark/master/planning.hpp"
#include "cspark/plan/bound_semantics.hpp"
#include "bound_aggregation.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("bound plan: " + message);
}
const ColumnField &field(const Schema &schema, uint32_t id) {
    const auto it = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == id; });
    require(it != schema.end(), "unknown field ID"); return *it;
}
}
ExecutionPlan lower_bound_plan(const BoundPlan &p, const TableCatalog &sources, uint32_t partitions) {
    validate_bound_plan(p); auto it = sources.find(p.source_name); require(it != sources.end(), "unresolved source");
    const auto &source = it->second;
    require(bool(source.snapshot) == bool(p.snapshot), "source snapshot mode mismatch");
    if (p.snapshot) {
        const auto &a = *p.snapshot, &b = *source.snapshot;
        require(a.table_id == b.table_id && a.catalog_revision == b.catalog_revision && a.snapshot_id == b.snapshot_id && a.metadata_uri == b.metadata_uri, "stale source snapshot");
    }
    require(source.schema.size() == p.source_schema.size(), "source schema width mismatch");
    for (const auto &f : p.source_schema) {
        const auto &actual = field(source.schema, f.id);
        require(actual.name == f.name && actual.type == f.type && (!actual.nullable || f.nullable), "stale source field");
    }
    if (p.format_version == 2) return lower_bound_aggregation(p, source, partitions);
    LogicalPlan logical; auto definition = source; definition.schema = p.source_schema;
    logical.relations.push_back({1, p.source_name, "s", std::move(definition)});
    if (p.nodes.size() == 3) logical.filter = bind_bound_expression(*p.nodes[1].predicate, p.source_schema);
    const auto &root = p.nodes.back();
    for (const auto &o : root.outputs) {
        logical.projections.push_back({o.field.name, bind_bound_expression(o.expression, p.source_schema), root.kind == BoundNodeKind::Aggregate ? AggregateFunction::Sum : AggregateFunction::None});
        logical.output_schema.push_back(o.field);
    }
    auto result = lower_logical_plan(logical, partitions);
    // Global SUM uses one consumer, not one consumer per hash bucket. This also
    // preserves exactly one NULL row for a globally empty source.
    if (root.kind == BoundNodeKind::Aggregate) {
        auto &maps = result.stages[0]; maps.operation = TaskOperation::ScanProject; maps.partition_key.clear();
        auto &reduce = result.stages[1]; reduce.tasks.clear();
        reduce.dataset_input = DatasetInputKind::Gather;
        PlanTask task{0, {}, 0, 0};
        for (const auto &producer : maps.tasks) task.inputs.push_back({{}, ProducerPartition{0, producer.id, 0}});
        reduce.tasks.push_back(std::move(task));
        result.partition_rule = PartitionRule::FileRoundRobin;
        // DuckDB stores DECIMAL(38,0) in signed HUGEINT. A SUM can fit that
        // backing integer while exceeding the declared 38-digit decimal range;
        // an identity DECIMAL cast does not check that narrower boundary.
        const auto checked_sum = [](const std::string &sql, const std::string &column, bool partial) {
            const auto name = sql_identifier(column);
            const auto limit = "CAST('" + std::string(38, '9') + "' AS DECIMAL(38,0))";
            return "SELECT " + std::string(partial ? "__key, " : "") + "CASE WHEN " + name + " > " + limit +
                " OR " + name + " < -" + limit + " THEN error('SUM exceeds DECIMAL(38,0)') ELSE " + name +
                " END AS " + name + " FROM (" + sql + ") checked_sum";
        };
        maps.local_sql = checked_sum(maps.local_sql, "__value", true);
        reduce.local_sql = checked_sum(reduce.local_sql, root.outputs.front().field.name, false);
    }
    validate_plan(result); return result;
}
} // namespace cspark
