#include "../../legacy_planning_api.hpp"
#include "unique_lowering.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <map>
#include <set>

namespace cspark {
namespace {
Expression column(const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column, field.type, field.nullable, 0, field.id, {}, field.name, 0, {}});
}
}
BoundPlan lower_bound_uniques(const BoundPlan &plan) {
    validate_bound_plan(plan);
    if (!plan.graph || plan.graph->uniques.empty()) return plan;
    auto result = plan;
    auto &graph = result.graph->operators;
    uint64_t next = 1;
    for (const auto &node : graph.nodes) next = std::max(next, uint64_t(node.id) + 1);
    auto at = [&](uint32_t id) -> LocalPlanNode & {
        auto found = std::find_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &node) { return node.id == id; });
        if (found == graph.nodes.end()) throw std::invalid_argument("Unique lowering: missing node");
        return *found;
    };
    auto append = [&](LocalPlanNode node) {
        if (next > UINT32_MAX || graph.nodes.size() >= 10000)
            throw std::invalid_argument("Unique lowering: node budget");
        node.id = static_cast<uint32_t>(next++);
        graph.nodes.push_back(std::move(node));
        return graph.nodes.back().id;
    };
    for (const auto &unique : result.graph->uniques) {
        // Work from values: appending nodes must not invalidate the owner or
        // input schema. Nested Unique owners keep the same output identities.
        auto owner = at(unique.node);
        const auto input_id = owner.children[0];
        const auto input_schema = at(input_id).schema;
        auto field = [&](uint32_t id) -> const ColumnField & {
            auto found = std::find_if(input_schema.begin(), input_schema.end(), [&](const auto &f) { return f.id == id; });
            if (found == input_schema.end()) throw std::invalid_argument("Unique lowering: unknown field");
            return *found;
        };
        const std::set<uint32_t> keys(unique.keys.begin(), unique.keys.end());
        const bool key_only = std::all_of(owner.expressions.begin(), owner.expressions.end(), [&](const auto &e) {
            return e->kind == ExpressionKind::Column && !e->relation_id && keys.count(e->column_id);
        });
        uint32_t selected;
        if (key_only) {
            LocalPlanNode group; group.kind = LocalNodeKind::Aggregate; group.children = {input_id};
            for (auto id : keys) { group.schema.push_back(field(id)); group.expressions.push_back(column(field(id))); }
            selected = append(std::move(group));
        } else {
            if (input_schema.size() >= 10000)
                throw PlanningCapabilityError("Unique lowering: first-row selection requires a private field within the Schema limit");
            LocalPlanNode window; window.kind = LocalNodeKind::WindowRowNumber;
            window.children = {input_id}; window.schema = input_schema;
            for (auto id : unique.keys) window.expressions.push_back(column(field(id)));
            for (const auto &key : unique.order)
                window.sort_keys.push_back({column(field(key.field)), key.descending, key.nulls_first});
            uint32_t id = 0; std::set<std::string> names;
            for (const auto &f : input_schema) { id = std::max(id, f.id); names.insert(f.name); }
            if (id == UINT32_MAX) throw std::invalid_argument("Unique lowering: field identity budget");
            auto name = std::string("__unique_row");
            while (names.count(name)) name += "_";
            const ColumnField ordinal{++id, name, {}, false};
            window.schema.push_back(ordinal);
            const auto numbered = append(std::move(window));
            LocalPlanNode filter; filter.kind = LocalNodeKind::Filter;
            filter.children = {numbered}; filter.schema = at(numbered).schema;
            filter.predicate = comparison_expression("=", column(ordinal), integer_expression(1));
            selected = append(std::move(filter));
            graph.version = std::max<uint32_t>(graph.version, 11);
        }
        owner.children = {selected};
        at(unique.node) = std::move(owner);
    }
    result.graph->uniques.clear();
    const auto &metadata=*result.graph;
    const bool needs_v7=!metadata.subqueries.empty() || !metadata.shared_scopes.empty() || !metadata.slices.empty() || !metadata.aggregate_demands.empty() ||
        !metadata.blocking_demands.empty() || !metadata.aggregate_passthroughs.empty() || !metadata.project_sets.empty() || !metadata.aggregate_filters.empty() || !metadata.empty_aggregates.empty();
    result.format_version=needs_v7?7:metadata.shared_roots.empty()?4:5;
    validate_bound_plan(result);
    return result;
}
} // namespace cspark
