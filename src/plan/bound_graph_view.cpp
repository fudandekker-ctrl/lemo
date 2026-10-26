#include "cspark/plan/bound_graph.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
const BoundOperatorGraph &checked(const BoundPlan &plan) {
    validate_bound_plan(plan);
    if (!plan.graph) throw std::invalid_argument("relational view requires BoundPlan operator graph");
    return *plan.graph;
}
}
BoundGraphView::BoundGraphView(const BoundPlan &plan) : graph_(checked(plan)) {
    order_ = validate_local_plan(graph_.operators);
    for (const auto &node : graph_.operators.nodes) nodes_.emplace(node.id, &node);
    for (const auto &source : graph_.sources) sources_.emplace(source.id, &source);
}
const LocalPlanNode &BoundGraphView::node(uint32_t id) const {
    const auto found = nodes_.find(id);
    if (found == nodes_.end()) throw std::invalid_argument("unknown relational node");
    return *found->second;
}
const BoundRelation &BoundGraphView::source(uint32_t port) const {
    const auto found = sources_.find(port);
    if (found == sources_.end()) throw std::invalid_argument("unknown relational source");
    return *found->second;
}
const ColumnField &BoundGraphView::field(uint32_t id, uint32_t field_id) const {
    const auto &schema = node(id).schema;
    const auto found = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == field_id; });
    if (found == schema.end()) throw std::invalid_argument("unknown relational output field");
    return *found;
}
const ColumnField &BoundGraphView::resolve(uint32_t owner, const BoundExpression &column) const {
    const auto &children = node(owner).children;
    if (column.kind != ExpressionKind::Column || column.relation_id >= children.size())
        throw std::invalid_argument("invalid relational child reference");
    const auto &result = field(children[column.relation_id], column.column_id);
    if (result.type != column.type || (!column.nullable && result.nullable))
        throw std::invalid_argument("relational field type/nullability mismatch");
    return result;
}
} // namespace cspark
