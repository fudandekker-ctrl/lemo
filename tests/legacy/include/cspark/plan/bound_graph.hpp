#pragma once
#include "cspark/plan/bound_plan.hpp"
#include <map>

namespace cspark {
// Borrowed, validated relational semantics over the existing v4 storage.
// Node/field coordinates are query-local; display names are not identities.
class BoundGraphView {
public:
    explicit BoundGraphView(const BoundPlan &plan);
    BoundGraphView(BoundPlan &&) = delete;
    const BoundOperatorGraph &graph() const { return graph_; }
    const std::vector<uint32_t> &order() const { return order_; }
    const LocalPlanNode &node(uint32_t id) const;
    const BoundRelation &source(uint32_t port) const;
    const ColumnField &field(uint32_t node, uint32_t field) const;
    const ColumnField &resolve(uint32_t owner, const BoundExpression &column) const;
    uint32_t result() const { return graph_.operators.outputs.front().node; }
private:
    const BoundOperatorGraph &graph_;
    std::vector<uint32_t> order_;
    std::map<uint32_t, const LocalPlanNode *> nodes_;
    std::map<uint32_t, const BoundRelation *> sources_;
};
} // namespace cspark
