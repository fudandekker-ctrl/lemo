#include "cspark/plan/bound_subquery.hpp"
#include <map>
#include <set>
#include <stdexcept>

namespace cspark {
void validate_bound_subqueries(const BoundPlan &plan) {
    const auto &g = *plan.graph;
    const auto require = [](bool ok, const char *message) {
        if (!ok) throw std::invalid_argument(std::string("bound subquery: ") + message);
    };
    require(g.subqueries.empty() || plan.format_version == 6, "metadata requires v6");
    require(g.subqueries.size() <= 128, "scope budget");
    require(!g.operators.outputs.empty() && (plan.format_version != 6 || (g.operators.outputs[0].id == 0 && g.operators.outputs[0].required)), "main output");
    std::map<uint32_t, const LocalPlanNode *> nodes;
    for (const auto &n : g.operators.nodes) nodes.emplace(n.id, &n);
    std::map<uint32_t, const BoundScalarSubquery *> scopes;
    for (size_t i = 0; i < g.subqueries.size(); ++i) {
        const auto &q = g.subqueries[i];
        require(q.id > 0 && q.id <= 10000 && scopes.emplace(q.id, &q).second, "duplicate/invalid scope");
        require(q.parameters.size() > 0 && q.parameters.size() <= 32, "parameter budget");
        for (auto t : q.parameters) type_sql(t);
        const auto &output = g.operators.outputs.at(i + 1);
        require(output.id == q.id && output.node == q.root && !output.required, "RHS output identity");
        require(nodes.count(q.root) && nodes.at(q.root)->schema.size() == 1, "RHS width/root");
    }
    std::map<uint32_t, std::set<uint32_t>> referenced;
    std::set<uint32_t> consumed;
    const auto scan = [&](uint32_t root, const BoundScalarSubquery *scope) {
        std::set<uint32_t> seen;
        std::function<void(uint32_t)> walk = [&](uint32_t id) {
            if (!seen.insert(id).second) return;
            const auto &n = *nodes.at(id);
            if (scope) require(n.kind == LocalNodeKind::Input || n.kind == LocalNodeKind::Project || n.kind == LocalNodeKind::Filter || is_bound_scalar_aggregate(n), "unsupported RHS relation");
            auto copy = n;
            visit_bound_expressions(copy, [&](Expression &e) {
                std::function<void(const Expression &, unsigned)> expression = [&](const Expression &value, unsigned depth) {
                    require(depth < 64, "expression depth");
                    if (is_bound_marker(value)) {
                        const auto parameter = uint32_t(value->children.at(1)->integer);
                        if (value->name == "__cspark_bound_parameter") {
                            require(scope && parameter <= scope->parameters.size() && value->type == scope->parameters[parameter - 1], "unbound parameter/type");
                            referenced[scope->id].insert(parameter);
                        } else {
                            require(!scope && scopes.count(parameter), "nested/dangling scalar");
                            require(n.kind == LocalNodeKind::Project || n.kind == LocalNodeKind::Filter, "unsupported scalar consumer");
                            const auto &q = *scopes.at(parameter);
                            require(value->children.size() == q.parameters.size() + 2 && value->type == nodes.at(q.root)->schema[0].type, "scalar type/arity");
                            for (size_t j = 0; j < q.parameters.size(); ++j)
                                require(value->children[j + 2]->type == q.parameters[j], "binding type");
                            consumed.insert(q.id);
                        }
                    }
                    for (const auto &child : value->children) expression(child, depth + 1);
                };
                expression(e, 0);
            });
            for (auto child : n.children) walk(child);
        };
        walk(root);
    };
    scan(g.operators.outputs[0].node, nullptr);
    for (const auto &q : g.subqueries) {
        scan(q.root, &q);
        require(consumed.count(q.id) && referenced[q.id].size() == q.parameters.size(), "unused scalar/binding");
    }
}
} // namespace cspark
