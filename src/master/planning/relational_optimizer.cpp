#include "cspark/master/relational_optimizer.hpp"
#include <algorithm>
#include <functional>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
using Consumers = std::map<uint32_t, std::vector<std::pair<uint32_t, uint32_t>>>;
void retire_aliases(RelationalOptimization &result, uint32_t target) {
    for (auto it = result.aliases.begin(); it != result.aliases.end(); ) {
        if (it->second == target) it = result.aliases.erase(it); else ++it;
    }
}
LocalPlanNode &node(LocalPlan &graph, uint32_t id) {
    auto found = std::find_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &n) { return n.id == id; });
    if (found == graph.nodes.end()) throw std::invalid_argument("optimizer missing node");
    return *found;
}
Consumers consumers(const LocalPlan &graph) {
    Consumers result;
    for (const auto &n : graph.nodes) for (uint32_t side = 0; side < n.children.size(); ++side)
        result[n.children[side]].push_back({n.id, side});
    // A result is an additional consumer; never mutate its public Schema.
    for (const auto &o : graph.outputs) result[o.node].push_back({o.node, UINT32_MAX});
    return result;
}
bool safe_project(const LocalPlanNode &n) {
    return n.kind == LocalNodeKind::Project &&
        std::none_of(n.expressions.begin(), n.expressions.end(), [](const auto &e) { return expression_requires_acceptance(e); });
}
Expression substitute(const Expression &expression, const LocalPlanNode &project, size_t &budget, unsigned depth = 0) {
    if (!expression || !budget || depth >= 64) throw std::length_error("optimizer expression budget");
    --budget;
    if (expression->kind == ExpressionKind::Column) {
        if (expression->relation_id != 0) throw std::invalid_argument("optimizer non-unary reference");
        const auto found = std::find_if(project.schema.begin(), project.schema.end(),
            [&](const auto &f) { return f.id == expression->column_id; });
        if (found == project.schema.end()) throw std::invalid_argument("optimizer missing projected field");
        const auto replacement = project.expressions[std::distance(project.schema.begin(), found)];
        // The producer may expose a conservatively nullable output. Replacing
        // that attribute with a stricter expression would require retyping all
        // ancestors; retain the original boundary instead.
        if (replacement->type != expression->type || replacement->nullable != expression->nullable)
            throw std::length_error("optimizer retains conservative attribute type");
        std::function<void(const Expression &, unsigned)> count = [&](const Expression &e, unsigned d) {
            if (!budget || d >= 64) throw std::length_error("optimizer expression budget");
            --budget;
            for (const auto &child : e->children) count(child, d + 1);
        };
        count(replacement, depth); return replacement;
    }
    auto copy = *expression; copy.children.clear();
    for (const auto &child : expression->children) copy.children.push_back(substitute(child, project, budget, depth + 1));
    return std::make_shared<const BoundExpression>(std::move(copy));
}
void erase_node(LocalPlan &graph, uint32_t id) {
    graph.nodes.erase(std::remove_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &n) { return n.id == id; }), graph.nodes.end());
}
bool remove_identity(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators;
    for (const auto &n : g.nodes) {
        if (n.kind != LocalNodeKind::Project) continue;
        const auto &child = node(g, n.children[0]);
        if (n.schema != child.schema) continue;
        bool identity = true;
        for (size_t i = 0; i < n.expressions.size(); ++i) {
            const auto &e = n.expressions[i];
            identity &= e->kind == ExpressionKind::Column && e->relation_id == 0 && e->column_id == n.schema[i].id;
        }
        if (!identity) continue;
        const auto id = n.id, replacement = child.id;
        for (auto &parent : g.nodes) for (auto &input : parent.children) if (input == id) input = replacement;
        for (auto &output : g.outputs) if (output.node == id) output.node = replacement;
        erase_node(g, id);
        for (auto &alias : result.aliases) if (alias.second == id) alias.second = replacement;
        result.aliases[id] = replacement;
        result.changes.push_back({"remove_identity_project", id, replacement, 0}); return true;
    }
    return false;
}
bool collapse_project(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators; const auto uses = consumers(g);
    for (auto &parent : g.nodes) {
        if (parent.kind != LocalNodeKind::Project) continue;
        const auto &child = node(g, parent.children[0]);
        if (!safe_project(child) || uses.at(child.id).size() != 1) continue;
        try {
            size_t budget = 100000; std::vector<Expression> replacements;
            for (const auto &e : parent.expressions) replacements.push_back(substitute(e, child, budget));
            const auto id = child.id, parent_id = parent.id;
            parent.expressions = std::move(replacements); parent.children = child.children;
            erase_node(g, id);
            // A composed expression is not an identity alias for every old
            // child output. Do not advertise a false lineage equivalence.
            retire_aliases(result, id);
            result.changes.push_back({"collapse_project", parent_id, parent_id, 0}); return true;
        } catch (const std::length_error &) { /* No safe bounded substitution. */ }
    }
    return false;
}
bool push_filter(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators; const auto uses = consumers(g);
    for (auto &filter : g.nodes) {
        if (filter.kind != LocalNodeKind::Filter || expression_requires_acceptance(*filter.predicate)) continue;
        auto &project = node(g, filter.children[0]);
        if (!safe_project(project) || uses.at(project.id).size() != 1) continue;
        try {
            size_t budget = 100000; const auto predicate = substitute(*filter.predicate, project, budget);
            const auto grandchild_schema = node(g, project.children[0]).schema;
            const auto expressions = project.expressions;
            project.kind = LocalNodeKind::Filter; project.schema = grandchild_schema;
            project.predicate = predicate; project.expressions.clear();
            filter.kind = LocalNodeKind::Project; filter.predicate.reset(); filter.expressions = expressions;
            retire_aliases(result, project.id);
            result.changes.push_back({"push_filter_through_project", filter.id, filter.id, 0}); return true;
        } catch (const std::length_error &) { /* Preserve evaluation/type boundary. */ }
    }
    return false;
}
void references(const Expression &e, uint32_t side, std::set<uint32_t> &fields) {
    if (!e) return;
    if (e->kind == ExpressionKind::Column && e->relation_id == side) fields.insert(e->column_id);
    for (const auto &child : e->children) references(child, side, fields);
}
bool prune_project(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators; const auto uses = consumers(g);
    for (auto &project : g.nodes) {
        if (project.kind != LocalNodeKind::Project || project.schema.size() < 2) continue;
        const auto &parents = uses.at(project.id); std::set<uint32_t> needed; bool supported = true;
        for (const auto &[id, side] : parents) {
            if (side == UINT32_MAX) { supported = false; break; }
            const auto &parent = node(g, id);
            if (parent.kind != LocalNodeKind::Project && parent.kind != LocalNodeKind::Aggregate && parent.kind != LocalNodeKind::InnerJoin) {
                supported = false; break;
            }
            if (parent.predicate) references(*parent.predicate, side, needed);
            for (const auto &e : parent.expressions) references(e, side, needed);
            for (const auto &a : parent.aggregates) if (a.argument) references(*a.argument, side, needed);
        }
        if (!supported) continue;
        // Unused fallible expressions remain, including their evaluation on
        // rows later discarded by another operator. Preserve nonzero width.
        for (size_t i = 0; i < project.expressions.size(); ++i)
            if (expression_requires_acceptance(project.expressions[i])) needed.insert(project.schema[i].id);
        if (needed.empty()) needed.insert(project.schema.front().id);
        Schema schema; std::vector<Expression> expressions;
        for (size_t i = 0; i < project.schema.size(); ++i) if (needed.count(project.schema[i].id)) {
            schema.push_back(project.schema[i]); expressions.push_back(project.expressions[i]);
        }
        if (schema.size() == project.schema.size()) continue;
        const auto removed = project.schema.size() - schema.size();
        project.schema = std::move(schema); project.expressions = std::move(expressions);
        retire_aliases(result, project.id);
        result.changes.push_back({"prune_project", project.id, project.id, removed}); return true;
    }
    return false;
}
}
RelationalOptimization optimize_bound_graph(const BoundPlan &plan, RelationalOptimizerOptions options) {
    BoundGraphView before(plan);
    if (!options.max_passes || options.max_passes > 64 || !options.max_changes || options.max_changes > 10000)
        throw std::invalid_argument("invalid relational optimizer limits");
    RelationalOptimization result; result.plan = plan;
    if (!options.enabled) return result;
    using Rule = bool (*)(RelationalOptimization &);
    const Rule rules[] = {remove_identity, collapse_project, push_filter, prune_project};
    bool changed = false;
    do {
        changed = false; ++result.passes;
        for (auto rule : rules) {
            if (result.changes.size() >= options.max_changes) break;
            if (rule(result)) { validate_bound_plan(result.plan); changed = true; }
        }
    } while (changed && result.passes < options.max_passes && result.changes.size() < options.max_changes);
    result.limit_reached = changed && (result.passes == options.max_passes || result.changes.size() == options.max_changes);
    BoundGraphView after(result.plan);
    if (before.node(before.result()).schema != after.node(after.result()).schema)
        throw std::logic_error("optimizer changed public result Schema");
    return result;
}
} // namespace cspark
