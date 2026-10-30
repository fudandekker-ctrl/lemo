#include "../../legacy_planning_api.hpp"
#include "cspark/master/relational_optimizer.hpp"
#include <algorithm>
#include <array>
#include <functional>
#include <sstream>
#include "cspark/master/relational_statistics.hpp"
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
const LocalPlanNode &node(const LocalPlan &graph, uint32_t id) {
    auto found = std::find_if(graph.nodes.begin(), graph.nodes.end(), [&](const auto &n) { return n.id == id; });
    if (found == graph.nodes.end()) throw std::invalid_argument("optimizer missing node");
    return *found;
}
Consumers consumers(const BoundPlan &plan) {
    const auto &graph=plan.graph->operators;
    Consumers result;
    for (const auto &n : graph.nodes) for (uint32_t side = 0; side < n.children.size(); ++side)
        result[n.children[side]].push_back({n.id, side});
    // A result is an additional consumer; never mutate its public Schema.
    for (const auto &o : graph.outputs) result[o.node].push_back({o.node, UINT32_MAX});
    // Two output-like uses also fence a singly referenced materialization.
    // Rules may simplify its interior, but cannot retire or narrow the root.
    for(auto id:plan.graph->shared_roots) {result[id].push_back({id,UINT32_MAX});result[id].push_back({id,UINT32_MAX});}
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
        if (n.kind != LocalNodeKind::Project || std::find(result.plan.graph->shared_roots.begin(),result.plan.graph->shared_roots.end(),n.id)!=result.plan.graph->shared_roots.end()) continue;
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
bool remove_redundant_sort(RelationalOptimization &result) {
    auto &graph = result.plan.graph->operators;
    for (const auto &outer : graph.nodes) {
        if (outer.kind != LocalNodeKind::Sort ||
            std::find(result.plan.graph->shared_roots.begin(),result.plan.graph->shared_roots.end(),outer.id) != result.plan.graph->shared_roots.end()) continue;
        const auto &inner = node(graph,outer.children[0]);
        if (inner.kind != LocalNodeKind::Sort || outer.schema != inner.schema || outer.sort_keys.size() != inner.sort_keys.size()) continue;
        bool same = true;
        for (size_t i = 0; i < outer.sort_keys.size(); ++i) {
            const auto &a = outer.sort_keys[i], &b = inner.sort_keys[i];
            same &= a.expression->kind == ExpressionKind::Column && b.expression->kind == ExpressionKind::Column &&
                a.expression->relation_id == 0 && b.expression->relation_id == 0 &&
                a.expression->column_id == b.expression->column_id && a.expression->type == b.expression->type &&
                a.expression->nullable == b.expression->nullable && a.descending == b.descending && a.nulls_first == b.nulls_first;
        }
        if (!same) continue;
        const auto id = outer.id, replacement = inner.id;
        for (auto &parent : graph.nodes) for (auto &child : parent.children) if (child == id) child = replacement;
        for (auto &output : graph.outputs) if (output.node == id) output.node = replacement;
        erase_node(graph,id);
        for (auto &alias : result.aliases) if (alias.second == id) alias.second = replacement;
        result.aliases[id] = replacement;
        result.changes.push_back({"remove_redundant_sort",id,replacement,0});return true;
    }
    return false;
}
bool collapse_project(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators; const auto uses = consumers(result.plan);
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
// Only fields/literals and strict NULL casts are admitted in this batch. It
// does not relax safe_project(), move filters, or change general cast checks.
Expression projection_atom(const Expression &e) {
    switch(e->kind) {
    case ExpressionKind::Column: case ExpressionKind::Integer: case ExpressionKind::Null:
    case ExpressionKind::DecimalLiteral: case ExpressionKind::DateLiteral:
    case ExpressionKind::BooleanLiteral: case ExpressionKind::TextLiteral: return e;
    case ExpressionKind::Cast: {
        auto value=e;
        while(value->kind==ExpressionKind::Cast && value->children.size()==1 && value->nullable)
            value=value->children[0];
        if(value->kind==ExpressionKind::Null && e->nullable)return null_expression(e->type);
        return {};
    }
    default: return {};
    }
}
bool normalize_projection(RelationalOptimization &result) {
    auto &g=result.plan.graph->operators;const auto uses=consumers(result.plan);
    for(auto &parent:g.nodes) {
        if(parent.kind!=LocalNodeKind::Project)continue;
        const auto &child=node(g,parent.children[0]);
        if(child.kind!=LocalNodeKind::Project || uses.at(child.id).size()!=1)continue;
        auto prepared=child;bool atoms=true;
        for(auto &e:prepared.expressions){e=projection_atom(e);if(!e){atoms=false;break;}}
        if(!atoms)continue;
        std::vector<Expression> expressions;
        try {
            size_t budget=100000;
            for(const auto &e:parent.expressions) {
                auto atom=projection_atom(e);if(!atom){atoms=false;break;}
                expressions.push_back(substitute(atom,prepared,budget));
            }
            if(!atoms)continue;
            const auto removed=child.id,id=parent.id;
            parent.expressions=std::move(expressions);parent.children=child.children;
            erase_node(g,removed);retire_aliases(result,removed);
            result.changes.push_back({"normalize_projection",id,id,0});return true;
        }catch(const std::length_error &){ /* Preserve exact type/NULL and expression budget fences. */ }
    }
    return false;
}
bool push_filter(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators; const auto uses = consumers(result.plan);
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
    auto &g = result.plan.graph->operators; const auto uses = consumers(result.plan);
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
            for (const auto &a : parent.aggregates) {if (a.argument) references(*a.argument, side, needed);for(const auto &arg:a.arguments)references(arg,side,needed);}
        }
        if (!supported) continue;
        // Preserve fallible expressions at this master boundary. Task-local
        // pruning still follows native DuckDB semantics. Keep nonzero width.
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
// This proof is intentionally local to reassociation. Worker acceptance remains
// conservative: a movable fixed prefix must not disable runtime error checks.
std::optional<int64_t> exact_integer(const Expression &e, unsigned depth = 0) {
    if (!e || depth >= 64) return {};
    if (e->kind == ExpressionKind::Integer) return e->integer;
    if (e->kind != ExpressionKind::Cast || e->children.size() != 1 ||
        (e->type.kind != TypeKind::SmallInt && e->type.kind != TypeKind::Integer && e->type.kind != TypeKind::BigInt)) return {};
    auto value = exact_integer(e->children[0], depth + 1);
    if (value && e->type.kind == TypeKind::SmallInt && (*value < INT16_MIN || *value > INT16_MAX)) return {};
    if (value && e->type.kind == TypeKind::Integer && (*value < INT32_MIN || *value > INT32_MAX)) return {};
    return value;
}
bool movable(const Expression &e, size_t &budget, unsigned depth = 0) {
    if (!e || !budget || depth >= 64) return false;
    --budget;
    if (exact_integer(e)) return true;
    if (e->kind == ExpressionKind::Scalar && e->name == "substring" && e->children.size() == 3) {
        const auto start = exact_integer(e->children[1]), length = exact_integer(e->children[2]);
        // Positive fixed prefix of an already typed VARCHAR column: no negative
        // length, offset/length range error or interval arithmetic overflow.
        return e->children[0]->kind == ExpressionKind::Column && e->children[0]->type.kind == TypeKind::Varchar &&
            start && *start == 1 && length && *length >= 0 && *length <= INT32_MAX;
    }
    auto own = *e;
    for (auto &child : own.children) child = null_expression(child->type);
    if (expression_requires_acceptance(std::make_shared<const BoundExpression>(std::move(own)))) return false;
    for (const auto &child : e->children) if (!movable(child, budget, depth + 1)) return false;
    return true;
}
bool direct_project(const LocalPlanNode &n) {
    return n.kind == LocalNodeKind::Project && std::all_of(n.expressions.begin(), n.expressions.end(),
        [](const auto &e) { return e->kind == ExpressionKind::Column; });
}
Expression attribute(uint32_t side, const ColumnField &f) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        ExpressionKind::Column, f.type, f.nullable, side, f.id, {}, f.name, 0, {}});
}
using ResolveColumn = std::function<Expression(uint32_t, uint32_t)>;
Expression rewrite_columns(const Expression &e, const ResolveColumn &resolve, size_t &budget, unsigned depth = 0) {
    if (!budget || depth >= 64) throw std::length_error("reassociation expression budget");
    --budget;
    if (e->kind == ExpressionKind::Column) {
        auto replacement = resolve(e->relation_id, e->column_id);
        if (replacement->type != e->type || replacement->nullable != e->nullable)
            throw std::length_error("reassociation retains conservative attribute metadata");
        return replacement;
    }
    auto copy = *e; copy.children.clear();
    for (const auto &child : e->children) copy.children.push_back(rewrite_columns(child, resolve, budget, depth + 1));
    return std::make_shared<const BoundExpression>(std::move(copy));
}
void conjuncts(const Expression &e, std::vector<Expression> &parts) {
    if (e->kind == ExpressionKind::And) for (const auto &child : e->children) conjuncts(child, parts);
    else parts.push_back(e);
}
Expression conjunction(const std::vector<Expression> &parts) {
    return parts.size() == 1 ? parts.front() : boolean_expression(ExpressionKind::And, parts);
}
void columns(const Expression &e, std::set<std::pair<uint32_t, uint32_t>> &result) {
    if (e->kind == ExpressionKind::Column) result.emplace(e->relation_id, e->column_id);
    for (const auto &child : e->children) columns(child, result);
}
// Spark v4.0.1 catalyst/optimizer/{Optimizer.scala,joins.scala}:
// CombineFilters / PushPredicateThroughJoin / ColumnPruning / ReorderJoin,
// adapted to owned field coordinates and checked evaluation.
Expression bounded_conjunction(const std::vector<Expression> &parts) {
    const auto result = conjunction(parts);
    size_t budget = 100000;
    std::function<void(const Expression &, unsigned)> check = [&](const Expression &e, unsigned depth) {
        if (!budget || depth >= 64) throw std::length_error("optimizer predicate budget");
        --budget;
        for (const auto &child : e->children) check(child, depth + 1);
    };
    check(result, 0);
    return result;
}
bool validate_rewrite(const BoundPlan &candidate) {
    try { validate_bound_plan(candidate); }
    catch (const std::invalid_argument &error) {
        // Inserting a Project/Filter or changing Join shape can exhaust the
        // existing graph-depth limit even though the source graph is valid.
        if (std::string(error.what()) == "local plan: graph too deep") return false;
        throw;
    }
    return true;
}
uint32_t reserve_node(std::set<uint32_t> &reserved) {
    if (reserved.empty() || *reserved.rbegin() == UINT32_MAX)
        throw std::length_error("optimizer node identity exhausted");
    const auto id = *reserved.rbegin() + 1;
    reserved.insert(id);
    return id;
}
bool total_region(const BoundPlan &plan, uint32_t root, bool reject_checked = false) {
    const auto &g = plan.graph->operators;
    std::set<uint32_t> seen;
    size_t budget = 100000;
    std::function<bool(uint32_t, unsigned)> visit = [&](uint32_t id, unsigned depth) {
        if (!budget || depth >= 64) return false;
        --budget;
        if (!seen.insert(id).second) return true;
        if (std::find(plan.graph->shared_roots.begin(), plan.graph->shared_roots.end(), id) != plan.graph->shared_roots.end()) return false;
        const auto &n = node(g, id);
        if (n.kind != LocalNodeKind::Input && n.kind != LocalNodeKind::Project &&
            n.kind != LocalNodeKind::Filter && n.kind != LocalNodeKind::InnerJoin) return false;
        if (n.predicate && (!movable(*n.predicate, budget) || (reject_checked && expression_requires_acceptance(*n.predicate)))) return false;
        for (const auto &e : n.expressions) if (!movable(e, budget) || (reject_checked && expression_requires_acceptance(e))) return false;
        for (auto child : n.children) if (!visit(child, depth + 1)) return false;
        return true;
    };
    return visit(root, 0);
}
bool combine_filters(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators;
    const auto uses = consumers(result.plan);
    for (auto &parent : g.nodes) {
        if (parent.kind != LocalNodeKind::Filter) continue;
        const auto &child = node(g, parent.children[0]);
        if (child.kind != LocalNodeKind::Filter || uses.at(child.id).size() != 1 ||
            expression_requires_acceptance(*parent.predicate) || expression_requires_acceptance(*child.predicate)) continue;
        std::vector<Expression> parts;
        conjuncts(*child.predicate, parts); conjuncts(*parent.predicate, parts);
        Expression predicate;
        try { predicate = bounded_conjunction(parts); }
        catch (const std::length_error &) { continue; }
        const auto id = parent.id, retired = child.id;
        parent.predicate = std::move(predicate);
        parent.children = child.children;
        erase_node(g, retired);
        retire_aliases(result, retired);
        result.changes.push_back({"combine_filters", id, id, 0});
        return true;
    }
    return false;
}
bool push_join_predicates(RelationalOptimization &result, std::set<uint32_t> &reserved) {
    auto &g = result.plan.graph->operators;
    const auto uses = consumers(result.plan);
    for (const auto &owner : g.nodes) {
        const bool filtered = owner.kind == LocalNodeKind::Filter;
        if (!filtered && owner.kind != LocalNodeKind::InnerJoin) continue;
        const auto &join = filtered ? node(g, owner.children[0]) : owner;
        if (join.kind != LocalNodeKind::InnerJoin || (filtered && uses.at(join.id).size() != 1) ||
            !total_region(result.plan, owner.id)) continue;
        try {
            size_t budget = 100000;
            Expression predicate = *owner.predicate;
            if (filtered) predicate = rewrite_columns(predicate, [&](uint32_t, uint32_t field) {
                const auto found = std::find_if(join.schema.begin(), join.schema.end(), [&](const auto &f) { return f.id == field; });
                return join.expressions.at(std::distance(join.schema.begin(), found));
            }, budget);
            std::vector<Expression> terms, left, right, stay;
            conjuncts(predicate, terms);
            for (const auto &term : terms) {
                std::set<std::pair<uint32_t, uint32_t>> refs;
                columns(term, refs);
                const bool l = !refs.empty() && std::all_of(refs.begin(), refs.end(), [](const auto &r) { return r.first == 0; });
                const bool r = !refs.empty() && std::all_of(refs.begin(), refs.end(), [](const auto &r) { return r.first == 1; });
                if (l || r) {
                    auto moved = rewrite_columns(term, [&](uint32_t side, uint32_t field) {
                        const auto &schema = node(g, join.children[side]).schema;
                        const auto f = std::find_if(schema.begin(), schema.end(), [&](const auto &v) { return v.id == field; });
                        return attribute(0, *f);
                    }, budget);
                    (l ? left : right).push_back(std::move(moved));
                } else stay.push_back(term);
            }
            // A filter's cross-side predicates can become Join conditions even
            // when neither side has a locally evaluable conjunct.
            if (!filtered && left.empty() && right.empty()) continue;
            if (g.nodes.size() + !left.empty() + !right.empty() > 10000) continue;
            auto candidate = result.plan;
            auto &updated = candidate.graph->operators;
            auto replacement = join;
            for (unsigned side = 0; side < 2; ++side) {
                const auto &parts = side ? right : left;
                if (parts.empty()) continue;
                LocalPlanNode filter;
                filter.id = reserve_node(reserved); filter.kind = LocalNodeKind::Filter;
                filter.children = {join.children[side]}; filter.schema = node(g, join.children[side]).schema;
                filter.predicate = bounded_conjunction(parts);
                replacement.children[side] = filter.id;
                updated.nodes.push_back(std::move(filter));
            }
            if (filtered) {
                if (!stay.empty()) replacement.predicate = bounded_conjunction({*join.predicate, bounded_conjunction(stay)});
                auto &filter = node(updated, owner.id);
                filter.kind = LocalNodeKind::Project; filter.predicate.reset();
                for (const auto &field : filter.schema) filter.expressions.push_back(attribute(0, field));
            } else replacement.predicate = stay.empty() ? comparison_expression("=", integer_expression(1), integer_expression(1)) : bounded_conjunction(stay);
            node(updated, join.id) = std::move(replacement);
            if (!validate_rewrite(candidate)) continue;
            const auto id = owner.id;
            result.plan = std::move(candidate);
            result.changes.push_back({"push_join_predicates", id, id, 0});
            return true;
        } catch (const std::length_error &) { /* Keep the original bounded graph. */ }
    }
    return false;
}

bool prune_columns(RelationalOptimization &result, std::set<uint32_t> &reserved) {
    BoundGraphView view(result.plan);
    const auto order = view.order();
    std::map<uint32_t, std::set<uint32_t>> needed;
    const auto all = [&](uint32_t id) { for (const auto &f : view.node(id).schema) needed[id].insert(f.id); };
    for (const auto &output : view.graph().operators.outputs) all(output.node);
    for (auto id : view.graph().shared_roots) all(id);
    for (auto it = order.rbegin(); it != order.rend(); ++it) {
        const auto &n = view.node(*it);
        auto &fields = needed[n.id];
        if (n.kind == LocalNodeKind::Project || n.kind == LocalNodeKind::InnerJoin || n.kind == LocalNodeKind::NestedLoopJoin) {
            for (size_t i = 0; i < n.expressions.size(); ++i)
                if (expression_requires_acceptance(n.expressions[i])) fields.insert(n.schema[i].id);
            if (fields.empty()) fields.insert(n.schema.front().id); // Preserve bag cardinality.
            for (uint32_t side = 0; side < n.children.size(); ++side) {
                if (n.predicate) references(*n.predicate, side, needed[n.children[side]]);
                for (size_t i = 0; i < n.expressions.size(); ++i)
                    if (fields.count(n.schema[i].id)) references(n.expressions[i], side, needed[n.children[side]]);
            }
        } else if (n.kind == LocalNodeKind::Filter) {
            references(*n.predicate, 0, fields);
            needed[n.children[0]].insert(fields.begin(), fields.end());
        } else if (n.kind == LocalNodeKind::Aggregate) {
            for (const auto &e : n.expressions) references(e, 0, needed[n.children[0]]);
            for (const auto &a : n.aggregates) {
                if (a.argument) references(*a.argument, 0, needed[n.children[0]]);
                for (const auto &e : a.arguments) references(e, 0, needed[n.children[0]]);
            }
        } else for (auto child : n.children) all(child);
    }
    // Retire consumer expressions before narrowing their producers, so every
    // individual rewrite remains a valid graph (including unused aliases).
    for (auto it = order.rbegin(); it != order.rend(); ++it) {
        const auto id = *it;
        const auto &n = view.node(id);
        if (n.kind != LocalNodeKind::Project && n.kind != LocalNodeKind::InnerJoin && n.kind != LocalNodeKind::NestedLoopJoin) continue;
        const auto &fields = needed[id];
        if (fields.size() >= n.schema.size()) continue;
        auto candidate = result.plan;
        auto &g = candidate.graph->operators;
        auto &replacement = node(g, id);
        replacement.schema.clear(); replacement.expressions.clear();
        for (size_t i = 0; i < n.schema.size(); ++i) if (fields.count(n.schema[i].id)) {
            replacement.schema.push_back(n.schema[i]); replacement.expressions.push_back(n.expressions[i]);
        }
        const auto removed = n.schema.size() - replacement.schema.size();
        // Filters retain their child's complete Schema, including predicate-only
        // fields. Other passthrough operators are conservative demand fences.
        for (auto current : order) {
            auto &filter = node(g, current);
            if (filter.kind == LocalNodeKind::Filter) filter.schema = node(g, filter.children[0]).schema;
        }
        validate_bound_plan(candidate);
        retire_aliases(result, id);
        for (auto current : order) if (view.node(current).kind == LocalNodeKind::Filter) retire_aliases(result, current);
        result.plan = std::move(candidate);
        result.changes.push_back({"prune_columns", id, id, removed});
        return true;
    }
    // Narrow inputs before a Join/Aggregate Exchange without changing source
    // descriptors or removing checked expressions in the producer.
    for (auto id : order) {
        const auto &n = view.node(id);
        if (n.kind != LocalNodeKind::InnerJoin && n.kind != LocalNodeKind::NestedLoopJoin && n.kind != LocalNodeKind::Aggregate) continue;
        for (uint32_t side = 0; side < n.children.size(); ++side) {
            std::set<uint32_t> fields;
            if (n.predicate) references(*n.predicate, side, fields);
            for (const auto &e : n.expressions) references(e, side, fields);
            for (const auto &a : n.aggregates) {
                if (a.argument) references(*a.argument, side, fields);
                for (const auto &e : a.arguments) references(e, side, fields);
            }
            const auto &child = view.node(n.children[side]);
            if (fields.empty()) fields.insert(child.schema.front().id);
            if (fields.size() >= child.schema.size()) continue;
            if (view.graph().operators.nodes.size() >= 10000) continue;
            if (*reserved.rbegin() == UINT32_MAX) continue;
            LocalPlanNode project;
            project.id = reserve_node(reserved); project.kind = LocalNodeKind::Project; project.children = {child.id};
            for (const auto &f : child.schema) if (fields.count(f.id)) {
                project.schema.push_back(f); project.expressions.push_back(attribute(0, f));
            }
            auto candidate = result.plan;
            const auto removed = child.schema.size() - project.schema.size();
            node(candidate.graph->operators, id).children[side] = project.id;
            candidate.graph->operators.nodes.push_back(project);
            if (!validate_rewrite(candidate)) continue;
            result.plan = std::move(candidate);
            result.changes.push_back({"prune_join_input", id, project.id, removed});
            return true;
        }
    }
    return false;
}

bool reorder_inner_joins(RelationalOptimization &result, std::set<uint32_t> &reserved, const TableCatalog *sources=nullptr) {
    auto &g = result.plan.graph->operators;
    const auto uses = consumers(result.plan);
    for (const auto &root : g.nodes) {
        if(root.kind!=LocalNodeKind::InnerJoin)continue;
        CostDecisionDiagnostic scratch;CostDecisionDiagnostic *cost=&scratch;
        if(sources) {
            scratch.node=root.id;scratch.rewrite_index=uint32_t(result.changes.size());scratch.scope="join-order";scratch.model="left-deep-intermediate-v1";scratch.unit=CostUnit::EstimatedIntermediateBytes;
            if(auto *record=record_cost_decision(result.cost_diagnostics,scratch))cost=record;
        }
        if(!total_region(result.plan,root.id)) {cost->reason=CostReason::UnsafeRegion;continue;}
        if (sources) {
            auto current=root.id;bool nested=false;
            for(unsigned depth=0;depth<32;++depth) {
                const auto &parents=uses.at(current);
                if(parents.size()!=1 || parents.front().second==UINT32_MAX) break;
                const auto &parent=node(g,parents.front().first);
                if(parent.kind==LocalNodeKind::InnerJoin) {nested=true;break;}
                if(!direct_project(parent)) break;current=parent.id;
            }
            if(nested) {cost->reason=CostReason::CoveredByParent;continue;}
        }
        try {
            using Fields = std::map<uint32_t, Expression>;
            std::vector<uint32_t> leaves, retired;
            std::vector<Expression> terms;
            size_t budget = 100000;
            unsigned unconnected = 0;
            std::function<Fields(uint32_t, unsigned)> flatten = [&](uint32_t id, unsigned depth) -> Fields {
                if (depth >= 32 || !budget) throw std::length_error("Join reorder graph budget");
                --budget;
                const auto &n = node(g, id);
                if (id != root.id && uses.at(id).size() != 1) throw std::length_error("Join reorder shared input");
                bool project=direct_project(n);
                if (sources && project) {
                    auto target=n.children[0];unsigned steps=0;
                    while (direct_project(node(g,target)) && ++steps<32) target=node(g,target).children[0];
                    if(node(g,target).kind!=LocalNodeKind::InnerJoin) project=false;
                }
                if (n.kind != LocalNodeKind::InnerJoin && !project) {
                    if (leaves.size() >= (sources?8:16)) throw std::length_error("Join reorder relation budget");
                    const auto side = static_cast<uint32_t>(leaves.size()); leaves.push_back(id);
                    Fields fields; for (const auto &f : n.schema) fields.emplace(f.id, attribute(side, f));
                    return fields;
                }
                std::vector<Fields> inputs;
                for (auto child : n.children) inputs.push_back(flatten(child, depth + 1));
                const ResolveColumn resolve = [&](uint32_t side, uint32_t field) { return inputs.at(side).at(field); };
                if (!project) {
                    std::vector<Expression> parts; conjuncts(*n.predicate, parts);
                    bool connected = false;
                    for (const auto &part : parts) {
                        std::set<std::pair<uint32_t, uint32_t>> refs; columns(part, refs);
                        connected |= std::any_of(refs.begin(), refs.end(), [](const auto &r) { return r.first == 0; }) &&
                            std::any_of(refs.begin(), refs.end(), [](const auto &r) { return r.first == 1; });
                        const bool neutral=part->kind==ExpressionKind::BooleanLiteral && part->integer;
                        const bool same_integer=part->kind==ExpressionKind::Compare && part->name=="=" &&
                            part->children[0]->kind==ExpressionKind::Integer && part->children[1]->kind==ExpressionKind::Integer &&
                            part->children[0]->integer==part->children[1]->integer;
                        if(!sources || (!neutral && !same_integer)) terms.push_back(rewrite_columns(part, resolve, budget));
                    }
                    if (!connected) ++unconnected;
                }
                Fields fields;
                for (size_t i = 0; i < n.schema.size(); ++i)
                    fields.emplace(n.schema[i].id, rewrite_columns(n.expressions[i], resolve, budget));
                if (id != root.id) retired.push_back(id);
                return fields;
            };
            const auto outputs = flatten(root.id, 0);
            cost->relations=uint32_t(leaves.size());
            if (leaves.size()<3 || (!sources && !unconnected)) {cost->reason=CostReason::TooFewRelations;continue;}
            std::vector<uint32_t> preferred;
            std::string cost_detail;
            if (sources) {
                // Enumerate connected left-deep subsets, retaining one minimum
                // estimated intermediate-byte plan per subset. No Cartesian or
                // checked-expression expansion, no exponential unbounded search.
                const auto original_stats=estimate_bound_graph(result.plan,*sources);
                for(auto leaf:leaves) {const auto &s=original_stats.at(leaf);cost->inputs.push_back({leaf,s.rows,s.logical_bytes,s.rows_upper_bound,{}});}
                uint64_t original_cost=0;
                bool supported=true;
                for (auto id:retired) if (node(g,id).kind==LocalNodeKind::InnerJoin) {
                    const auto &stats=original_stats.at(id);
                    if (!stats.logical_bytes.value || !stats.rows.value || stats.rows.kind==StatisticsKind::UpperBound) {cost->reason=!stats.rows.value?CostReason::MissingRows:stats.rows.kind==StatisticsKind::UpperBound?CostReason::UpperBoundRows:CostReason::MissingLogicalBytes;supported=false;break;}
                    if(*stats.logical_bytes.value>UINT64_MAX-original_cost) {cost->reason=CostReason::CostOverflow;supported=false;break;}
                    original_cost+=*stats.logical_bytes.value;
                }
                if (!supported) continue;
                cost->candidates.push_back({"original",{},true,true,true,CostReason::Selected,static_cast<long double>(original_cost)});
                const auto full=(1U<<leaves.size())-1;
                using Coordinate=std::pair<uint32_t,uint32_t>;
                std::map<Coordinate,ColumnField> canonical;
                for(uint32_t side=0;side<leaves.size();++side) for(const auto &field:node(g,leaves[side]).schema) {
                    if(canonical.size()>=256) throw std::length_error("CBO carried-field budget");
                    auto mapped=field;mapped.id=canonical.size()+1;mapped.name="__cbo_"+std::to_string(mapped.id);
                    canonical.emplace(Coordinate{side,field.id},std::move(mapped));
                }
                std::set<Coordinate> final_fields;
                for(const auto &[id,value]:outputs) { (void)id; columns(value,final_fields); }
                std::vector<uint32_t> term_masks;
                for(const auto &term:terms) {
                    auto equality=term;
                    if(term->kind==ExpressionKind::Scalar && term->name=="not" && term->children.size()==1 &&
                        term->children[0]->kind==ExpressionKind::Scalar && term->children[0]->name=="distinct_from") equality=term->children[0];
                    else if(term->kind!=ExpressionKind::Compare || term->name!="=") {supported=false;break;}
                    if(equality->children[0]->kind!=ExpressionKind::Column || equality->children[1]->kind!=ExpressionKind::Column ||
                        equality->children[0]->relation_id==equality->children[1]->relation_id) {supported=false;break;}
                    term_masks.push_back((1U<<equality->children[0]->relation_id)|(1U<<equality->children[1]->relation_id));
                }
                if(!supported || terms.empty()) {cost->reason=CostReason::UnsupportedKeys;continue;}
                struct State { RelationalStatistics statistics; Schema schema; std::vector<uint32_t> order; uint64_t cost=0; };
                std::map<uint32_t,State> states;
                for(uint32_t side=0;side<leaves.size();++side) {
                    State state;state.statistics=original_stats.at(leaves[side]);
                    if(!state.statistics.rows.value || state.statistics.rows.kind==StatisticsKind::UpperBound || !state.statistics.logical_bytes.value) {cost->reason=!state.statistics.rows.value?CostReason::MissingRows:state.statistics.rows.kind==StatisticsKind::UpperBound?CostReason::UpperBoundRows:CostReason::MissingLogicalBytes;supported=false;break;}
                    state.statistics.columns.clear();state.order={side};
                    for(const auto &field:node(g,leaves[side]).schema) {
                        const auto &mapped=canonical.at({side,field.id});state.schema.push_back(mapped);
                        const auto found=original_stats.at(leaves[side]).columns.find(field.id);
                        if(found!=original_stats.at(leaves[side]).columns.end()) state.statistics.columns.emplace(mapped.id,found->second);
                    }
                    states.emplace(1U<<side,std::move(state));cost->states=uint32_t(states.size());
                }
                if(!supported) continue;
                uint32_t candidates=0;
                for(uint32_t mask=1;mask<full;++mask) {
                    const auto previous=states.find(mask);if(previous==states.end()) continue;
                    for(uint32_t next=0;next<leaves.size();++next) {
                        const auto bit=1U<<next, combined=mask|bit;if(mask&bit) continue;
                        cost->attempts=candidates+1;
                        if(++candidates>4096) throw std::length_error("CBO candidate budget");
                        std::vector<Expression> predicates;
                        for(size_t i=0;i<terms.size();++i) if((term_masks[i]&combined)==term_masks[i] &&
                            (term_masks[i]&bit) && (term_masks[i]&mask))
                            predicates.push_back(rewrite_columns(terms[i],[&](uint32_t side,uint32_t field){return attribute(side==next?1:0,canonical.at({side,field}));},budget));
                        if(predicates.empty()) {++cost->disconnected;continue;}
                        LocalPlanNode trial;trial.kind=LocalNodeKind::InnerJoin;trial.predicate=bounded_conjunction(predicates);
                        auto required=final_fields;
                        for(size_t i=0;i<terms.size();++i) if((term_masks[i]&combined)!=term_masks[i]) columns(terms[i],required);
                        for(const auto &[coordinate,field]:canonical) if((combined&(1U<<coordinate.first)) && required.count(coordinate)) {
                            trial.schema.push_back(field);trial.expressions.push_back(attribute(coordinate.first==next?1:0,field));
                        }
                        auto estimate=estimate_relational_join(trial,previous->second.statistics,states.at(bit).statistics);
                        if(!estimate.rows.value || estimate.rows.kind==StatisticsKind::UpperBound || !estimate.logical_bytes.value) {++cost->uncosted;continue;}
                        const auto extra=combined==full?0:*estimate.logical_bytes.value;
                        if(extra>UINT64_MAX-previous->second.cost) {++cost->overflowed;continue;}
                        const auto candidate_cost=previous->second.cost+extra;
                        const auto found=states.find(combined);
                        if(found!=states.end() && found->second.cost<=candidate_cost) continue;
                        State state;state.statistics=std::move(estimate);state.schema=std::move(trial.schema);state.order=previous->second.order;
                        state.order.push_back(next);state.cost=candidate_cost;states[combined]=std::move(state);cost->states=uint32_t(states.size());
                    }
                }
                const auto best=states.find(full);
                cost->states=uint32_t(states.size());
                if(best==states.end()) {cost->reason=CostReason::NoConnectedPlan;continue;}
                cost->candidates.push_back({"best-left-deep",{},true,true,false,CostReason::NoStrictSaving,static_cast<long double>(best->second.cost)});
                if(!(best->second.cost<original_cost)) {cost->reason=CostReason::NoStrictSaving;continue;}
                preferred=best->second.order;
                std::ostringstream detail;detail<<"CBO left-deep DP relations="<<leaves.size()<<" states="<<states.size()<<" candidates="<<candidates
                    <<" intermediate_bytes="<<original_cost<<"->"<<best->second.cost<<" order=";
                for(auto side:preferred) detail<<leaves[side]<<',';
                cost_detail=detail.str();
            }
            const auto first=preferred.empty()?0:preferred.front();
            std::set<uint32_t> joined{first};
            std::vector<uint32_t> remaining;
            for (uint32_t i=0;i<leaves.size();++i) if(i!=first) remaining.push_back(i);
            uint32_t parent = leaves[first];
            std::map<std::pair<uint32_t, uint32_t>, ColumnField> carried;
            for (const auto &f : node(g, parent).schema) carried.emplace(std::make_pair(first,f.id),f);
            std::vector<LocalPlanNode> replacements;
            unsigned new_unconnected = 0;
            while (!remaining.empty()) {
                const auto connects = [&](uint32_t next) {
                    for (const auto &term : terms) {
                        std::set<std::pair<uint32_t, uint32_t>> refs; columns(term, refs);
                        bool left = false, right = false, outside = false;
                        for (const auto &ref : refs) {
                            left |= joined.count(ref.first) != 0; right |= ref.first == next;
                            outside |= !joined.count(ref.first) && ref.first != next;
                        }
                        if (left && right && !outside) return true;
                    }
                    return false;
                };
                auto selected=preferred.empty()?std::find_if(remaining.begin(),remaining.end(),connects):
                    std::find(remaining.begin(),remaining.end(),preferred[joined.size()]);
                if (selected == remaining.end()) { selected = remaining.begin(); ++new_unconnected; }
                const auto next = *selected; remaining.erase(selected);
                const ResolveColumn resolve = [&](uint32_t side, uint32_t field) {
                    if (side != next) return attribute(0, carried.at({side, field}));
                    const auto &schema = node(g, leaves[next]).schema;
                    const auto f = std::find_if(schema.begin(), schema.end(), [&](const auto &v) { return v.id == field; });
                    return attribute(1, *f);
                };
                std::vector<Expression> ready, later;
                for (const auto &term : terms) {
                    std::set<std::pair<uint32_t, uint32_t>> refs; columns(term, refs);
                    const bool available = std::all_of(refs.begin(), refs.end(), [&](const auto &r) { return joined.count(r.first) || r.first == next; });
                    if (available) ready.push_back(rewrite_columns(term, resolve, budget));
                    else later.push_back(term);
                }
                terms = std::move(later);
                LocalPlanNode join; join.id = remaining.empty() ? root.id : reserve_node(reserved);
                join.kind = LocalNodeKind::InnerJoin; join.children = {parent, leaves[next]};
                join.predicate = ready.empty() ? comparison_expression("=", integer_expression(1), integer_expression(1)) : bounded_conjunction(ready);
                if (remaining.empty()) {
                    join.schema = root.schema;
                    for (const auto &f : root.schema) join.expressions.push_back(rewrite_columns(outputs.at(f.id), resolve, budget));
                } else {
                    auto next_fields = carried;
                    for (const auto &f : node(g, leaves[next]).schema) next_fields.emplace(std::make_pair(next, f.id), f);
                    if (sources) {
                        std::set<std::pair<uint32_t,uint32_t>> required;
                        for(const auto &[id,value]:outputs) { (void)id;columns(value,required); }
                        for(const auto &term:terms) columns(term,required);
                        for(auto it=next_fields.begin();it!=next_fields.end();) {
                            if(!required.count(it->first)) it=next_fields.erase(it);else ++it;
                        }
                    }
                    if (next_fields.size() > 10000) throw std::length_error("Join reorder Schema budget");
                    for (auto &entry : next_fields) {
                        join.expressions.push_back(resolve(entry.first.first, entry.first.second));
                        auto &f = entry.second; f.id = join.schema.size() + 1;
                        f.name = "__reorder_" + std::to_string(join.id) + "_" + std::to_string(f.id);
                        join.schema.push_back(f);
                    }
                    carried = std::move(next_fields);
                }
                parent = join.id; joined.insert(next); replacements.push_back(std::move(join));
            }
            if ((!sources && new_unconnected>=unconnected) || !terms.empty()) continue;
            auto candidate = result.plan;
            auto &updated = candidate.graph->operators;
            for (auto id : retired) erase_node(updated, id);
            erase_node(updated, root.id);
            updated.nodes.insert(updated.nodes.end(), replacements.begin(), replacements.end());
            if (!validate_rewrite(candidate)) {cost->reason=CostReason::CandidateInvalid;if(cost->candidates.size()>1){auto &best=cost->candidates[1];best.legal=best.eligible=false;best.reason=CostReason::CandidateInvalid;}continue;}
            if(sources) {
                cost->reason=CostReason::Selected;cost->candidates[0].selected=false;cost->candidates[0].reason=CostReason::NoStrictSaving;
                cost->candidates[1].selected=true;cost->candidates[1].reason=CostReason::Selected;
                for(auto side:preferred)cost->selected_order.push_back(leaves[side]);
            }
            const auto id = root.id;
            result.plan = std::move(candidate);
            for (auto retired_id : retired) retire_aliases(result, retired_id);
            result.changes.push_back({sources?"cost_reorder_inner_joins":"reorder_inner_joins",id,id,0,cost_detail});
            return true;
        } catch (const std::length_error &error) {cost->reason=CostReason::SearchBoundary;cost->boundary_detail=std::string(error.what()).substr(0,160);}
    }
    return false;
}
// PostgreSQL 17.4 optimizer/README, outer-join identity 1:
// (A LEFT B ON ab) INNER C ON ac == (A INNER C ON ac) LEFT B ON ab.
// Also commute a LeftAntiJoin with a filtered C using the same one-side
// condition as Spark 4.0.1 PushLeftSemiLeftAntiThroughJoin. Spark pushes
// anti down; here the inverse identity moves a selective InnerJoin earlier.
// Only the preserved side may occur in ac. Keep a Project at the original
// root so nullable RHS fields and the public output coordinates remain exact.
bool reassociate_left_join(RelationalOptimization &result) {
    auto &g = result.plan.graph->operators;
    const auto uses = consumers(result.plan);
    for (const auto &outer : g.nodes) {
        if (outer.kind != LocalNodeKind::InnerJoin || uses.at(outer.id).size() != 1) continue;
        for (uint32_t nested = 0; nested < 2; ++nested) {
            auto child = outer.children[nested];
            std::vector<uint32_t> projections;
            while (direct_project(node(g, child)) && uses.at(child).size() == 1 && projections.size() < 64) {
                projections.push_back(child); child = node(g, child).children.front();
            }
            const auto &left = node(g, child);
            if (g.nodes.size() >= 10000 || (left.kind != LocalNodeKind::LeftJoin && left.kind != LocalNodeKind::LeftAntiJoin) || uses.at(left.id).size() != 1 ||
                !std::all_of(left.expressions.begin(), left.expressions.end(), [](const auto &e) { return e->kind == ExpressionKind::Column; })) continue;
            const auto a = left.children[0], b = left.children[1], c = outer.children[1-nested];
            const bool anti = left.kind == LocalNodeKind::LeftAntiJoin;
            if (anti) {
                auto filtered = c;
                size_t depth = 0;
                while (direct_project(node(g,filtered)) && depth++ < 64)
                    filtered = node(g,filtered).children.front();
                if (node(g,filtered).kind != LocalNodeKind::Filter) continue;
            }
            if (!total_region(result.plan, a, true) || !total_region(result.plan, b, true) || !total_region(result.plan, c, true)) continue;
            size_t budget = 100000;
            if (expression_requires_acceptance(*left.predicate) || expression_requires_acceptance(*outer.predicate)) continue;
            // The original output expressions remain above both Joins, so even
            // checked arithmetic is retained at the same candidate-row boundary.
            try {
                const auto field = [&](uint32_t id, uint32_t key) -> const ColumnField & {
                    const auto &schema = node(g,id).schema;
                    const auto it = std::find_if(schema.begin(),schema.end(),[&](const auto &f) { return f.id == key; });
                    if (it == schema.end()) throw std::logic_error("LEFT reassociation missing field");
                    return *it;
                };
                std::function<Expression(uint32_t,uint32_t,unsigned)> origin = [&](uint32_t id,uint32_t key,unsigned depth) -> Expression {
                    if (!budget || depth >= 64) throw std::length_error("LEFT reassociation projection budget");
                    --budget;
                    const auto &f = field(id,key);
                    if (id == left.id || id == c) return attribute(id == left.id ? 0 : 1,f);
                    const auto &project = node(g,id);
                    const auto it = std::find_if(project.schema.begin(),project.schema.end(),[&](const auto &v) { return v.id == key; });
                    const auto &e = project.expressions.at(std::distance(project.schema.begin(),it));
                    auto value = origin(project.children.front(),e->column_id,depth+1);
                    if (value->type != f.type || value->nullable != f.nullable) throw std::length_error("LEFT reassociation projection metadata");
                    return value;
                };
                const ResolveColumn resolve = [&](uint32_t side,uint32_t key) { return origin(outer.children[side],key,0); };
                const auto predicate = rewrite_columns(*outer.predicate,resolve,budget);
                const ResolveColumn early_refs = [&](uint32_t side,uint32_t key) -> Expression {
                    if (side == 1) return attribute(1,field(c,key));
                    const auto &f = field(left.id,key);
                    const auto &e = left.expressions.at(&f-left.schema.data());
                    if (e->relation_id != 0) throw std::length_error("LEFT reassociation references nullable side");
                    const auto &source = field(a,e->column_id);
                    if (f.type != source.type || f.nullable != source.nullable) throw std::length_error("LEFT reassociation preserved metadata");
                    return attribute(0,source);
                };
                const auto early_predicate = rewrite_columns(predicate,early_refs,budget);
                if (!equi_join_keys(early_predicate)) continue;
                if (node(g,a).schema.size()+node(g,c).schema.size() > 10000 || left.schema.size()+node(g,c).schema.size() > 10000) continue;
                LocalPlanNode early; early.kind = LocalNodeKind::InnerJoin;
                for (const auto &n : g.nodes) {
                    if (n.id == UINT32_MAX) throw std::length_error("LEFT reassociation node budget");
                    early.id = std::max(early.id,n.id+1);
                }
                early.children = {a,c}; early.predicate = early_predicate;
                std::map<std::pair<uint32_t,uint32_t>,ColumnField> carried;
                for (uint32_t side = 0; side < 2; ++side) for (const auto &f : node(g,side ? c : a).schema) {
                    auto out = f; out.id = early.schema.size()+1;
                    out.name = "__left_reassoc_"+std::to_string(outer.id)+"_"+std::to_string(side)+"_"+std::to_string(f.id);
                    carried.emplace(std::make_pair(side,f.id),out);
                    early.schema.push_back(out); early.expressions.push_back(attribute(side,f));
                }
                auto revised = left; revised.children = {early.id,b}; revised.expressions.clear();
                const ResolveColumn left_refs = [&](uint32_t side,uint32_t key) {
                    return side ? attribute(1,field(b,key)) : attribute(0,carried.at({0,key}));
                };
                revised.predicate = rewrite_columns(*left.predicate,left_refs,budget);
                for (const auto &e : left.expressions) {
                    // RHS output columns already carry the LEFT Join's null
                    // extension; only remap the preserved side's coordinates.
                    revised.expressions.push_back(e->relation_id ? e : attribute(0,carried.at({0,e->column_id})));
                }
                uint64_t next_field = 1;
                for (const auto &f : revised.schema) next_field = std::max(next_field,uint64_t(f.id)+1);
                std::map<uint32_t,ColumnField> c_fields;
                for (const auto &f : node(g,c).schema) {
                    if (next_field > UINT32_MAX) throw std::length_error("LEFT reassociation field budget");
                    auto out = f; out.id = uint32_t(next_field++); out.name = carried.at({1,f.id}).name;
                    c_fields.emplace(f.id,out); revised.schema.push_back(out);
                    revised.expressions.push_back(attribute(0,carried.at({1,f.id})));
                }
                LocalPlanNode output; output.id = outer.id; output.kind = LocalNodeKind::Project;
                output.children = {left.id}; output.schema = outer.schema;
                const ResolveColumn final_refs = [&](uint32_t side,uint32_t key) {
                    return attribute(0,side ? c_fields.at(key) : field(left.id,key));
                };
                for (const auto &e : outer.expressions) output.expressions.push_back(rewrite_columns(rewrite_columns(e,resolve,budget),final_refs,budget));
                auto candidate = result.plan; auto &updated = candidate.graph->operators;
                node(updated,left.id) = std::move(revised); node(updated,outer.id) = std::move(output);
                for (auto id : projections) erase_node(updated,id);
                updated.nodes.push_back(std::move(early));
                if (!validate_rewrite(candidate)) continue;
                const auto root = outer.id, changed = left.id;
                result.plan = std::move(candidate); retire_aliases(result,changed);
                for (auto id : projections) retire_aliases(result,id);
                result.changes.push_back({anti ? "reassociate_left_anti_join" : "reassociate_left_join",root,root,0});
                return true;
            } catch (const std::length_error &) { /* Retain the original evaluation boundary. */ }
        }
    }
    return false;
}

bool reassociate_join(RelationalOptimization &result) {
    if (reassociate_left_join(result)) return true;
    auto &g = result.plan.graph->operators; const auto uses = consumers(result.plan);
    for (const auto &outer : g.nodes) {
        if (outer.kind != LocalNodeKind::InnerJoin || uses.at(outer.id).size() != 1) continue;
        for (uint32_t nested = 0; nested < 2; ++nested) {
            std::vector<uint32_t> retired;
            auto inner_id = outer.children[nested];
            while (direct_project(node(g, inner_id)) && uses.at(inner_id).size() == 1 && retired.size() < 64) {
                retired.push_back(inner_id); inner_id = node(g, inner_id).children[0];
            }
            const auto &inner = node(g, inner_id);
            if (inner.kind != LocalNodeKind::InnerJoin || equi_join_keys(*inner.predicate) ||
                uses.at(inner_id).size() != 1 ||
                !std::all_of(inner.expressions.begin(), inner.expressions.end(), [](const auto &e) { return e->kind == ExpressionKind::Column; })) continue;
            const std::array<uint32_t, 3> roots{{inner.children[0], inner.children[1], outer.children[1 - nested]}};
            size_t budget = 100000; bool safe = true; std::set<uint32_t> seen;
            std::function<void(uint32_t, unsigned)> check = [&](uint32_t id, unsigned depth) {
                if (!safe || depth >= 64 || !budget || uses.at(id).size() != 1) { safe = false; return; }
                if (!seen.insert(id).second) return;
                --budget; const auto &n = node(g, id);
                if (n.kind != LocalNodeKind::Input && n.kind != LocalNodeKind::Project &&
                    n.kind != LocalNodeKind::Filter && n.kind != LocalNodeKind::InnerJoin) { safe = false; return; }
                if (n.kind == LocalNodeKind::InnerJoin && !equi_join_keys(*n.predicate)) { safe = false; return; }
                if (n.predicate && !movable(*n.predicate, budget)) { safe = false; return; }
                for (const auto &e : n.expressions) if (!movable(e, budget)) { safe = false; return; }
                for (auto child : n.children) check(child, depth + 1);
            };
            for (auto root : roots) check(root, 0);
            if (!safe || !movable(*inner.predicate, budget) || !movable(*outer.predicate, budget)) continue;
            for (const auto &e : outer.expressions) if (!movable(e, budget)) safe = false;
            if (!safe) continue;
            try {
                // Normalize references to the three unchanged boundary outputs.
                // Numeric field IDs are local to each output, never global IDs.
                std::function<Expression(uint32_t, uint32_t, unsigned)> origin = [&](uint32_t id, uint32_t field, unsigned depth) -> Expression {
                    if (!budget || depth >= 64) throw std::length_error("reassociation attribute budget");
                    --budget; const auto &n = node(g, id);
                    const auto f = std::find_if(n.schema.begin(), n.schema.end(), [&](const auto &v) { return v.id == field; });
                    if (f == n.schema.end()) throw std::logic_error("reassociation missing field");
                    for (uint32_t side = 0; side < 3; ++side) if (roots[side] == id) return attribute(side, *f);
                    const auto &e = n.expressions.at(std::distance(n.schema.begin(), f));
                    auto value = origin(n.children.at(e->relation_id), e->column_id, depth + 1);
                    if (value->type != f->type || value->nullable != f->nullable)
                        throw std::length_error("reassociation projection metadata");
                    return value;
                };
                const ResolveColumn from_outer = [&](uint32_t side, uint32_t field) { return origin(outer.children.at(side), field, 0); };
                const ResolveColumn from_inner = [&](uint32_t side, uint32_t field) { return origin(inner.children.at(side), field, 0); };
                const auto theta = rewrite_columns(*inner.predicate, from_inner, budget);
                std::vector<Expression> terms, outputs;
                conjuncts(rewrite_columns(*outer.predicate, from_outer, budget), terms);
                for (const auto &e : outer.expressions) outputs.push_back(rewrite_columns(e, from_outer, budget));
                for (uint32_t first_side = 0; first_side < 2; ++first_side) {
                    const auto other = 1 - first_side;
                    std::vector<Expression> early, late{theta};
                    for (const auto &term : terms) {
                        std::set<std::pair<uint32_t, uint32_t>> refs; columns(term, refs);
                        bool first = false, rest = false, excluded = false;
                        for (const auto &ref : refs) { first |= ref.first == first_side; rest |= ref.first == 2; excluded |= ref.first == other; }
                        (first && rest && !excluded ? early : late).push_back(term);
                    }
                    if (early.empty()) continue;
                    const ResolveColumn early_refs = [&](uint32_t side, uint32_t field) {
                        const auto &schema = node(g, roots[side]).schema;
                        const auto f = std::find_if(schema.begin(), schema.end(), [&](const auto &v) { return v.id == field; });
                        return attribute(side == first_side ? 0 : 1, *f);
                    };
                    const auto first_predicate = rewrite_columns(conjunction(early), early_refs, budget);
                    if (!equi_join_keys(first_predicate)) continue;
                    std::set<std::pair<uint32_t, uint32_t>> needed;
                    for (const auto &term : late) columns(term, needed);
                    for (const auto &e : outputs) columns(e, needed);
                    const auto width = std::count_if(needed.begin(), needed.end(),
                        [&](const auto &ref) { return ref.first != other; });
                    if (!width || width > 10000) continue;
                    LocalPlanNode first; first.kind = LocalNodeKind::InnerJoin;
                    for (const auto &n : g.nodes) {
                        if (n.id == UINT32_MAX) throw std::length_error("reassociation node identity exhausted");
                        first.id = std::max(first.id, n.id + 1);
                    }
                    first.children = {roots[first_side], roots[2]}; first.predicate = first_predicate;
                    std::map<std::pair<uint32_t, uint32_t>, ColumnField> carried;
                    for (auto side : {first_side, 2u}) for (const auto &f : node(g, roots[side]).schema) {
                        if (!needed.count({side, f.id})) continue;
                        auto out = f; out.id = first.schema.size() + 1;
                        out.name = "__reassoc_" + std::to_string(outer.id) + "_" + std::to_string(side) + "_" + std::to_string(f.id);
                        carried.emplace(std::make_pair(side, f.id), out); first.schema.push_back(out);
                        first.expressions.push_back(attribute(side == first_side ? 0 : 1, f));
                    }
                    const ResolveColumn final_refs = [&](uint32_t side, uint32_t field) {
                        if (side != other) return attribute(0, carried.at({side, field}));
                        const auto &schema = node(g, roots[side]).schema;
                        const auto f = std::find_if(schema.begin(), schema.end(), [&](const auto &v) { return v.id == field; });
                        return attribute(1, *f);
                    };
                    auto second = outer; second.children = {first.id, roots[other]}; second.expressions.clear();
                    second.predicate = rewrite_columns(conjunction(late), final_refs, budget);
                    if (!equi_join_keys(*second.predicate)) continue;
                    for (const auto &e : outputs) second.expressions.push_back(rewrite_columns(e, final_refs, budget));
                    auto candidate = result.plan; auto &updated = candidate.graph->operators;
                    node(updated, outer.id) = std::move(second);
                    erase_node(updated, inner.id);
                    for (auto id : retired) erase_node(updated, id);
                    updated.nodes.push_back(std::move(first));
                    validate_bound_plan(candidate);
                    const auto outer_id = outer.id, removed_id = inner.id;
                    result.plan = std::move(candidate);
                    retire_aliases(result, removed_id);
                    for (auto id : retired) retire_aliases(result, id);
                    // Exactly one unsupported Join is removed; no alternate
                    // orientation is generated for an already supported Join.
                    result.changes.push_back({"reassociate_inner_join", outer_id, outer_id, 0});
                    return true;
                }
            } catch (const std::length_error &) { /* Preserve the original graph when proof is unavailable. */ }
        }
    }
    return false;
}

// Prepare expression keys for the existing field-based Hash Exchange. This
// rule never moves fallible predicates before a Join or through a child bound.
bool project_join_keys(RelationalOptimization &result, std::set<uint32_t> &reserved) {
    auto &g=result.plan.graph->operators;
    for(const auto &n:g.nodes)reserved.insert(n.id);
    for(const auto &join:g.nodes){
        const bool keyed_join=join.kind==LocalNodeKind::InnerJoin || join.kind==LocalNodeKind::LeftJoin ||
            join.kind==LocalNodeKind::RightJoin || join.kind==LocalNodeKind::FullJoin ||
            join.kind==LocalNodeKind::LeftSemiJoin || join.kind==LocalNodeKind::LeftAntiJoin || join.kind==LocalNodeKind::RightAntiJoin;
        if(!keyed_join || !join.predicate ||
            expression_requires_acceptance(*join.predicate))continue;
        std::vector<Expression> parts;conjuncts(*join.predicate,parts);
        for(size_t part=0;part<parts.size();++part){
            try {
            auto comparison=parts[part];bool null_safe=false;
            if(comparison->kind==ExpressionKind::Scalar && comparison->name=="not" && comparison->children.size()==1 &&
                comparison->children[0]->kind==ExpressionKind::Scalar && comparison->children[0]->name=="distinct_from"){
                comparison=comparison->children[0];null_safe=true;
            }
            if(!null_safe && !(comparison->kind==ExpressionKind::Compare && comparison->name=="="))continue;
            if(comparison->children.size()!=2 || comparison->children[0]->type!=comparison->children[1]->type)continue;
            std::array<Expression,2> keys;bool eligible=true;
            for(const auto &key:comparison->children){
                std::set<std::pair<uint32_t,uint32_t>> refs;columns(key,refs);
                if(refs.empty()){eligible=false;break;}
                const auto side=refs.begin()->first;
                if(side>1 || keys[side] || std::any_of(refs.begin(),refs.end(),[&](const auto &r){return r.first!=side;})) {eligible=false;break;}
                keys[side]=key;
            }
            if(!eligible || !keys[0] || !keys[1])continue;
            const size_t count=(keys[0]->kind!=ExpressionKind::Column)+(keys[1]->kind!=ExpressionKind::Column);
            if(!count || g.nodes.size()+count>10000 || uint64_t(*reserved.rbegin())+count>UINT32_MAX)continue;
            auto updated=join;std::vector<LocalPlanNode> projects;auto next=uint64_t(*reserved.rbegin())+1;
            size_t budget=100000;
            for(uint32_t side=0;side<2;++side){
                if(keys[side]->kind==ExpressionKind::Column)continue;
                const auto &child=node(g,join.children[side]);
                if(child.schema.size()>=10000){eligible=false;break;}
                LocalPlanNode project;project.id=uint32_t(next++);project.kind=LocalNodeKind::Project;
                project.children={child.id};project.schema=child.schema;
                std::set<uint32_t> fields;std::set<std::string> names;
                for(const auto &f:child.schema){fields.insert(f.id);names.insert(f.name);project.expressions.push_back(attribute(0,f));}
                uint32_t field=1;while(fields.count(field))++field;
                auto name="__join_key_"+std::to_string(join.id)+"_"+std::to_string(side);
                while(names.count(name))name+='_';
                auto expression=rewrite_columns(keys[side],[&](uint32_t input,uint32_t id){
                    if(input!=side)throw std::length_error("computed Join key crosses inputs");
                    const auto found=std::find_if(child.schema.begin(),child.schema.end(),[&](const auto &f){return f.id==id;});
                    if(found==child.schema.end())throw std::invalid_argument("computed Join key field missing");
                    return attribute(0,*found);
                },budget);
                ColumnField hidden{field,name,keys[side]->type,keys[side]->nullable};
                project.schema.push_back(hidden);project.expressions.push_back(std::move(expression));
                keys[side]=attribute(side,hidden);updated.children[side]=project.id;projects.push_back(std::move(project));
            }
            if(!eligible)continue;
            parts[part]=null_safe?scalar_expression("not",{scalar_expression("distinct_from",{keys[0],keys[1]})}):comparison_expression("=",keys[0],keys[1]);
            updated.predicate=conjunction(parts);const auto id=join.id;
            node(g,id)=std::move(updated);
            for(auto &project:projects){reserved.insert(project.id);g.nodes.push_back(std::move(project));}
            result.changes.push_back({"project_join_keys",id,id,0});return true;
            } catch(const std::length_error &) { /* Retain the existing Join when proof exceeds its budget. */ }
        }
    }
    return false;
}

}
namespace {
// A single built-in descriptor owns the configuration name, phase, execution
// position and callback. Physical selection switches have no rewrite callback.
enum class RulePhase { Normalize, Rewrite, Cost, Selection };
using RuleApply = bool (*)(RelationalOptimization &, std::set<uint32_t> &, const TableCatalog *);
struct RuleDescriptor {
    const char *name;
    bool RelationalOptimizerOptions::*enabled;
    RulePhase phase;
    uint32_t position;
    RuleApply apply;
};
template<bool (*Apply)(RelationalOptimization &)>
bool simple_rule(RelationalOptimization &result, std::set<uint32_t> &, const TableCatalog *) { return Apply(result); }
template<bool (*Apply)(RelationalOptimization &, std::set<uint32_t> &)>
bool reserved_rule(RelationalOptimization &result, std::set<uint32_t> &reserved, const TableCatalog *) { return Apply(result,reserved); }
bool heuristic_order(RelationalOptimization &result, std::set<uint32_t> &reserved, const TableCatalog *) { return reorder_inner_joins(result,reserved); }
const RuleDescriptor logical_rules[] = {
    {"redundant-sort",&RelationalOptimizerOptions::remove_redundant_sort,RulePhase::Rewrite,0,simple_rule<remove_redundant_sort>},
    {"cost-based-reorder",&RelationalOptimizerOptions::cost_based_reorder,RulePhase::Cost,0,reorder_inner_joins},
    {"cost-based-join",&RelationalOptimizerOptions::cost_based_join,RulePhase::Selection,0,nullptr},
    {"combine-filters",&RelationalOptimizerOptions::combine_filters,RulePhase::Rewrite,3,simple_rule<combine_filters>},
    {"push-join-predicates",&RelationalOptimizerOptions::push_join_predicates,RulePhase::Rewrite,6,reserved_rule<push_join_predicates>},
    {"prune-columns",&RelationalOptimizerOptions::prune_columns,RulePhase::Rewrite,9,reserved_rule<prune_columns>},
    {"reorder-inner-joins",&RelationalOptimizerOptions::reorder_inner_joins,RulePhase::Rewrite,8,heuristic_order},
    {"remove-identity-project",&RelationalOptimizerOptions::remove_identity_project,RulePhase::Rewrite,1,simple_rule<remove_identity>},
    {"collapse-project",&RelationalOptimizerOptions::collapse_project,RulePhase::Rewrite,2,simple_rule<collapse_project>},
    {"push-filter",&RelationalOptimizerOptions::push_filter,RulePhase::Rewrite,4,simple_rule<push_filter>},
    {"prune-project",&RelationalOptimizerOptions::prune_project,RulePhase::Rewrite,5,simple_rule<prune_project>},
    {"reassociate-join",&RelationalOptimizerOptions::reassociate_join,RulePhase::Rewrite,7,simple_rule<reassociate_join>},
    {"project-join-keys",&RelationalOptimizerOptions::project_join_keys,RulePhase::Rewrite,10,reserved_rule<project_join_keys>},
    {"top-k",&RelationalOptimizerOptions::top_k,RulePhase::Selection,0,nullptr},
    {"range-sort",&RelationalOptimizerOptions::range_sort,RulePhase::Selection,0,nullptr},
    {"projection-normalization",&RelationalOptimizerOptions::projection_normalization,RulePhase::Normalize,0,simple_rule<normalize_projection>}};
void validate_rewrite_contract(const BoundPlan &original, const BoundGraphView &before, const BoundPlan &candidate) {
    if(original.format_version!=candidate.format_version || original.semantic_version!=candidate.semantic_version ||
        !candidate.graph || before.graph().operators.version!=candidate.graph->operators.version ||
        before.graph().shared_roots!=candidate.graph->shared_roots)
        throw std::logic_error("optimizer changed version/shared-root contract");
    const BoundGraphView after(candidate);
    if(before.node(before.result()).schema!=after.node(after.result()).schema)
        throw std::logic_error("optimizer changed public result Schema");
    const auto &left=before.graph().sources,&right=after.graph().sources;
    if(left.size()!=right.size()) throw std::logic_error("optimizer changed fixed sources");
    for(size_t i=0;i<left.size();++i) {
        const auto &a=left[i],&b=right[i];const auto &x=a.definition,&y=b.definition;
        if(a.id!=b.id || a.table!=b.table || a.alias!=b.alias || x.schema!=y.schema || x.files!=y.files ||
            x.object_uris!=y.object_uris || x.empty_source!=y.empty_source || bool(x.snapshot)!=bool(y.snapshot))
            throw std::logic_error("optimizer changed fixed sources");
        if(x.snapshot && (x.snapshot->table_id!=y.snapshot->table_id || x.snapshot->catalog_revision!=y.snapshot->catalog_revision ||
            x.snapshot->metadata_uri!=y.snapshot->metadata_uri || x.snapshot->snapshot_id!=y.snapshot->snapshot_id))
            throw std::logic_error("optimizer changed fixed source snapshot");
    }
}
const std::pair<const char *, bool PhysicalOptimizationOptions::*> physical_rules[] = {
    {"hash-satisfaction",&PhysicalOptimizationOptions::hash_satisfaction},{"single-satisfaction",&PhysicalOptimizationOptions::single_satisfaction},
    {"semi-hash-propagation",&PhysicalOptimizationOptions::semi_hash_propagation},
    {"aggregate-hash-propagation",&PhysicalOptimizationOptions::aggregate_hash_propagation},
    {"exchange-reuse",&PhysicalOptimizationOptions::exchange_reuse},{"aggregate-exchange-reuse",&PhysicalOptimizationOptions::aggregate_exchange_reuse},
    {"bucket-reuse",&PhysicalOptimizationOptions::bucket_reuse},{"source-packing-reuse",&PhysicalOptimizationOptions::source_packing_reuse},
    {"composite-hash-satisfaction",&PhysicalOptimizationOptions::composite_hash_satisfaction},
    {"auto-mapjoin",&PhysicalOptimizationOptions::auto_map_join}};
}
std::vector<std::pair<std::string,bool>> optimizer_rule_settings(const RelationalOptimizerOptions &options) {
    std::vector<std::pair<std::string,bool>> result;
    for(const auto &rule:logical_rules)result.emplace_back(rule.name,options.*(rule.enabled));
    for(const auto &rule:physical_rules)result.emplace_back(rule.first,options.physical.*(rule.second));
    return result;
}
void set_optimizer_rule(RelationalOptimizerOptions &options,const std::string &name,bool enabled) {
    for(const auto &rule:logical_rules)if(name==rule.name){options.*(rule.enabled)=enabled;return;}
    for(const auto &rule:physical_rules)if(name==rule.first){options.physical.*(rule.second)=enabled;return;}
    throw std::invalid_argument("unknown optimizer rule: "+name);
}
const char *optimizer_stop_name(OptimizerStop stop) {
    switch(stop) {
    case OptimizerStop::Disabled:return "disabled";
    case OptimizerStop::MissingSources:return "missing-sources";
    case OptimizerStop::Converged:return "converged";
    case OptimizerStop::PassBudget:return "pass-budget";
    case OptimizerStop::ChangeBudget:return "change-budget";
    }
    throw std::logic_error("invalid optimizer stop");
}
std::string describe_optimizer_diagnostics(const OptimizerDiagnostics &diagnostics) {
    std::ostringstream out;
    out<<"optimizer_execution=v1 input_root="<<diagnostics.input_root<<" output_root="<<diagnostics.output_root;
    for(const auto &phase:diagnostics.phases) {
        uint32_t calls=0;for(const auto &rule:phase.rules)calls+=rule.calls;
        out<<" phase="<<phase.phase<<"{stop="<<optimizer_stop_name(phase.stop)<<",passes="<<phase.passes
            <<",calls="<<calls<<",changes="<<phase.changes<<"}";
    }
    out<<" events="<<diagnostics.events.size()<<" omitted_events="<<diagnostics.omitted_events;
    return out.str();
}
void validate_relational_rewrite(const BoundPlan &before, const BoundPlan &after) {
    validate_rewrite_contract(before,BoundGraphView(before),after);
}
RelationalOptimization optimize_bound_graph(const BoundPlan &plan, RelationalOptimizerOptions options,const TableCatalog *sources) {
    const BoundGraphView before(plan);
    if (!options.max_passes || options.max_passes > 64 || !options.max_changes || options.max_changes > 10000 || options.max_diagnostic_events>10000)
        throw std::invalid_argument("invalid relational optimizer limits");
    RelationalOptimization result;result.plan=plan;result.cost_diagnostics.limit=options.max_diagnostic_events;
    auto &diagnostics=result.diagnostics;diagnostics.input_root=diagnostics.output_root=before.result();
    std::set<uint32_t> reserved;for(const auto &n:plan.graph->operators.nodes)reserved.insert(n.id);
    const auto phase_rules=[](RulePhase phase) {
        std::vector<const RuleDescriptor *> rules;
        for(const auto &rule:logical_rules) if(rule.phase==phase)rules.push_back(&rule);
        std::sort(rules.begin(),rules.end(),[](const auto *a,const auto *b){return a->position<b->position;});
        return rules;
    };
    const auto run_phase=[&](RulePhase kind,const char *name) {
        const auto rules=phase_rules(kind);OptimizerPhaseDiagnostic phase;phase.phase=name;
        bool enabled=false;
        for(const auto *rule:rules) {
            const bool active=options.enabled && options.*(rule->enabled);
            enabled|=active;phase.rules.push_back({rule->name,active});
        }
        const auto begin=result.changes.size();
        if(!enabled) {diagnostics.phases.push_back(std::move(phase));return;}
        if(kind==RulePhase::Cost && !sources) {phase.stop=OptimizerStop::MissingSources;diagnostics.phases.push_back(std::move(phase));return;}
        if(begin>=options.max_changes) {phase.stop=OptimizerStop::ChangeBudget;diagnostics.phases.push_back(std::move(phase));return;}
        // Normalization retains its existing change-only budget. Main and CBO
        // retain independent max_passes and share the global change budget.
        const auto max_passes=kind==RulePhase::Normalize?options.max_changes:options.max_passes;
        for(uint32_t pass=1;pass<=max_passes;++pass) {
            phase.passes=pass;bool changed=false;
            for(size_t i=0;i<rules.size();++i) {
                auto &metric=phase.rules[i];if(!metric.enabled)continue;
                if(result.changes.size()>=options.max_changes)break;
                for(const auto &n:result.plan.graph->operators.nodes)reserved.insert(n.id);
                const auto previous=result.changes.size();const auto cost_begin=result.cost_diagnostics.decisions.size();++metric.calls;
                const bool applied=rules[i]->apply(result,reserved,sources);
                for(size_t c=cost_begin;c<result.cost_diagnostics.decisions.size();++c)result.cost_diagnostics.decisions[c].pass=pass;
                const auto count=result.changes.size()-previous;
                if(count>options.max_changes || applied!=(count>0) || result.changes.size()>options.max_changes)
                    throw std::logic_error("optimizer rule violated rewrite accounting");
                if(applied) validate_rewrite_contract(plan,before,result.plan);
                metric.changed_calls+=applied;metric.changes+=uint32_t(count);changed|=applied;
                if(diagnostics.events.size()<options.max_diagnostic_events)
                    diagnostics.events.push_back({name,metric.rule,pass,uint32_t(previous),uint32_t(result.changes.size()),applied});
                else ++diagnostics.omitted_events;
            }
            if(result.changes.size()>=options.max_changes) {phase.stop=OptimizerStop::ChangeBudget;break;}
            if(!changed) {phase.stop=OptimizerStop::Converged;break;}
            phase.stop=OptimizerStop::PassBudget;
        }
        phase.changes=uint32_t(result.changes.size()-begin);
        if(kind==RulePhase::Rewrite)result.passes=phase.passes;
        result.limit_reached|=phase.stop==OptimizerStop::ChangeBudget || phase.stop==OptimizerStop::PassBudget;
        diagnostics.phases.push_back(std::move(phase));
    };
    run_phase(RulePhase::Normalize,"normalization");
    run_phase(RulePhase::Rewrite,"relational");
    run_phase(RulePhase::Cost,"cost-reorder");
    validate_rewrite_contract(plan,before,result.plan);
    diagnostics.output_root=BoundGraphView(result.plan).result();
    return result;
}
} // namespace cspark
