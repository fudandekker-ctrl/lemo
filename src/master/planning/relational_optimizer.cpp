#include "cspark/master/relational_optimizer.hpp"
#include <algorithm>
#include <array>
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
bool reassociate_join(RelationalOptimization &result) {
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
const std::pair<const char *, bool RelationalOptimizerOptions::*> logical_rules[] = {
    {"remove-identity-project",&RelationalOptimizerOptions::remove_identity_project},
    {"collapse-project",&RelationalOptimizerOptions::collapse_project},
    {"push-filter",&RelationalOptimizerOptions::push_filter},{"prune-project",&RelationalOptimizerOptions::prune_project},
    {"reassociate-join",&RelationalOptimizerOptions::reassociate_join},{"project-join-keys",&RelationalOptimizerOptions::project_join_keys},
    {"top-k",&RelationalOptimizerOptions::top_k},{"range-sort",&RelationalOptimizerOptions::range_sort},
    {"projection-normalization",&RelationalOptimizerOptions::projection_normalization}};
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
    for(const auto &rule:logical_rules)result.emplace_back(rule.first,options.*(rule.second));
    for(const auto &rule:physical_rules)result.emplace_back(rule.first,options.physical.*(rule.second));
    return result;
}
void set_optimizer_rule(RelationalOptimizerOptions &options,const std::string &name,bool enabled) {
    for(const auto &rule:logical_rules)if(name==rule.first){options.*(rule.second)=enabled;return;}
    for(const auto &rule:physical_rules)if(name==rule.first){options.physical.*(rule.second)=enabled;return;}
    throw std::invalid_argument("unknown optimizer rule: "+name);
}
RelationalOptimization optimize_bound_graph(const BoundPlan &plan, RelationalOptimizerOptions options) {
    BoundGraphView before(plan);
    if (!options.max_passes || options.max_passes > 64 || !options.max_changes || options.max_changes > 10000)
        throw std::invalid_argument("invalid relational optimizer limits");
    RelationalOptimization result; result.plan = plan;
    if (!options.enabled) return result;
    std::set<uint32_t> reserved;for(const auto &n:plan.graph->operators.nodes)reserved.insert(n.id);
    struct Rule { bool (*apply)(RelationalOptimization &); bool RelationalOptimizerOptions::*enabled; };
    const Rule rules[] = {{remove_identity,&RelationalOptimizerOptions::remove_identity_project},
        {collapse_project,&RelationalOptimizerOptions::collapse_project},{push_filter,&RelationalOptimizerOptions::push_filter},
        {prune_project,&RelationalOptimizerOptions::prune_project},{reassociate_join,&RelationalOptimizerOptions::reassociate_join}};
    if(options.projection_normalization)
        while(result.changes.size()<options.max_changes && normalize_projection(result))validate_bound_plan(result.plan);
    const bool normalization_limit=options.projection_normalization && result.changes.size()==options.max_changes;
    bool changed = false;
    do {
        changed = false; ++result.passes;
        for (auto rule : rules) {
            if (result.changes.size() >= options.max_changes) break;
            if (options.*(rule.enabled) && rule.apply(result)) { validate_bound_plan(result.plan); changed = true; }
        }
        if(options.project_join_keys && result.changes.size()<options.max_changes && project_join_keys(result,reserved)){
            validate_bound_plan(result.plan);changed=true;
        }
    } while (changed && result.passes < options.max_passes && result.changes.size() < options.max_changes);
    result.limit_reached = normalization_limit || (changed && (result.passes == options.max_passes || result.changes.size() == options.max_changes));
    BoundGraphView after(result.plan);
    if (before.node(before.result()).schema != after.node(after.result()).schema)
        throw std::logic_error("optimizer changed public result Schema");
    return result;
}
} // namespace cspark
