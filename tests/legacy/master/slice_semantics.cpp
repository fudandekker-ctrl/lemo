#include "../../legacy_planning_api.hpp"
#include "slice_semantics.hpp"
#include "series_semantics.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
namespace cspark {
namespace {
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(std::string("slice semantics: ")+message);}
Expression column(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
bool query_marker(const Expression &e){return e->kind==ExpressionKind::Scalar && (e->name=="__cspark_bound_subquery" || e->name=="__cspark_bound_exists" || e->name=="__cspark_bound_mark" || e->name=="__cspark_bound_mark_true");}
void prune(BoundPlan &plan){
    auto &g=*plan.graph;auto &graph=g.operators;std::map<uint32_t,const LocalPlanNode *> nodes;for(const auto &n:graph.nodes)nodes.emplace(n.id,&n);
    std::map<uint32_t,uint32_t> roots;for(const auto &q:g.subqueries)roots.emplace(q.id,q.root);
    std::set<uint32_t> seen,consumed;
    std::function<void(uint32_t)> walk;
    std::function<void(const Expression &)> expression=[&](const Expression &e){if(query_marker(e)){const auto q=uint32_t(e->children[1]->integer);require(roots.count(q),"scope identity");if(consumed.insert(q).second)walk(roots.at(q));}for(const auto &child:e->children)expression(child);};
    walk=[&](uint32_t id){if(!seen.insert(id).second)return;auto n=*nodes.at(id);visit_bound_expressions(n,[&](Expression &e){expression(e);});
        for(const auto &s:g.slices)if(s.node==id){if(s.limit)expression(*s.limit);if(s.offset)expression(*s.offset);}
        for(const auto &s:g.project_sets)if(s.node==id){expression(s.start);expression(s.end);expression(s.step);}
        for(const auto &f:g.aggregate_filters)if(f.node==id)expression(f.predicate);
        for(const auto &f:g.aggregate_passthroughs)if(f.node==id)expression(f.expression);
        for(auto child:n.children)walk(child);
    };walk(graph.outputs[0].node);
    auto drop_owner=[&](auto &values){values.erase(std::remove_if(values.begin(),values.end(),[&](const auto &v){return !seen.count(v.node);}),values.end());};
    drop_owner(g.slices);drop_owner(g.project_sets);drop_owner(g.aggregate_filters);drop_owner(g.aggregate_passthroughs);drop_owner(g.empty_aggregates);drop_owner(g.aggregate_demands);drop_owner(g.uniques);drop_owner(g.blocking_demands);
    g.subqueries.erase(std::remove_if(g.subqueries.begin(),g.subqueries.end(),[&](const auto &q){return !consumed.count(q.id);}),g.subqueries.end());
    graph.outputs.resize(1);for(const auto &q:g.subqueries)graph.outputs.push_back({q.id,q.root,false});
    g.shared_roots.erase(std::remove_if(g.shared_roots.begin(),g.shared_roots.end(),[&](auto root){return !seen.count(root);}),g.shared_roots.end());
    g.shared_scopes.erase(std::remove_if(g.shared_scopes.begin(),g.shared_scopes.end(),[&](const auto &v){return !seen.count(v.root);}),g.shared_scopes.end());
    graph.nodes.erase(std::remove_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return !seen.count(n.id);}),graph.nodes.end());
    std::set<uint32_t> ports;for(const auto &n:graph.nodes)if(n.kind==LocalNodeKind::Input)ports.insert(n.input_port);
    graph.inputs.erase(std::remove_if(graph.inputs.begin(),graph.inputs.end(),[&](const auto &p){return !ports.count(p.id);}),graph.inputs.end());
    g.sources.erase(std::remove_if(g.sources.begin(),g.sources.end(),[&](const auto &s){return !ports.count(s.id);}),g.sources.end());
}
}
BoundPlan lower_bound_slice_semantics(const BoundPlan &plan){
    if(!plan.graph || plan.format_version!=7 || plan.graph->slices.empty())return plan;
    auto result=plan;auto &g=*result.graph;auto &graph=g.operators;uint64_t next=1,field=1;
    for(const auto &n:graph.nodes){next=std::max(next,uint64_t(n.id)+1);for(const auto &f:n.schema)field=std::max(field,uint64_t(f.id)+1);}
    auto at=[&](uint32_t id)->const LocalPlanNode &{auto n=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==id;});require(n!=graph.nodes.end(),"node identity");return *n;};
    auto append=[&](LocalPlanNode n){require(next<=UINT32_MAX && graph.nodes.size()<10000,"node budget");n.id=uint32_t(next++);graph.nodes.push_back(std::move(n));return graph.nodes.back().id;};
    auto fresh=[&](const char *name){require(field<=UINT32_MAX,"field budget");return ColumnField{uint32_t(field++),name,{},false};};
    std::set<uint32_t> captured,global_shared(g.shared_roots.begin(),g.shared_roots.end());for(const auto &s:g.shared_scopes)global_shared.erase(s.root);
    std::function<void(uint32_t)> scope=[&](uint32_t id){if(global_shared.count(id) || !captured.insert(id).second)return;for(auto child:at(id).children)scope(child);};
    for(const auto &q:g.subqueries)if(!q.parameters.empty())scope(q.root);
    std::vector<BoundSlice> retained;
    for(const auto &slice:g.slices){
        if(captured.count(slice.node)){retained.push_back(slice);continue;}
        auto owner=at(slice.node);require(owner.kind==LocalNodeKind::Limit && owner.children.size()==1,"owner");
        auto bound=[&](const std::optional<Expression> &value)->std::optional<int64_t>{
            if(!value)return {};
            Expression folded;try{folded=fold_bound_series_expression(*value);}catch(const std::invalid_argument &){throw PlanningCapabilityError("LIMIT/OFFSET requires an integer constant or external parameter");}
            if(folded->kind==ExpressionKind::Null)return {};
            require(folded->kind==ExpressionKind::Integer,"integer bound");return folded->integer;
        };
        // Preserve the former raw Limit admission boundary. Parameterized
        // scopes remain owned and retain their demand-sensitive runtime check.
        const auto offset=bound(slice.offset);const auto limit=offset && *offset<0?std::optional<int64_t>{}:bound(slice.limit);const int error=offset && *offset<0?2:limit && *limit<0?3:0;
        if(error)throw PlanningCapabilityError("negative LIMIT/OFFSET");
        if(!slice.with_ties || !limit || *limit==0){owner.limit=limit?std::optional<uint64_t>{uint64_t(*limit)}:std::optional<uint64_t>{};owner.offset=uint64_t(offset.value_or(0));}
        else{
            const auto input=at(owner.children[0]);require(!input.sort_keys.empty(),"WITH TIES requires preserved ordering");
            LocalPlanNode row;row.kind=LocalNodeKind::WindowRowNumber;row.children=owner.children;row.schema=input.schema;row.sort_keys=input.sort_keys;const auto number=fresh("__slice_row");row.schema.push_back(number);auto ranked=append(std::move(row));
            LocalPlanNode peer;peer.kind=LocalNodeKind::WindowRank;peer.children={ranked};peer.schema=at(ranked).schema;peer.sort_keys=input.sort_keys;const auto rank=fresh("__slice_peer");peer.schema.push_back(rank);ranked=append(std::move(peer));
            LocalPlanNode filter;filter.kind=LocalNodeKind::Filter;filter.children={ranked};filter.schema=at(ranked).schema;
            const auto end=decimal_expression(std::to_string(uint64_t(offset.value_or(0))+uint64_t(*limit))+".0");
            filter.predicate=boolean_expression(ExpressionKind::And,{comparison_expression(">",column(number),integer_expression(offset.value_or(0))),comparison_expression("<=",cast_expression(column(rank),{TypeKind::Decimal,38,0}),end)});
            const auto filtered=append(std::move(filter));owner.kind=LocalNodeKind::Project;owner.children={filtered};owner.limit.reset();owner.offset=0;owner.expressions.clear();for(const auto &f:owner.schema)owner.expressions.push_back(column(f));
            graph.version=std::max<uint32_t>(graph.version,11);
        }
        auto found=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==slice.node;});*found=std::move(owner);
    }
    g.slices=std::move(retained);prune(result);validate_bound_plan(result);return result;
}
}
