#include "../../legacy_planning_api.hpp"
#include "subquery_consumer_lowering.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "cspark/master/planning_error.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <stdexcept>
namespace cspark {
BoundPlan lower_bound_subquery_consumers(const BoundPlan &plan){
    if(!plan.graph || plan.format_version!=7)return plan;
    auto result=plan;auto &graph=result.graph->operators;uint64_t next=1;
    for(const auto &n:graph.nodes)next=std::max(next,uint64_t(n.id)+1);
    std::function<bool(const Expression &)> pending=[&](const Expression &e){if(is_bound_marker(e) && (e->name=="__cspark_bound_subquery" || e->name=="__cspark_bound_exists" || e->name=="__cspark_bound_mark" || e->name=="__cspark_bound_mark_true"))return true;for(const auto &child:e->children)if(pending(child))return true;return false;};
    auto original=graph.nodes;
    std::function<bool(const Expression &)> deferred=[&](const Expression &e){
        if(is_bound_marker(e) || (e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error")))return true;
        for(const auto &child:e->children)if(deferred(child))return true;return false;
    };
    auto at=[&](uint32_t id)->const LocalPlanNode &{auto found=std::find_if(original.begin(),original.end(),[&](const auto &n){return n.id==id;});if(found==original.end())throw std::invalid_argument("grouped capture input identity");return *found;};
    std::function<bool(uint32_t,unsigned)> grouping_sets=[&](uint32_t id,unsigned depth){
        if(depth>=64)return false;const auto &node=at(id);if(node.kind==LocalNodeKind::GroupingSets)return true;
        if(node.children.size()!=1 || (node.kind!=LocalNodeKind::Project && node.kind!=LocalNodeKind::Filter && node.kind!=LocalNodeKind::Sort && node.kind!=LocalNodeKind::Limit))return false;
        return grouping_sets(node.children[0],depth+1);
    };
    std::function<bool(const Expression &,bool)> indirect=[&](const Expression &e,bool function){
        if(is_bound_marker(e) && e->name=="__cspark_bound_parameter")return function;
        // COALESCE can turn the grouping-set NULL marker into an ordinary
        // value. The current domain key proof does not preserve that tag.
        // Direct group results (including bound group casts) keep their key.
        const bool wrapped=function || e->kind==ExpressionKind::Coalesce;
        for(const auto &child:e->children)if(indirect(child,wrapped))return true;return false;
    };
    auto non_direct_producer=[&](uint32_t root){std::set<uint32_t> seen;std::function<bool(uint32_t)> walk=[&](uint32_t id){if(!seen.insert(id).second)return false;auto node=at(id);bool found=false;visit_bound_expressions(node,[&](Expression &e){found|=indirect(e,false);});for(const auto &slice:result.graph->slices)if(slice.node==id){if(slice.limit)found|=indirect(*slice.limit,false);if(slice.offset)found|=indirect(*slice.offset,false);}for(auto child:node.children)found|=walk(child);return found;};return walk(root);};
    for(const auto &node:original){
        if(node.children.size()==1 && grouping_sets(node.children[0],0)){
            auto check=node;visit_bound_expressions(check,[&](Expression &e){std::function<void(const Expression &)> walk=[&](const Expression &value){
                if(is_bound_marker(value) && (value->name=="__cspark_bound_subquery" || value->name=="__cspark_bound_exists" || value->name=="__cspark_bound_mark" || value->name=="__cspark_bound_mark_true")){
                    const auto id=uint32_t(value->children[1]->integer);auto query=std::find_if(result.graph->subqueries.begin(),result.graph->subqueries.end(),[&](const auto &q){return q.id==id;});
                    if(query!=result.graph->subqueries.end() && !query->parameters.empty() && non_direct_producer(query->root))throw PlanningCapabilityError("grouping-set correlated COALESCE capture requires preserved grouped binding");
                }
                for(const auto &child:value->children)walk(child);
            };walk(e);});
        }

        if(node.kind==LocalNodeKind::Values && node.children.empty() && std::any_of(node.expressions.begin(),node.expressions.end(),deferred)){
            if(next>UINT32_MAX || graph.nodes.size()>=10000)throw std::invalid_argument("subquery Values node budget");
            LocalPlanNode seed;seed.id=uint32_t(next++);seed.kind=LocalNodeKind::Values;seed.schema={{1,"__values_one",{},false}};seed.expressions={integer_expression(1)};
            const auto id=seed.id;graph.nodes.push_back(std::move(seed));
            auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==node.id;});owner->children={id};graph.version=std::max<uint32_t>(graph.version,57);continue;
        }
        if((node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin) && node.predicate){
            std::function<void(const Expression &)> check_on=[&](const Expression &e){
                if(pending(e) && is_bound_marker(e)){
                    const auto id=uint32_t(e->children[1]->integer);auto query=std::find_if(result.graph->subqueries.begin(),result.graph->subqueries.end(),[&](const auto &q){return q.id==id;});
                    if(query!=result.graph->subqueries.end() && !query->parameters.empty())throw PlanningCapabilityError("correlated subquery in outer Join ON requires demand-preserving ON semantics");
                }
                for(const auto &child:e->children)check_on(child);
            };check_on(*node.predicate);
        }
        const bool target_pending=std::any_of(node.expressions.begin(),node.expressions.end(),pending);
        const bool predicate_pending=node.predicate && pending(*node.predicate);
        if((node.kind!=LocalNodeKind::InnerJoin && node.kind!=LocalNodeKind::NestedLoopJoin) || (!target_pending && !predicate_pending))continue;
        LocalPlanNode join;join.kind=node.kind;join.children=node.children;join.predicate=node.predicate;
        std::vector<Expression> after_match;
        auto conjunction=[](const std::vector<Expression> &terms){return terms.size()==1?terms[0]:boolean_expression(ExpressionKind::And,terms);};
        if(predicate_pending){
            std::vector<Expression> before_match;
            std::function<void(const Expression &)> split=[&](const Expression &e){
                if(e->kind==ExpressionKind::And){for(const auto &child:e->children)split(child);return;}
                if(!pending(e) && !expression_requires_acceptance(e))before_match.push_back(e);else after_match.push_back(e);
            };split(*node.predicate);
            if(before_match.empty()){join.kind=LocalNodeKind::NestedLoopJoin;join.predicate.reset();graph.version=std::max<uint32_t>(graph.version,4);}
            else join.predicate=conjunction(before_match);
        }
        std::set<std::pair<uint32_t,uint32_t>> required;std::map<std::pair<uint32_t,uint32_t>,ColumnField> positions;
        std::function<void(const Expression &)> refs=[&](const Expression &e){if(e->kind==ExpressionKind::Column)required.emplace(e->relation_id,e->column_id);for(const auto &child:e->children)refs(child);};
        for(const auto &e:node.expressions)refs(e);for(const auto &e:after_match)refs(e);
        auto column=[](const ColumnField &f,uint32_t side){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});};
        for(uint32_t side=0;side<node.children.size();++side){const auto input=std::find_if(original.begin(),original.end(),[&](const auto &n){return n.id==node.children[side];});
            if(input==original.end())throw std::invalid_argument("subquery Join input identity");
            for(const auto &field:input->schema)if(required.count({side,field.id})){
                auto output=field;output.id=uint32_t(join.schema.size()+1);output.name="__join"+std::to_string(node.id)+"_f"+std::to_string(output.id);
                positions.emplace(std::make_pair(side,field.id),output);join.schema.push_back(output);join.expressions.push_back(column(field,side));
            }
        }
        if(join.schema.empty()){join.schema={{1,"__join_present",{},false}};join.expressions={integer_expression(1)};}
        if(next>UINT32_MAX || graph.nodes.size()>=10000)throw std::invalid_argument("subquery Join node budget");
        join.id=uint32_t(next++);const auto id=join.id;graph.nodes.push_back(std::move(join));
        auto project=node;project.kind=LocalNodeKind::Project;project.children={id};project.predicate.reset();
        std::function<Expression(const Expression &)> bind=[&](const Expression &e)->Expression{if(e->kind==ExpressionKind::Column)return column(positions.at({e->relation_id,e->column_id}),0);auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(bind(child));return std::make_shared<const BoundExpression>(std::move(value));};
        if(!after_match.empty()){
            if(next>UINT32_MAX || graph.nodes.size()>=10000)throw std::invalid_argument("subquery Join filter budget");
            LocalPlanNode filter;filter.id=uint32_t(next++);filter.kind=LocalNodeKind::Filter;filter.children={id};filter.schema=graph.nodes.back().schema;
            filter.predicate=bind(conjunction(after_match));project.children={filter.id};graph.nodes.push_back(std::move(filter));
        }
        for(auto &e:project.expressions)e=bind(e);
        auto owner=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &n){return n.id==node.id;});*owner=std::move(project);
    }
    validate_bound_plan(result);return result;
}
}
