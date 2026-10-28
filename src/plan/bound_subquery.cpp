#include "cspark/plan/bound_subquery.hpp"
#include <map>
#include <set>
#include <stdexcept>
#include <algorithm>

namespace cspark {
void validate_bound_subqueries(const BoundPlan &plan) {
    const auto require=[](bool ok,const char *message){
        if(!ok)throw std::invalid_argument(std::string("bound subquery: ")+message);
    };
    require(bool(plan.graph),"missing graph");const auto &g=*plan.graph;
    const bool full=plan.format_version==7;
    require(g.subqueries.empty() || plan.format_version>=6,"metadata requires v6");
    require(g.subqueries.size()<=128,"scope budget");
    require(g.operators.outputs.size()==1+g.subqueries.size(),"output dimensions");
    require(plan.format_version<6 || (g.operators.outputs[0].id==0 && g.operators.outputs[0].required),"main output");
    std::map<uint32_t,const LocalPlanNode *> nodes;
    for(const auto &node:g.operators.nodes)require(nodes.emplace(node.id,&node).second,"duplicate node");
    std::map<uint32_t,const BoundScalarSubquery *> scopes;
    for(size_t i=0;i<g.subqueries.size();++i){
        const auto &q=g.subqueries[i];
        require(q.id>0 && q.id<=10000 && scopes.emplace(q.id,&q).second,"duplicate/invalid scope");
        require((!q.parameters.empty() || full) && q.parameters.size()<=32,"parameter budget");
        require(full?unsigned(q.kind)<=unsigned(BoundSubqueryKind::TrueOnly):q.kind==BoundSubqueryKind::Scalar,"subquery kind");
        for(auto type:q.parameters)type_sql(type);
        const auto &output=g.operators.outputs[i+1];
        require(output.id==q.id && output.node==q.root && !output.required,"RHS output identity");
        require(nodes.count(q.root),"missing RHS root");
        const bool one_column=q.kind==BoundSubqueryKind::Scalar || q.kind==BoundSubqueryKind::Any || q.kind==BoundSubqueryKind::All;
        require(!one_column || nodes.at(q.root)->schema.size()==1,"RHS width");
    }
    const auto contains_marker=[&](const Expression &value){
        uint64_t entries=0;
        std::function<bool(const Expression &,unsigned)> visit=[&](const Expression &e,unsigned depth){
            require(e && depth<64 && ++entries<=100000,"legacy expanded expression budget");
            if(is_bound_marker(e))return true;
            for(const auto &child:e->children)if(visit(child,depth+1))return true;return false;
        };return visit(value,0);
    };
    if(!full)for(const auto &query:g.subqueries){
        // v6 is a published restricted semantic format. Its former lowering
        // enforced these admissions while rewriting; keep the admissions here
        // without retaining that relational rewrite or constraining v7.
        struct LegacyFields {std::map<uint32_t,Expression> fields;bool aggregate=false,equality=false;};
        std::function<Expression(const Expression &,const std::map<uint32_t,Expression> &)> replace=
            [&](const Expression &value,const std::map<uint32_t,Expression> &fields)->Expression {
                if(value->kind==ExpressionKind::Column){
                    require(!value->relation_id && fields.count(value->column_id),"legacy RHS field binding");return fields.at(value->column_id);
                }
                auto result=*value;result.children.clear();
                for(const auto &child:value->children)result.children.push_back(replace(child,fields));
                return std::make_shared<const BoundExpression>(std::move(result));
            };
        std::function<LegacyFields(uint32_t,unsigned)> admit=[&](uint32_t id,unsigned depth)->LegacyFields {
            require(depth<256 && nodes.count(id),"legacy RHS relation depth");const auto &node=*nodes.at(id);
            if(node.kind==LocalNodeKind::Input){
                LegacyFields result;for(const auto &field:node.schema)result.fields.emplace(field.id,
                    std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}}));return result;
            }
            require(node.children.size()==1 && (node.kind==LocalNodeKind::Project || node.kind==LocalNodeKind::Filter || is_bound_scalar_aggregate(node)),"legacy RHS requires pure unary relation");
            auto result=admit(node.children[0],depth+1);
            if(node.kind==LocalNodeKind::Aggregate){
                require(!result.aggregate,"legacy nested scalar aggregate");const auto &aggregate=node.aggregates[0];
                const auto argument=aggregate.kind==LocalAggregateKind::CountStar?integer_expression(1):replace(*aggregate.argument,result.fields);
                require(!contains_marker(argument) && !expression_requires_acceptance(argument),"legacy non-total aggregate input");
                result.aggregate=true;const bool count=aggregate.kind==LocalAggregateKind::CountStar || aggregate.kind==LocalAggregateKind::Count;
                result.fields={{node.schema[0].id,count?integer_expression(0):null_expression(node.schema[0].type)}};return result;
            }
            if(node.kind==LocalNodeKind::Project){
                std::map<uint32_t,Expression> fields;
                for(size_t i=0;i<node.expressions.size();++i){
                    require(!result.aggregate || node.expressions[i]->kind==ExpressionKind::Column,"legacy scalar aggregate output requires direct alias");
                    auto value=replace(node.expressions[i],result.fields);
                    require(!contains_marker(value) && !expression_requires_acceptance(value),"legacy non-total RHS projection");fields.emplace(node.schema[i].id,std::move(value));
                }
                result.fields=std::move(fields);return result;
            }
            require(!result.aggregate,"legacy post-aggregate filter");const auto predicate=replace(*node.predicate,result.fields);
            std::function<void(const Expression &)> filter=[&](const Expression &value){
                if(value->kind==ExpressionKind::And){for(const auto &child:value->children)filter(child);return;}
                if(!contains_marker(value)){require(!expression_requires_acceptance(value),"legacy non-total RHS filter");return;}
                require(value->kind==ExpressionKind::Compare && value->name=="=" && value->children.size()==2,"legacy correlation requires strict equality");
                const auto parameter=[](const Expression &e){return is_bound_marker(e) && e->name=="__cspark_bound_parameter";};
                auto left=value->children[0],right=value->children[1];
                if(parameter(left) && parameter(right))return;
                if(parameter(left))std::swap(left,right);
                require(parameter(right) && !contains_marker(left) && !expression_requires_acceptance(left),"legacy correlation operand");result.equality=true;
            };filter(predicate);return result;
        };
        require(admit(query.root,0).equality,"legacy scalar requires local equality binding");
    }
    std::set<uint32_t> shared(g.shared_roots.begin(),g.shared_roots.end());
    std::map<uint32_t,uint32_t> defining_scope;
    for(const auto &owner:g.shared_scopes)
        require(full && shared.count(owner.root) && scopes.count(owner.scope) && defining_scope.emplace(owner.root,owner.scope).second,"shared definition scope");
    std::map<uint32_t,const BoundProjectSet *> project_sets;
    for(const auto &set:g.project_sets)require(project_sets.emplace(set.node,&set).second,"duplicate ProjectSet owner");
    std::map<uint32_t,std::set<uint32_t>> referenced,dependencies;
    std::set<uint32_t> consumed;
    std::set<std::pair<uint32_t,uint32_t>> shared_uses;
    const auto scan=[&](uint32_t root,uint32_t initial_scope){
        std::set<std::pair<uint32_t,uint32_t>> seen;
        std::function<void(uint32_t,uint32_t,unsigned)> walk=[&](uint32_t id,uint32_t scope,unsigned graph_depth){
            require(graph_depth<256 && nodes.count(id),"missing/deep scope relation");
            if(shared.count(id)){
                const auto owner=defining_scope.count(id)?defining_scope.at(id):0;
                if(owner && owner!=scope)shared_uses.emplace(scope,owner);
                scope=owner;
            }
            if(!seen.emplace(id,scope).second)return;
            const auto &node=*nodes.at(id);
            if(!full && scope && !scopes.at(scope)->parameters.empty())
                require(node.kind==LocalNodeKind::Input || node.kind==LocalNodeKind::Project || node.kind==LocalNodeKind::Filter || is_bound_scalar_aggregate(node),"unsupported RHS relation");
            std::function<void(const Expression &,unsigned,uint32_t,bool)> expression;
            expression=[&](const Expression &value,unsigned depth,uint32_t mark_scope,bool series_output){
                require(value && depth<64,"missing/deep expression");
                if(!is_bound_marker(value)){
                    for(const auto &child:value->children)expression(child,depth+1,mark_scope,series_output);
                    return;
                }
                require(value->children.size()>=2 && value->children[0] && value->children[1] && value->children[0]->kind==ExpressionKind::Null &&
                    value->children[1]->kind==ExpressionKind::Integer && value->children[1]->type==DataType{} && value->children[1]->integer>0 && value->children[1]->integer<=10000,"marker identity");
                const auto identity=uint32_t(value->children[1]->integer);
                // The ordinary expression validator checks the scalar signature;
                // this validator assigns that signature to its lexical owner.
                const auto inferred=scalar_expression(value->name,value->children);
                require(inferred->type==value->type && inferred->nullable==value->nullable,"marker result type/nullability");
                if(value->name=="__cspark_bound_parameter"){
                    require(value->children.size()==2 && scope && identity<=scopes.at(scope)->parameters.size() && value->type==scopes.at(scope)->parameters[identity-1],"unbound parameter/type");
                    referenced[scope].insert(identity);return;
                }
                if(value->name=="__cspark_bound_series_value"){
                    require(full && series_output && project_sets.count(node.id) && value->children.size()==2,"unowned ProjectSet output");
                    const auto &field=project_sets.at(node.id)->output_field;
                    require(identity==field.id && value->type==field.type && !value->nullable,"ProjectSet output binding");return;
                }
                if(value->name=="__cspark_bound_mark_output"){
                    require(full && mark_scope && scopes.count(mark_scope) && value->children.size()==3,"Mark output outside test expression");
                    const auto &schema=nodes.at(scopes.at(mark_scope)->root)->schema;
                    const auto field=std::find_if(schema.begin(),schema.end(),[&](const auto &field){return field.id==identity;});
                    require(field!=schema.end() && value->type==field->type && value->nullable==field->nullable,"Mark output field binding");
                    const auto &nullable=value->children[2];
                    require(nullable && nullable->kind==ExpressionKind::BooleanLiteral && nullable->type==DataType{TypeKind::Boolean} && !nullable->nullable &&
                        nullable->integer==int64_t(field->nullable),"Mark output nullability binding");return;
                }
                require(scopes.count(identity),"dangling subquery");const auto &q=*scopes.at(identity);
                require(full || !scope,"unsupported nested correlation");
                if(!full && !q.parameters.empty())require(node.kind==LocalNodeKind::Project || node.kind==LocalNodeKind::Filter,"unsupported correlated consumer");
                const bool mark=q.kind==BoundSubqueryKind::Any || q.kind==BoundSubqueryKind::All || q.kind==BoundSubqueryKind::TrueOnly;
                const bool exists=q.kind==BoundSubqueryKind::Exists;
                const auto name=mark?(q.kind==BoundSubqueryKind::TrueOnly?"__cspark_bound_mark_true":"__cspark_bound_mark"):
                    exists?"__cspark_bound_exists":"__cspark_bound_subquery";
                require(value->name==name,"subquery marker kind");
                const size_t start=mark?3:2;
                require(value->children.size()==start+q.parameters.size() && value->type==(mark || exists?DataType{TypeKind::Boolean}:nodes.at(q.root)->schema[0].type),"subquery type/capture arity");
                require(value->nullable==(!exists && q.kind!=BoundSubqueryKind::TrueOnly),"subquery result nullability");
                consumed.insert(identity);dependencies[scope].insert(identity);
                if(mark){
                    require(value->children[2] && value->children[2]->type==DataType{TypeKind::Boolean},"Mark test predicate type");
                    expression(value->children[2],depth+1,identity,series_output);
                }
                for(size_t j=0;j<q.parameters.size();++j){
                    if(!value->children[start+j] || value->children[start+j]->type!=q.parameters[j]){
                        const auto type=[](DataType t){return std::to_string(unsigned(t.kind))+":"+std::to_string(t.precision)+":"+std::to_string(t.scale);};
                        const auto actual=value->children[start+j]?type(value->children[start+j]->type):std::string("missing");
                        throw std::invalid_argument("bound subquery: capture argument type scope="+std::to_string(identity)+" position="+std::to_string(j+1)+" expected="+type(q.parameters[j])+" actual="+actual);
                    }
                    if(!full)require(!contains_marker(value->children[start+j]) && !expression_requires_acceptance(value->children[start+j]),"legacy non-total outer binding");
                    expression(value->children[start+j],depth+1,mark_scope,series_output);
                }
            };
            auto local=node;
            visit_bound_expressions(local,[&](Expression &value){expression(value,0,0,node.kind==LocalNodeKind::Project && project_sets.count(node.id));});
            // Metadata operands belong to the same lexical relation, but a
            // generator output placeholder belongs only to its target list.
            for(const auto &slice:g.slices)if(slice.node==id){if(slice.limit)expression(*slice.limit,0,0,false);if(slice.offset)expression(*slice.offset,0,0,false);}
            for(const auto &value:g.aggregate_passthroughs)if(value.node==id)expression(value.expression,0,0,false);
            for(const auto &filter:g.aggregate_filters)if(filter.node==id)expression(filter.predicate,0,0,false);
            for(const auto &set:g.project_sets)if(set.node==id){expression(set.start,0,0,false);expression(set.end,0,0,false);expression(set.step,0,0,false);}
            for(auto child:node.children)walk(child,scope,graph_depth+1);
        };
        walk(root,initial_scope,0);
    };
    scan(g.operators.outputs[0].node,0);
    for(const auto &q:g.subqueries)scan(q.root,q.id);
    for(const auto &q:g.subqueries){
        require(consumed.count(q.id),"unused subquery");
        // v7 preserves the defining scope's complete capture vector for CTE
        // descendants; entries need not occur in its immediate SQL expressions.
        require(full || referenced[q.id].size()==q.parameters.size(),"unused binding");
    }
    std::set<uint32_t> active,done;
    std::function<void(uint32_t,unsigned)> acyclic=[&](uint32_t id,unsigned depth){
        require(depth<64 && !active.count(id),"cyclic/deep subquery scopes");
        if(done.count(id))return;
        active.insert(id);for(auto child:dependencies[id])acyclic(child,depth+1);active.erase(id);done.insert(id);
    };
    acyclic(0,0);for(const auto &[id,scope]:scopes){(void)scope;acyclic(id,0);}
    // A scope can be consumed at several call sites. A single owner->reader
    // path is insufficient: the definition must be active on every path from
    // the main scope to that reader (lexical dominance).
    std::map<uint32_t,std::set<uint32_t>> predecessors,dominators;
    for(const auto &[parent,children]:dependencies)for(auto child:children)predecessors[child].insert(parent);
    dominators.emplace(0,std::set<uint32_t>{0});
    std::function<const std::set<uint32_t> &(uint32_t)> dominating=[&](uint32_t id)->const std::set<uint32_t>&{
        auto existing=dominators.find(id);if(existing!=dominators.end())return existing->second;
        const auto &parents=predecessors[id];require(!parents.empty(),"unreachable lexical scope");
        auto parent=parents.begin();std::set<uint32_t> result=dominating(*parent++);
        for(;parent!=parents.end();++parent){const auto &other=dominating(*parent);
            for(auto field=result.begin();field!=result.end();)if(!other.count(*field))field=result.erase(field);else ++field;
        }
        result.insert(id);return dominators.emplace(id,std::move(result)).first->second;
    };
    for(const auto &[scope,owner]:shared_uses)require(scope && dominating(scope).count(owner),"shared definition escapes lexical owner");
}
} // namespace cspark
