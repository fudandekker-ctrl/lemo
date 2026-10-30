#include "../../legacy_planning_api.hpp"
#include "mark_lowering.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <stdexcept>
namespace cspark {
namespace {
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(std::string("mark lowering: ")+message);}
Expression column(const ColumnField &f,uint32_t side){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,side,f.id,{},f.name,0,{}});}
Expression truth_only(const Expression &value){
    if(value->kind==ExpressionKind::And){std::vector<Expression> children;for(const auto &child:value->children)children.push_back(truth_only(child));return boolean_expression(ExpressionKind::And,children);}
    std::function<bool(const Expression &,uint32_t)> side=[&](const Expression &e,uint32_t input){
        if(e->kind==ExpressionKind::Column && e->relation_id!=input)return false;
        return std::all_of(e->children.begin(),e->children.end(),[&](const auto &child){return side(child,input);});};
    if(value->kind==ExpressionKind::Compare && value->children.size()==2){
        if(side(value->children[0],0) && side(value->children[1],1))return value;
        if(side(value->children[0],1) && side(value->children[1],0)){
            const auto &op=value->name;const auto inverse=op=="<"?">":op==">"?"<":op=="<="?">=":op==">="?"<=":op;
            return comparison_expression(inverse,value->children[1],value->children[0]);
        }
    }
    require(value->type==DataType{TypeKind::Boolean} && !expression_requires_acceptance(value),"truth-only single-side predicate requires pure BOOLEAN");
    auto yes=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}});
    if(side(value,0))return comparison_expression("=",value,yes);
    if(side(value,1))return comparison_expression("=",yes,value);
    throw std::invalid_argument("truth-only mixed-side predicate requires conjunctive comparisons");
}
}
Expression lower_bound_mark_subquery(BoundPlan &plan,const BoundScalarSubquery &query,
    const Expression &marker,LocalPlanNode &consumer,std::set<uint32_t> &used){
    require(plan.graph && query.parameters.empty() && marker->children.size()==3 && !consumer.children.empty(),"independent consumer");
    auto &graph=plan.graph->operators;
    auto at=[&](uint32_t id)->const LocalPlanNode &{auto n=std::find_if(graph.nodes.begin(),graph.nodes.end(),[&](const auto &v){return v.id==id;});require(n!=graph.nodes.end(),"node identity");return *n;};
    uint64_t next=1,field=1;for(const auto &n:graph.nodes){next=std::max(next,uint64_t(n.id)+1);for(const auto &f:n.schema)field=std::max(field,uint64_t(f.id)+1);}
    auto append=[&](LocalPlanNode n){require(next<=UINT32_MAX && graph.nodes.size()<10000,"node budget");n.id=uint32_t(next++);graph.nodes.push_back(std::move(n));return graph.nodes.back().id;};
    auto predicate=marker->children[2];std::set<uint32_t> sides;
    std::function<void(const Expression &)> refs=[&](const Expression &e){
        if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_bound_mark_output")return;
        if(e->kind==ExpressionKind::Column)sides.insert(e->relation_id);
        for(const auto &child:e->children)refs(child);
    };refs(predicate);require(sides.size()<=1,"operand spans consumer inputs");const auto side=sides.empty()?0:*sides.begin();require(side<consumer.children.size(),"consumer input");
    auto root=query.root;
    if(!used.insert(query.id).second){
        const std::set<uint32_t> shared(plan.graph->shared_roots.begin(),plan.graph->shared_roots.end());std::map<uint32_t,uint32_t> copied;
        std::function<uint32_t(uint32_t)> clone=[&](uint32_t id){if(shared.count(id))return id;if(copied.count(id))return copied.at(id);auto node=at(id);for(auto &child:node.children)child=clone(child);auto fresh=append(std::move(node));copied.emplace(id,fresh);return fresh;};root=clone(root);
    }
    auto right=at(root).schema;
    auto leaf=predicate;while(leaf->kind==ExpressionKind::Cast && leaf->children.size()==1)leaf=leaf->children[0];
    const bool literal=leaf->kind==ExpressionKind::Null || leaf->kind==ExpressionKind::BooleanLiteral;
    if(query.kind!=BoundSubqueryKind::TrueOnly && literal && right.size()>1){
        LocalPlanNode selected;selected.kind=LocalNodeKind::Project;selected.children={root};selected.schema={right[0]};selected.expressions={column(right[0],0)};root=append(std::move(selected));right=at(root).schema;
    }
    std::function<Expression(const Expression &)> bind=[&](const Expression &e)->Expression{
        if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_bound_mark_output"){
            const auto id=uint32_t(e->children[1]->integer);auto f=std::find_if(right.begin(),right.end(),[&](const auto &f){return f.id==id;});require(f!=right.end(),"RHS field binding");return column(*f,1);
        }
        auto value=*e;if(value.kind==ExpressionKind::Column){require(value.relation_id==side,"operand input");value.relation_id=0;}
        value.children.clear();for(const auto &child:e->children)value.children.push_back(bind(child));return std::make_shared<const BoundExpression>(std::move(value));
    };
    // UNKNOWN over an empty RHS is FALSE for ANY and TRUE for ALL. Keep
    // UNKNOWN as a real nullable comparison rather than constant-folding it.
    if(literal){
        require(predicate->type==DataType{TypeKind::Boolean} && !right.empty(),"folded predicate BOOLEAN/RHS type");
        const auto rhs=column(right[0],1);
        if(leaf->kind==ExpressionKind::Null)predicate=comparison_expression("=",null_expression(rhs->type),rhs);
        else{
            const auto yes=boolean_expression(ExpressionKind::Or,{null_test_expression(rhs,false),null_test_expression(rhs,true)});
            predicate=comparison_expression("=",predicate,yes);
        }
    }else predicate=bind(predicate);
    const bool all=query.kind==BoundSubqueryKind::All;
    if(all){
        require(predicate->kind==ExpressionKind::Compare,"ALL comparison");
        const auto &op=predicate->name;require(op=="=" || op=="<>" || op=="<" || op==">" || op=="<=" || op==">=","ALL comparison operator");
        const auto inverse=op=="="?"<>":op=="<>"?"=":op=="<"?">=":op==">"?"<=":op=="<="?">":"<";
        predicate=comparison_expression(inverse,predicate->children[0],predicate->children[1]);
    }
    LocalPlanNode join;join.kind=LocalNodeKind::LeftMarkJoin;join.children={consumer.children[side],root};join.schema=at(consumer.children[side]).schema;
    join.mark_true_only=query.kind==BoundSubqueryKind::TrueOnly;
    if(join.mark_true_only)predicate=truth_only(predicate);
    join.predicate=predicate;require(field<=UINT32_MAX,"field budget");ColumnField output{uint32_t(field),"__mark"+std::to_string(field),{TypeKind::Boolean},!join.mark_true_only};join.schema.push_back(output);
    graph.version=std::max<uint32_t>(graph.version,join.mark_true_only?66:47);consumer.children[side]=append(std::move(join));
    auto result=column(output,side);return all?scalar_expression("not",{result}):result;
}
} // namespace cspark
