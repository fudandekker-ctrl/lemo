#include "../../tests/legacy/master/mark_lowering.hpp"
#include "cspark/plan/statement.hpp"
#include <iostream>
#include <stdexcept>
using namespace cspark;
namespace {
void check(bool ok){if(!ok)throw std::runtime_error("mark lowering assertion");}
Expression col(const ColumnField &f){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f.type,f.nullable,0,f.id,{},f.name,0,{}});}
Expression marker(const std::string &name,std::vector<Expression> args,DataType type={TypeKind::Boolean},bool nullable=true){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,type,nullable,0,0,{},name,0,std::move(args)});}
BoundPlan fixture(){BoundPlan p;p.format_version=7;p.graph=BoundOperatorGraph{};auto &g=p.graph->operators;g.version=58;
    LocalPlanNode a;a.id=1;a.kind=LocalNodeKind::Values;a.schema={{1,"a",{},true}};a.expressions={null_expression()};
    LocalPlanNode b=a;b.id=2;b.schema[0].name="b";g.nodes={a,b};return p;}
Expression predicate(const BoundPlan &p){auto right=marker("__cspark_bound_mark_output",{null_expression(),integer_expression(1),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}})},{});return comparison_expression("<",col(p.graph->operators.nodes[0].schema[0]),right);}
}
int main(){try{
    auto p=fixture();LocalPlanNode consumer;consumer.id=3;consumer.kind=LocalNodeKind::Project;consumer.children={1};
    BoundScalarSubquery q;q.id=1;q.root=2;q.kind=BoundSubqueryKind::Any;std::set<uint32_t> used;
    auto m=marker("__cspark_bound_mark",{null_expression({TypeKind::Boolean}),integer_expression(1),predicate(p)});
    auto value=lower_bound_mark_subquery(p,q,m,consumer,used);auto join=p.graph->operators.nodes.back();
    check(join.kind==LocalNodeKind::LeftMarkJoin && join.schema.back().nullable && value->kind==ExpressionKind::Column && (*join.predicate)->name=="<");
    consumer.children={1};auto previous=p.graph->operators.nodes.size();lower_bound_mark_subquery(p,q,m,consumer,used);
    check(p.graph->operators.nodes.size()==previous+2);
    p=fixture();q.kind=BoundSubqueryKind::All;used.clear();consumer.children={1};
    value=lower_bound_mark_subquery(p,q,m,consumer,used);check(value->kind==ExpressionKind::Scalar && value->name=="not" && (*p.graph->operators.nodes.back().predicate)->name==">=");
    p=fixture();q.kind=BoundSubqueryKind::TrueOnly;used.clear();consumer.children={1};
    value=lower_bound_mark_subquery(p,q,m,consumer,used);check(!value->nullable && p.graph->operators.nodes.back().mark_true_only);
    p=fixture();q.kind=BoundSubqueryKind::Any;used.clear();consumer.children={1};
    m=marker("__cspark_bound_mark",{null_expression({TypeKind::Boolean}),integer_expression(1),null_expression({TypeKind::Boolean})});
    lower_bound_mark_subquery(p,q,m,consumer,used);check((*p.graph->operators.nodes.back().predicate)->kind==ExpressionKind::Compare);
    p=fixture();q.kind=BoundSubqueryKind::Any;used.clear();consumer.children={1};
    p.graph->operators.nodes[1].schema.push_back({2,"internal",{},false});p.graph->operators.nodes[1].expressions.push_back(integer_expression(1));
    auto yes=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}});
    m=marker("__cspark_bound_mark",{null_expression({TypeKind::Boolean}),integer_expression(1),yes});
    lower_bound_mark_subquery(p,q,m,consumer,used);check((*p.graph->operators.nodes.back().predicate)->kind==ExpressionKind::Compare);
    const auto rhs=p.graph->operators.nodes.back().children[1];bool single=false;for(const auto &n:p.graph->operators.nodes)if(n.id==rhs)single=n.schema.size()==1;check(single);
    for(bool mixed:{false,true}){
        p=fixture();q.kind=BoundSubqueryKind::TrueOnly;used.clear();consumer.children={1};const auto left=col(p.graph->operators.nodes[0].schema[0]);
        const auto right=marker("__cspark_bound_mark_output",{null_expression(),integer_expression(1),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}})},{});
        auto invalid=mixed?boolean_expression(ExpressionKind::Or,{null_test_expression(left,false),null_test_expression(right,false)}):null_test_expression(scalar_expression("abs",{left}),false);
        auto value=marker("__cspark_bound_mark_true",{null_expression({TypeKind::Boolean}),integer_expression(1),invalid});bool rejected=false;
        try{lower_bound_mark_subquery(p,q,value,consumer,used);}catch(const std::invalid_argument &){rejected=true;}check(rejected);
    }
    std::cout<<"PASS ANY/ALL, nullable marker, true-only, RHS clone, folded UNKNOWN\n";return 0;
}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
