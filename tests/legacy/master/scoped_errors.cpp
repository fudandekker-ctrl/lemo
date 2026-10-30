#include "../../legacy_planning_api.hpp"
#include "scoped_errors.hpp"
namespace cspark {
namespace {
Expression zero() {return integer_expression(0);}
bool no_error(const Expression &e) {return e->kind==ExpressionKind::Integer && e->integer==0;}
Expression present(const Expression &e) {return comparison_expression(">",e,zero());}
Expression truth(const Expression &e,bool positive) {
    auto literal=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},positive?1:0,{}});
    auto match=comparison_expression("=",e,literal);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,{TypeKind::Boolean},false,0,0,{},{},0,{match,
        std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},0,{}})}});
}
}
Expression first_scoped_error(Expression left,Expression right) {
    if(no_error(left))return right;if(no_error(right))return left;
    return case_expression({present(left),left,right});
}
ScopedErrorValue lift_scoped_errors(const Expression &e) {
    ScopedErrorValue result{e,zero(),false};
    if(e->kind==ExpressionKind::Case){
        auto value=*e;value.children.clear();std::vector<ScopedErrorValue> children;
        for(const auto &child:e->children){children.push_back(lift_scoped_errors(child));value.children.push_back(children.back().value);result.deferred|=children.back().deferred;}
        Expression error=children.back().error;
        for(size_t i=children.size()-1;i>=2;i-=2){const auto test=i-2,branch=i-1;
            if(no_error(children[test].error) && no_error(children[branch].error) && no_error(error))continue;
            error=first_scoped_error(children[test].error,case_expression({children[test].value,children[branch].error,error}));}
        result.value=std::make_shared<const BoundExpression>(std::move(value));result.error=error;return result;
    }
    if(e->kind==ExpressionKind::Coalesce || e->kind==ExpressionKind::And || e->kind==ExpressionKind::Or){
        auto value=*e;value.children.clear();std::vector<ScopedErrorValue> children;
        for(const auto &child:e->children){children.push_back(lift_scoped_errors(child));value.children.push_back(children.back().value);result.deferred|=children.back().deferred;}
        Expression error=zero();
        for(size_t i=children.size();i>0;--i){const auto &child=children[i-1];
            if(no_error(error) && no_error(child.error))continue;
            auto skip=e->kind==ExpressionKind::Coalesce?null_test_expression(child.value,true):truth(child.value,e->kind==ExpressionKind::Or);
            error=first_scoped_error(child.error,case_expression({skip,zero(),error}));
        }
        result.value=std::make_shared<const BoundExpression>(std::move(value));result.error=error;return result;
    }
    auto value=*e;value.children.clear();
    for(const auto &child:e->children){auto lifted=lift_scoped_errors(child);result.error=first_scoped_error(result.error,lifted.error);result.deferred|=lifted.deferred;value.children.push_back(lifted.value);}
    if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_scalar_value"){
        const auto &candidate=value.children[0],&count=value.children[1];
        result.error=first_scoped_error(result.error,case_expression({comparison_expression(">",count,integer_expression(1)),integer_expression(1),zero()}));
        result.value=case_expression({comparison_expression(">",count,zero()),candidate,null_expression(candidate->type)});result.deferred=true;return result;
    }
    if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_slice_bounds"){
        // PG initializes OFFSET before LIMIT and before demanding any row.
        result.error=first_scoped_error(case_expression({comparison_expression("<",value.children[2],zero()),integer_expression(2),
            comparison_expression("<",value.children[1],zero()),integer_expression(3),zero()}),result.error);
        result.value=value.children[0];result.deferred=true;return result;
    }
    if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_deferred_error"){
        result.error=first_scoped_error(result.error,value.children[1]);result.value=value.children[0];result.deferred=true;return result;
    }
    result.value=std::make_shared<const BoundExpression>(std::move(value));return result;
}
}
