#include "../../legacy_planning_api.hpp"
#include "series_semantics.hpp"
#include "cspark/master/planning_error.hpp"
#include <functional>
#include <stdexcept>
namespace cspark {
namespace {void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(message);}}
Expression fold_bound_series_expression(const Expression &e,unsigned depth) {
        require(depth<64,"integer series argument depth");
        if(e->kind==ExpressionKind::Integer || e->kind==ExpressionKind::BooleanLiteral || e->kind==ExpressionKind::Null)return e;
        if(e->kind==ExpressionKind::Cast && e->children.size()==1){
            const auto source=e->children[0]->type,target=e->type;
            require(source==target || (target.kind==TypeKind::BigInt && (source.kind==TypeKind::Integer || source.kind==TypeKind::SmallInt)) || (target.kind==TypeKind::Integer && source.kind==TypeKind::SmallInt),"integer series only permits lossless argument widening");
            return fold_bound_series_expression(e->children[0],depth+1);
        }
        auto boolean=[](bool value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},int64_t(value),{}});};
        if(e->kind==ExpressionKind::Compare && e->children.size()==2){
            auto left=fold_bound_series_expression(e->children[0],depth+1),right=fold_bound_series_expression(e->children[1],depth+1);
            if(left->kind==ExpressionKind::Null || right->kind==ExpressionKind::Null)return null_expression({TypeKind::Boolean});
            require((left->kind==ExpressionKind::Integer || left->kind==ExpressionKind::BooleanLiteral) && (right->kind==ExpressionKind::Integer || right->kind==ExpressionKind::BooleanLiteral),"integer series comparison domain");
            const auto a=left->integer,b=right->integer;const auto &op=e->name;
            require(op=="=" || op=="<>" || op=="<" || op=="<=" || op==">" || op==">=","integer series comparison operator");
            return boolean(op=="="?a==b:op=="<>"?a!=b:op=="<"?a<b:op=="<="?a<=b:op==">"?a>b:a>=b);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="distinct_from" && e->children.size()==2){
            auto left=fold_bound_series_expression(e->children[0],depth+1),right=fold_bound_series_expression(e->children[1],depth+1);
            require((left->kind==ExpressionKind::BooleanLiteral || left->kind==ExpressionKind::Null) && (right->kind==ExpressionKind::BooleanLiteral || right->kind==ExpressionKind::Null),"integer series Boolean test domain");
            if(left->kind==ExpressionKind::Null || right->kind==ExpressionKind::Null)return boolean(left->kind!=right->kind);
            return boolean(left->integer!=right->integer);
        }
        if(e->kind==ExpressionKind::And || e->kind==ExpressionKind::Or){bool unknown=false;
            for(const auto &child:e->children){auto value=fold_bound_series_expression(child,depth+1);require(value->kind==ExpressionKind::BooleanLiteral || value->kind==ExpressionKind::Null,"integer series Boolean domain");
                if(value->kind==ExpressionKind::Null)unknown=true;
                else if((e->kind==ExpressionKind::And && !value->integer) || (e->kind==ExpressionKind::Or && value->integer))return boolean(value->integer!=0);
            }return unknown?null_expression(DataType{TypeKind::Boolean}):boolean(e->kind==ExpressionKind::And);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="not" && e->children.size()==1){auto value=fold_bound_series_expression(e->children[0],depth+1);
            require(value->kind==ExpressionKind::BooleanLiteral || value->kind==ExpressionKind::Null,"integer series NOT domain");
            return value->kind==ExpressionKind::Null?null_expression(DataType{TypeKind::Boolean}):boolean(!value->integer);
        }
        if(e->kind==ExpressionKind::Scalar && (e->name=="greatest" || e->name=="least")){
            Expression selected;for(const auto &child:e->children){auto value=fold_bound_series_expression(child,depth+1);if(value->kind==ExpressionKind::Null)continue;
                require(value->kind==ExpressionKind::Integer,"integer series extremum domain");
                if(!selected || (e->name=="greatest"?value->integer>selected->integer:value->integer<selected->integer))selected=value;
            }return selected?selected:null_expression(e->type);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="null_if" && e->children.size()==2){
            auto left=fold_bound_series_expression(e->children[0],depth+1),right=fold_bound_series_expression(e->children[1],depth+1);
            require((left->kind==ExpressionKind::Integer || left->kind==ExpressionKind::Null) && (right->kind==ExpressionKind::Integer || right->kind==ExpressionKind::Null),"integer series NULLIF domain");
            return left->kind!=ExpressionKind::Null && right->kind!=ExpressionKind::Null && left->integer==right->integer?null_expression(e->type):left;
        }
        if(e->kind==ExpressionKind::Coalesce){for(const auto &child:e->children){auto value=fold_bound_series_expression(child,depth+1);if(value->kind!=ExpressionKind::Null)return value;}return null_expression(e->type);}
        if(e->kind==ExpressionKind::Case){for(size_t i=0;i+1<e->children.size();i+=2){auto condition=fold_bound_series_expression(e->children[i],depth+1);
                require(condition->kind==ExpressionKind::BooleanLiteral || condition->kind==ExpressionKind::Null,"integer series CASE condition");
                if(condition->kind==ExpressionKind::BooleanLiteral && condition->integer)return fold_bound_series_expression(e->children[i+1],depth+1);
            }return fold_bound_series_expression(e->children.back(),depth+1);}
        if((e->kind==ExpressionKind::IsNull || e->kind==ExpressionKind::IsNotNull) && e->children.size()==1){auto value=fold_bound_series_expression(e->children[0],depth+1);return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},int64_t((value->kind==ExpressionKind::Null)==(e->kind==ExpressionKind::IsNull)),{}});}
        throw std::invalid_argument("integer series requires a pure bound argument");
    }

BoundPlan lower_bound_series_semantics(const BoundPlan &plan){
    if(!plan.graph || plan.format_version!=7)return plan;
    auto result=plan;
    std::function<bool(const Expression &)> parameter=[&](const Expression &e){if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_bound_parameter")return true;for(const auto &child:e->children)if(parameter(child))return true;return false;};
    for(auto &node:result.graph->operators.nodes){
        if(node.kind!=LocalNodeKind::IntegerSeries)continue;
        bool scoped=false;for(const auto &e:node.expressions)scoped|=parameter(e);if(scoped)continue;
        require(node.expressions.size()==3 && !node.schema.empty(),"integer series shape");const auto type=node.schema[0].type;
        for(auto &e:node.expressions){require(e->type==type,"integer series bound type");auto literal=fold_bound_series_expression(e);require(literal->kind==ExpressionKind::Integer || literal->kind==ExpressionKind::Null,"integer series bound integer");e=literal->kind==ExpressionKind::Null?null_expression(type):std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,type,false,0,0,{},{},literal->integer,{}});}
        try{(void)integer_series_cardinality(node);}catch(const std::invalid_argument &e){throw PlanningCapabilityError(e.what());}
    }
    validate_bound_plan(result);return result;
}
}
