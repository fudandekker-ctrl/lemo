#include "cspark/frontend/pg_bridge.h"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/bound_subquery.hpp"
#include "pg_plan_handle.hpp"
#include <algorithm>
#include <charconv>
#include <cstring>
#include <functional>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>

namespace cspark {
static_assert(unsigned(LocalNodeKind::Limit)==CSPARK_PG_OP_LIMIT && unsigned(LocalNodeKind::Sort)==CSPARK_PG_OP_SORT && unsigned(LocalNodeKind::InnerJoin)==CSPARK_PG_OP_INNER_JOIN,"PG operator ABI kinds differ");
namespace {
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(message);}
std::string text(const char *s){require(s && std::strlen(s)<=16384,"invalid operator text");return s;}
DataType scalar(uint32_t t){require(t<=unsigned(TypeKind::Last),"operator expression type");return t==1?DataType{TypeKind::Decimal,38,0}:DataType{static_cast<TypeKind>(t)};}
DataType union_type(DataType a,DataType b) {
    const auto result=common_numeric_type(a,b);
    if(result.kind==TypeKind::Decimal) {
        auto digits=[](DataType t){return t.kind==TypeKind::Decimal?t.precision-t.scale:t.kind==TypeKind::SmallInt?5u:t.kind==TypeKind::Integer?10u:19u;};
        require(std::max(digits(a),digits(b))+result.scale<=38,"UNION ALL exact common DECIMAL exceeds precision 38");
    }
    return result;
}
bool pair_statistical_name(const std::string &name) {
    return name=="covar_samp" || name=="covar_pop" || name=="corr" || name=="regr_avgx" || name=="regr_avgy";
}
LocalAggregateKind pair_statistical_kind(const std::string &name) {
    if(name=="regr_avgx")return LocalAggregateKind::RegressionAvgX;
    if(name=="regr_avgy")return LocalAggregateKind::RegressionAvgY;
    if(name=="corr")return LocalAggregateKind::Correlation;
    return name=="covar_samp"?LocalAggregateKind::CovarianceSamp:LocalAggregateKind::CovariancePop;
}
uint32_t pair_statistical_version(const std::string &name) {
    return name=="regr_avgx" || name=="regr_avgy"?37:name=="corr"?34:33;
}
struct View {uint32_t node;Schema schema;std::map<std::string,uint32_t> fields;};
class GraphAdapter {
    const CsparkPgGraph &input_;
    BoundPlan plan_;
    std::map<uint32_t,View> views_,params_;
    struct Correlated {uint32_t id; View rhs; std::vector<const CsparkPgExpr *> arguments;};
    std::map<uint32_t,Correlated> correlated_;
    std::set<uint32_t> used_params_,fallible_exists_,fallible_scalars_,deferred_params_,deferred_values_;
    struct Mark {View input;const CsparkPgExpr *predicate;bool true_only;};
    std::map<uint32_t,Mark> marks_;
    uint32_t next_=1,entries_=0;
    bool inferring_=false,mark_predicate_=false,mark_grouped_=false;
    uint32_t mark_ordinal_=0;
    LocalPlan &graph(){return plan_.graph->operators;}
    LocalOffsetWindow offset_window(const CsparkPgExpr *e,const std::vector<View> &children,unsigned depth=0) {
        require(e->children>=1 && e->children<=3,"LAG/LEAD requires one to three arguments");
        auto value=expression(e->args[0],children,depth+1);
        auto offset=e->children>=2?expression(e->args[1],children,depth+1):std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,{TypeKind::Integer},false,0,0,{}, {},1,{}});
        auto fallback=e->children==3?expression(e->args[2],children,depth+1):null_expression(value->type);
        if(e->children==3 && e->args[2]->kind==CSPARK_PG_NULL && !e->args[2]->precision)fallback=null_expression(value->type);
        const auto type=common_numeric_type(value->type,fallback->type);
        auto typed=[&](Expression arg){auto leaf=arg;while(leaf->kind==ExpressionKind::Cast)leaf=leaf->children[0];
            return leaf->kind==ExpressionKind::Null?null_expression(type):cast_expression(arg,type);};
        value=typed(value);fallback=typed(fallback);
        require(offset->type==DataType{TypeKind::Integer},"LAG/LEAD offset requires INTEGER");
        graph().version=std::max<uint32_t>(graph().version,45);
        for(const auto &arg:{value,offset,fallback})if(expression_requires_acceptance(arg))graph().version=std::max<uint32_t>(graph().version,50);
        return {text(e->value)=="lead",value,offset,fallback};
    }
    LocalValueWindow value_window(const CsparkPgExpr *e,const std::vector<View> &children,unsigned depth=0) {
        const auto name=text(e->value);const bool nth=name=="nth_value";
        require(e->children==(nth?2u:1u),"frame value window arity");
        LocalValueWindow w;w.kind=name=="ntile"?LocalValueWindowKind::Ntile:nth?LocalValueWindowKind::Nth:name=="first_value"?LocalValueWindowKind::First:LocalValueWindowKind::Last;
        w.value=expression(e->args[0],children,depth+1);
        if(name=="ntile"){require(w.value->type==DataType{TypeKind::Integer},"NTILE bucket requires INTEGER");graph().version=std::max<uint32_t>(graph().version,54);}
        if(nth){w.index=expression(e->args[1],children,depth+1);require((*w.index)->type==DataType{TypeKind::Integer},"NTH_VALUE index requires INTEGER");}
        if(expression_requires_acceptance(w.value) || (w.index && expression_requires_acceptance(*w.index)))graph().version=std::max<uint32_t>(graph().version,51);
        graph().version=std::max<uint32_t>(graph().version,49);return w;
    }
    std::string signature(const CsparkPgExpr *e,unsigned depth=0) {
        require(e && depth<64 && ++entries_<=1000000 && e->children<=10000 && (!e->children || e->args),"operator expression limits");
        std::string s=std::to_string(e->kind)+":"+std::to_string(e->type)+":"+std::to_string(e->relation)+":"+std::to_string(e->slot);
        s+=":"+std::to_string(e->precision)+":"+std::to_string(e->scale);
        if(e->value)s+=":"+text(e->value);
        for(uint32_t i=0;i<e->children;++i)s+="("+signature(e->args[i],depth+1)+")";
        return s;
    }
    Expression column(const View &v,uint32_t id,uint32_t child) {
        auto f=std::find_if(v.schema.begin(),v.schema.end(),[&](const auto &f){return f.id==id;});require(f!=v.schema.end(),"missing operator field");
        return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,f->type,f->nullable,child,f->id,{},f->name,0,{}});
    }
    Expression expression(const CsparkPgExpr *e,const std::vector<View> &children,unsigned depth=0,bool aggregate_result=false) {
        const auto key=signature(e);require(depth<64,"operator expression depth");
        if(e->kind==CSPARK_PG_EXEC_PARAM && correlated_.count(e->slot)){
            const auto &q=correlated_.at(e->slot);std::vector<Expression> args{null_expression(q.rhs.schema[0].type),integer_expression(q.id)};
            for(const auto *arg:q.arguments)args.push_back(expression(arg,children,depth+1));
            return scalar_expression("__cspark_bound_subquery",std::move(args));
        }
        if(e->kind==CSPARK_PG_SUBLINK_COLUMN){require(children.size()==2 && e->slot>0 && e->slot<=children[1].schema.size(),"sublink right column");return column(children[1],children[1].schema[e->slot-1].id,1);}
        if(e->kind==CSPARK_PG_CHILD_COLUMN && mark_predicate_){
            require(e->relation==mark_ordinal_,"mark consumer child ordinal");
            if(mark_grouped_){auto materialized=children[0].fields.find(key);require(materialized!=children[0].fields.end(),"grouped mark field is not materialized");return column(children[0],materialized->second,0);}
            require(e->slot>0 && e->slot<=children[0].schema.size(),"mark consumer child slot");return column(children[0],children[0].schema[e->slot-1].id,0);
        }
        if(e->kind==CSPARK_PG_CHILD_COLUMN && !aggregate_result) {
            require(e->relation<children.size() && e->slot>0 && e->slot<=children[e->relation].schema.size(),"planned child slot outside Schema");
            const auto &view=children[e->relation];const auto &f=view.schema[e->slot-1];
            /* Child Schema is authoritative after converter semantic typing. */return column(view,f.id,e->relation);
        }
        if(e->kind==CSPARK_PG_GROUPING && inferring_)return cast_expression(integer_expression(0),{TypeKind::Integer});
        const bool literal=e->kind==CSPARK_PG_INTEGER || e->kind==CSPARK_PG_DECIMAL || e->kind==CSPARK_PG_DOUBLE ||
            e->kind==CSPARK_PG_TEXT || e->kind==CSPARK_PG_BOOLEAN || e->kind==CSPARK_PG_DATE || e->kind==CSPARK_PG_NULL;
        // A literal is not a child attribute. Reusing a constant-valued RHS
        // slot here would turn SELECT 1 into NULL after an unmatched outer row.
        if(!literal)for(uint32_t i=0;i<children.size();++i){auto found=children[i].fields.find(key);if(found!=children[i].fields.end()){
            auto value=column(children[i],found->second,i);const auto count=children[i].fields.find(key+"#scalar_count");
            if(count!=children[i].fields.end()){graph().version=std::max<uint32_t>(graph().version,58);return scalar_expression("__cspark_scalar_value",{value,column(children[i],count->second,i)});}
            return e->kind==CSPARK_PG_GROUPING?cast_expression(value,{TypeKind::Integer}):value;
        }}
        const auto type=scalar(e->type);if(type.kind==TypeKind::SmallInt)graph().version=std::max<uint32_t>(graph().version,21);if(type.kind==TypeKind::Float)graph().version=std::max<uint32_t>(graph().version,22);
        if(type.kind==TypeKind::Uuid)graph().version=std::max<uint32_t>(graph().version,40);
        if(type.kind==TypeKind::Blob)graph().version=std::max<uint32_t>(graph().version,41);
        if(type.kind==TypeKind::Timestamp)graph().version=std::max<uint32_t>(graph().version,42);
        if(type.kind==TypeKind::Time)graph().version=std::max<uint32_t>(graph().version,43);
        if(type.kind==TypeKind::TinyInt)graph().version=std::max<uint32_t>(graph().version,44);
        if(type.kind==TypeKind::UTinyInt)graph().version=std::max<uint32_t>(graph().version,44);
        if(type.kind==TypeKind::USmallInt)graph().version=std::max<uint32_t>(graph().version,44);
        if(type.kind==TypeKind::UInteger)graph().version=std::max<uint32_t>(graph().version,44);
        if(type.kind==TypeKind::UBigInt)graph().version=std::max<uint32_t>(graph().version,44);
        if(type.kind==TypeKind::TimestampTz)graph().version=std::max<uint32_t>(graph().version,43);
        if(e->kind==CSPARK_PG_EXEC_PARAM && inferring_){
            if(params_.count(e->slot)){const auto &value=params_.at(e->slot);return column(value,value.schema[0].id,0);}
            require(marks_.count(e->slot),"VALUES parameter lacks producer type");return null_expression({TypeKind::Boolean});
        }
        if((e->kind==CSPARK_PG_AGGREGATE || e->kind==CSPARK_PG_WINDOW) && inferring_){
            if(e->kind==CSPARK_PG_WINDOW && (text(e->value)=="lag" || text(e->value)=="lead")){
                const auto w=offset_window(e,children,depth);
                return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,w.value->type,true,0,1,{},"__type_only",0,{}});
            }
            if(e->kind==CSPARK_PG_WINDOW && (text(e->value)=="first_value" || text(e->value)=="last_value" || text(e->value)=="nth_value" || text(e->value)=="ntile")){
                const auto w=value_window(e,children,depth);return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,w.value->type,true,0,1,{},"__type_only",0,{}});
            }
            if(e->kind==CSPARK_PG_WINDOW && (text(e->value)=="percent_rank" || text(e->value)=="cume_dist"))return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{TypeKind::Double},false,0,1,{},"__type_only",0,{}});
            auto name=text(e->value);const bool filtered=name.size()>9 && name.substr(name.size()-9)=="_filtered";if(filtered)name.resize(name.size()-9);if(name.size()>9 && name.substr(name.size()-9)=="_distinct")name.resize(name.size()-9);if(name=="count" || name=="count_star" || name=="count_distinct" || name=="rank" || name=="dense_rank" || name=="row_number")return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,{},false,0,1,{},"__type_only",0,{}});
            require(e->children==((pair_statistical_name(name))?2u:1u)+(filtered?1u:0u),"aggregate argument arity");auto arg=expression(e->args[0],children,depth+1);
            if(pair_statistical_name(name)){(void)cast_expression(arg,{TypeKind::Double});(void)cast_expression(expression(e->args[1],children,depth+1),{TypeKind::Double});}
            auto inferred=(pair_statistical_name(name) || name=="avg" || name=="stddev_samp" || name=="var_samp" || name=="var_pop" || name=="stddev_pop")?DataType{TypeKind::Double}:name=="sum"?sum_type(arg->type):arg->type;
            return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,inferred,true,0,1,{},"__type_only",0,{}});
        }
        if(e->kind==CSPARK_PG_COLUMN || e->kind==CSPARK_PG_AGGREGATE || e->kind==CSPARK_PG_WINDOW || e->kind==CSPARK_PG_CHILD_COLUMN)throw std::invalid_argument("expression is not produced by an operator child: "+key);
        if(e->kind==CSPARK_PG_NULL){
            if(type.kind==TypeKind::Decimal && !e->precision)return null_expression(type);
            auto declared=e->precision?DataType{TypeKind::Decimal,e->precision,e->scale}:type;
            // Preserve a typed NULL as a branch type constraint. An identity
            // cast distinguishes it from an unconstrained NUMERIC NULL.
            return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast,declared,true,0,0,{}, {},0,{null_expression(declared)}});
        }
        if(e->kind==CSPARK_PG_INTEGER){auto value=text(e->value);int64_t n=0;auto parsed=std::from_chars(value.data(),value.data()+value.size(),n);require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"integer literal");return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,type,false,0,0,{},{},n,{}});}
        if(e->kind==CSPARK_PG_TEXT && (type.kind==TypeKind::Uuid || type.kind==TypeKind::Blob || type.kind==TypeKind::Timestamp || type.kind==TypeKind::Time || type.kind==TypeKind::TimestampTz)){
            auto value=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text(e->value),0,{}});
            return cast_expression(value,type);
        }
        if(e->kind==CSPARK_PG_TEXT || e->kind==CSPARK_PG_BOOLEAN){auto value=text(e->value);bool boolean=e->kind==CSPARK_PG_BOOLEAN;return std::make_shared<const BoundExpression>(BoundExpression{boolean?ExpressionKind::BooleanLiteral:ExpressionKind::TextLiteral,type,false,0,0,{},boolean?"":value,boolean && value=="t",{}});}
        if(e->kind==CSPARK_PG_DATE)return date_expression(text(e->value));
        if(e->kind==CSPARK_PG_DECIMAL){auto value=text(e->value);if(value.find('.')!=value.npos)return decimal_expression(value);
            auto digits=uint32_t(value.size()-(value[0]=='-'));return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DecimalLiteral,{TypeKind::Decimal,digits,0},false,0,0,{},value,0,{}});}
        if(e->kind==CSPARK_PG_DOUBLE)return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,type,false,0,0,{},text(e->value),0,{}});
        std::vector<Expression> args;for(uint32_t i=0;i<e->children;++i)args.push_back(expression(e->args[i],children,depth+1,aggregate_result));
        if(e->kind==CSPARK_PG_SCALAR){if(text(e->value)=="__cspark_bound_parameter"){require(args.size()==2,"bound parameter arity");args[0]=null_expression(args[0]->type);}if(text(e->value)=="round_even"){require(args.size()==1,"round-even arity");return round_even_expression(args[0]);}graph().version=std::max<uint32_t>(graph().version,scalar_contract(text(e->value)).min_version);return scalar_expression(text(e->value),std::move(args));}
        if(e->kind==CSPARK_PG_NUMERIC_WIDEN){require(args.size()==1,"numeric widen arity");return args[0];}
        if(e->kind==CSPARK_PG_CAST && args.size()==1 && ((type.kind==TypeKind::Timestamp && args[0]->type.kind==TypeKind::Date) || (type.kind==TypeKind::Date && args[0]->type.kind==TypeKind::Timestamp)))graph().version=std::max<uint32_t>(graph().version,53);
        if(e->kind==CSPARK_PG_CAST){require(args.size()==1,"cast arity");auto target=type;
            if(target.kind==TypeKind::Decimal){
                if(e->precision)target={TypeKind::Decimal,e->precision,e->scale};
                else if(args[0]->type.kind==TypeKind::Decimal)return args[0];
                else if(args[0]->type.kind==TypeKind::SmallInt)target={TypeKind::Decimal,5,0};
                else if(args[0]->type.kind==TypeKind::Integer)target={TypeKind::Decimal,10,0};
                else if(args[0]->type.kind==TypeKind::BigInt)target={TypeKind::Decimal,19,0};
                else throw std::invalid_argument("unconstrained NUMERIC cast from floating point unsupported");
            }
            return cast_expression(args[0],target);
        }
        if(e->kind==CSPARK_PG_ARITHMETIC){auto op=text(e->value);require(op=="+" || op=="-" || op=="*" || op=="/","unknown arithmetic operator");require(args.size()==1 || args.size()==2,"arithmetic arity");
            if(args.size()==1){if(op=="+")return args[0];require(op=="-","unary operator");args.insert(args.begin(),cast_expression(integer_expression(0),args[0]->type));}
            auto value=arithmetic_expression(op=="+"?ExpressionKind::Add:op=="-"?ExpressionKind::Subtract:op=="*"?ExpressionKind::Multiply:ExpressionKind::Divide,args[0],args[1]);
            if(value->type.kind==TypeKind::Date)graph().version=std::max<uint32_t>(graph().version,5);return value;}
        if(e->kind==CSPARK_PG_CASE)return case_expression(std::move(args));
        if(e->kind==CSPARK_PG_COALESCE){require(!args.empty(),"COALESCE arity");if(args.size()==1)return args[0];auto t=args[0]->type;bool nullable=true,known=false;
            for(const auto &arg:args){if(arg->kind!=ExpressionKind::Null){t=known?common_numeric_type(t,arg->type):arg->type;known=true;}nullable&=arg->nullable;}
            for(auto &arg:args)arg=cast_expression(arg,t);
            return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,t,nullable,0,0,{}, {},0,std::move(args)});}
        if(e->kind==CSPARK_PG_COMPARE){require(args.size()==2,"comparison arity");return comparison_expression(text(e->value),args[0],args[1]);}
        if(e->kind==CSPARK_PG_AND || e->kind==CSPARK_PG_OR)return boolean_expression(e->kind==CSPARK_PG_AND?ExpressionKind::And:ExpressionKind::Or,args);
        if(e->kind==CSPARK_PG_IS_NULL || e->kind==CSPARK_PG_IS_NOT_NULL){require(args.size()==1,"NULL test arity");return null_test_expression(args[0],e->kind==CSPARK_PG_IS_NOT_NULL);}
        throw std::invalid_argument("unsupported operator expression");
    }
    View append(LocalPlanNode node,std::map<std::string,uint32_t> fields) {
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::SmallInt)graph().version=std::max<uint32_t>(graph().version,21);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::Float)graph().version=std::max<uint32_t>(graph().version,22);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::Uuid)graph().version=std::max<uint32_t>(graph().version,40);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::Blob)graph().version=std::max<uint32_t>(graph().version,41);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::Timestamp)graph().version=std::max<uint32_t>(graph().version,42);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::Time)graph().version=std::max<uint32_t>(graph().version,43);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::TinyInt)graph().version=std::max<uint32_t>(graph().version,44);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::UTinyInt)graph().version=std::max<uint32_t>(graph().version,44);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::USmallInt)graph().version=std::max<uint32_t>(graph().version,44);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::UInteger)graph().version=std::max<uint32_t>(graph().version,44);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::UBigInt)graph().version=std::max<uint32_t>(graph().version,44);
        for(const auto &field:node.schema)if(field.type.kind==TypeKind::TimestampTz)graph().version=std::max<uint32_t>(graph().version,43);
        try {validate_schema(node.schema);} catch(const std::exception &e) {
            std::string details=operator_contract(node.kind).name;
            for(const auto &f:node.schema)details+=" "+std::to_string(f.id)+":"+f.name;
            throw std::invalid_argument(details+": "+e.what());
        }
        node.id=next_++;View result{node.id,node.schema,std::move(fields)};graph().nodes.push_back(std::move(node));return result;
    }
    View filter(View child,const CsparkPgExpr *predicate,bool aggregate_result=false) {
        if(!predicate)return child;
        LocalPlanNode n;n.kind=LocalNodeKind::Filter;n.children={child.node};n.schema=child.schema;n.predicate=expression(predicate,{child},0,aggregate_result);
        return append(std::move(n),child.fields);
    }
    // PG owns display labels; storage fields must remain unambiguous. Keep
    // ordinary names and reserve every original name before generating one.
    void unique_output_names(Schema &schema) {
        std::set<std::string> reserved,seen;
        for(const auto &field:schema)reserved.insert(field.name);
        for(auto &field:schema)if(!seen.insert(field.name).second){
            auto name="__result_f"+std::to_string(field.id);
            while(reserved.count(name))name+="_";
            reserved.insert(name);field.name=std::move(name);
        }
    }
    View project(const CsparkPgOperator &op,const std::vector<View> &children,LocalNodeKind kind=LocalNodeKind::Project,bool aggregate_result=false) {
        if(!op.outputs && kind==LocalNodeKind::Project && children.size()==1 && !op.final_output)return children[0];
        LocalPlanNode n;n.kind=kind;for(const auto &v:children)n.children.push_back(v.node);
        if(kind==LocalNodeKind::InnerJoin){
            if(op.predicate)n.predicate=expression(op.predicate,children);
            else {n.kind=LocalNodeKind::NestedLoopJoin;graph().version=std::max<uint32_t>(graph().version,4);}
        }
        std::map<std::string,uint32_t> fields;
        if(!op.outputs && kind==LocalNodeKind::InnerJoin) {
            for(uint32_t side=0;side<children.size();++side)for(const auto &f:children[side].schema){
                uint32_t id=n.schema.size()+1;auto output=f;output.id=id;output.name="__join"+std::to_string(next_)+"_f"+std::to_string(id);
                n.schema.push_back(output);n.expressions.push_back(column(children[side],f.id,side));
                for(const auto &entry:children[side].fields)if(entry.second==f.id)fields.emplace(entry.first,id);
            }
            return append(std::move(n),std::move(fields));
        }
        require(op.outputs && op.outputs<=10000 && op.target,"operator output dimensions");
        for(uint32_t i=0;i<op.outputs;++i){auto e=expression(op.target[i].expression,children,0,aggregate_result);const auto id=i+1;
            auto name=op.final_output?text(op.target[i].name):"__n"+std::to_string(next_)+"_f"+std::to_string(id);
            n.schema.push_back({id,name,e->type,e->nullable});n.expressions.push_back(e);fields.emplace(signature(op.target[i].expression),id);}
        if(op.final_output)unique_output_names(n.schema);
        std::function<bool(const Expression &)> pending=[&](const Expression &e){
            if(is_bound_marker(e))return true;
            for(const auto &child:e->children)if(pending(child))return true;
            return false;
        };
        if(kind==LocalNodeKind::InnerJoin && !correlated_.empty() && std::any_of(n.expressions.begin(),n.expressions.end(),pending)) {
            // PG Join targetlists also perform projection. Export that
            // projection separately so unresolved scalar consumption is unary;
            // no subquery relation is rewritten here.
            require(!n.predicate || !pending(*n.predicate),"unresolved scalar in Join predicate");
            LocalPlanNode joined;joined.kind=n.kind;joined.children=n.children;joined.predicate=n.predicate;
            std::map<std::pair<uint32_t,uint32_t>,uint32_t> positions;
            std::set<std::pair<uint32_t,uint32_t>> required;
            std::function<void(const Expression &)> references=[&](const Expression &e) {
                if(e->kind==ExpressionKind::Column)required.emplace(e->relation_id,e->column_id);
                for(const auto &child:e->children)references(child);
            };
            for(const auto &e:n.expressions)references(e);
            for(uint32_t side=0;side<children.size();++side)for(const auto &field:children[side].schema)if(required.count({side,field.id})) {
                auto output=field;output.id=joined.schema.size()+1;output.name="__join"+std::to_string(next_)+"_f"+std::to_string(output.id);
                positions.emplace(std::make_pair(side,field.id),output.id);joined.schema.push_back(output);
                joined.expressions.push_back(column(children[side],field.id,side));
            }
            if(joined.schema.empty()){joined.schema={{1,"__join_present",{},false}};joined.expressions={integer_expression(1)};}
            const auto input=append(std::move(joined),{});
            std::function<Expression(const Expression &)> rebind=[&](const Expression &e)->Expression {
                if(e->kind==ExpressionKind::Column)return column(input,positions.at({e->relation_id,e->column_id}),0);
                auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(rebind(child));
                return std::make_shared<const BoundExpression>(std::move(value));
            };
            for(auto &e:n.expressions)e=rebind(e);
            n.kind=LocalNodeKind::Project;n.children={input.node};n.predicate.reset();
        }
        return append(std::move(n),std::move(fields));
    }
    View outer_join(const CsparkPgOperator &op,std::vector<View> children,LocalNodeKind kind) {
        require(children.size()==2,"outer Join children");if(kind==LocalNodeKind::LeftSemiJoin)graph().version=std::max<uint32_t>(graph().version,14);graph().version=std::max<uint32_t>(graph().version,5);
        const bool anti=kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftAntiJoin || kind==LocalNodeKind::RightAntiJoin;
        const uint32_t keep=kind==LocalNodeKind::RightAntiJoin?1:0;
        LocalPlanNode joined;joined.kind=kind;joined.children={children[0].node,children[1].node};
        if(op.predicate)joined.predicate=expression(op.predicate,children);
        for(uint32_t side=0;side<2;++side)if(kind!=LocalNodeKind::LeftSemiJoin && (kind==LocalNodeKind::FullJoin || ((kind==LocalNodeKind::LeftJoin || kind==LocalNodeKind::LeftAntiJoin)?side==1:side==0)))
            for(auto &field:children[side].schema)field.nullable=true;
        std::map<std::pair<uint32_t,uint32_t>,uint32_t> positions;
        std::map<std::string,uint32_t> fields;
        for(uint32_t side=0;side<2;++side)for(const auto &field:children[side].schema){
            if(anti && side!=keep)continue;
            auto output=field;output.id=joined.schema.size()+1;output.name="__outer"+std::to_string(next_)+"_"+std::to_string(output.id);
            joined.schema.push_back(output);joined.expressions.push_back(column(children[side],field.id,side));
            positions.emplace(std::make_pair(side,field.id),output.id);
            for(const auto &entry:children[side].fields)if(entry.second==field.id)fields.emplace(entry.first,output.id);
        }
        auto result=append(std::move(joined),std::move(fields));
        std::function<Expression(const Expression &)> remap=[&](const Expression &e)->Expression {
            if(e->kind==ExpressionKind::Column){
                if(anti && e->relation_id!=keep)return null_expression(e->type);
                return column(result,positions.at({e->relation_id,e->column_id}),0);
            }
            auto copy=*e;copy.children.clear();for(const auto &child:e->children)copy.children.push_back(remap(child));
            return std::make_shared<const BoundExpression>(std::move(copy));
        };
        if(op.post_predicate){
            LocalPlanNode filter;filter.kind=LocalNodeKind::Filter;filter.children={result.node};filter.schema=result.schema;
            filter.predicate=remap(expression(op.post_predicate,children));result=append(std::move(filter),result.fields);
        }
        if(!op.outputs)return result;
        require(op.outputs<=10000 && op.target,"outer Join output dimensions");
        LocalPlanNode project;project.kind=LocalNodeKind::Project;project.children={result.node};fields.clear();
        for(uint32_t i=0;i<op.outputs;++i){
            auto value=remap(expression(op.target[i].expression,children));const auto id=i+1;
            auto name=op.final_output?text(op.target[i].name):"__n"+std::to_string(next_)+"_f"+std::to_string(id);
            project.schema.push_back({id,name,value->type,value->nullable});project.expressions.push_back(value);fields.emplace(signature(op.target[i].expression),id);
        }
        if(op.final_output)unique_output_names(project.schema);
        return append(std::move(project),std::move(fields));
    }
    View set_operation(const CsparkPgOperator &op,const std::vector<View> &children,LocalNodeKind kind=LocalNodeKind::UnionAll) {
        if(kind!=LocalNodeKind::UnionAll){require(children.size()==2,"set operation children");graph().version=std::max<uint32_t>(graph().version,6);}
        require(children.size()>=1 && op.outputs && op.outputs<=10000 && op.target && !op.predicate,"UNION ALL dimensions");
        Schema schema;
        for(uint32_t i=0;i<op.outputs;++i) {
            require(children[0].schema.size()==op.outputs,"UNION ALL width");
            auto type=children[0].schema[i].type;bool nullable=false;
            for(const auto &child:children) {
                require(child.schema.size()==op.outputs,"UNION ALL branch width");
                type=union_type(type,child.schema[i].type);nullable|=child.schema[i].nullable;
            }
            schema.push_back({i+1,"__union"+std::to_string(next_)+"_f"+std::to_string(i+1),type,nullable});
        }
        LocalPlanNode united;united.kind=kind;united.schema=schema;
        std::vector<View> aligned;
        for(const auto &child:children) {
            LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children={child.node};projection.schema=schema;
            for(uint32_t i=0;i<op.outputs;++i)projection.expressions.push_back(cast_expression(column(child,child.schema[i].id,0),schema[i].type));
            aligned.push_back(append(std::move(projection),{}));united.children.push_back(aligned.back().node);
        }
        auto result=children.size()==1?aligned[0]:append(std::move(united),{});
        // Append's output is positional, independent of any branch's aliases.
        for(uint32_t i=0;i<op.outputs;++i)result.fields.emplace(signature(op.target[i].expression),schema[i].id);
        return result;
    }
    View window(const CsparkPgOperator &op,const View &child,LocalNodeKind kind) {
        const bool rank=kind==LocalNodeKind::WindowRank;
        require(!op.predicate && (!op.orders || op.order) && op.outputs && op.target && op.groups<=10000 && (!op.groups || op.group),"window dimensions");
        graph().version=std::max<uint32_t>(graph().version,7);LocalPlanNode n;n.kind=kind;n.children={child.node};n.schema=child.schema;
        require(op.frame_initialization_only>=0 && op.frame_initialization_only<=1,"frame initialization descriptor");n.frame_initialization_only=op.frame_initialization_only;
        if(n.frame_initialization_only)graph().version=std::max<uint32_t>(graph().version,65);
        if(op.has_rows_frame){
            require(kind==LocalNodeKind::WindowRows || n.frame_initialization_only,"ROWS frame on non-ROWS descriptor");graph().version=std::max<uint32_t>(graph().version,19);
            n.rows_frame=LocalRowsFrame{static_cast<LocalWindowBoundary>(op.frame_start),static_cast<LocalWindowBoundary>(op.frame_end),op.frame_start_offset,op.frame_end_offset,bool(op.frame_groups)};
            if(op.range_start_offset)n.rows_frame->start_expression=expression(op.range_start_offset,{});
            if(op.range_end_offset)n.rows_frame->end_expression=expression(op.range_end_offset,{});
            if(n.rows_frame->start_expression || n.rows_frame->end_expression)graph().version=std::max<uint32_t>(graph().version,65);
        }
        require(op.frame_groups<=1 && op.frame_exclusion<=3,"window frame metadata");
        if(op.has_range_frame){
            LocalRangeFrame frame;frame.start=static_cast<LocalWindowBoundary>(op.frame_start);frame.end=static_cast<LocalWindowBoundary>(op.frame_end);
            if(op.range_start_offset)frame.start_offset=expression(op.range_start_offset,{});
            if(op.range_end_offset)frame.end_offset=expression(op.range_end_offset,{});
            std::function<LocalCalendarOffset(const CsparkPgCalendarOffset *,unsigned)> calendar_tree=[&](const CsparkPgCalendarOffset *offset,unsigned depth){
                require(offset && depth<64 && offset->operation<=6 && offset->arguments<=2 && (!offset->arguments || offset->args),"calendar expression descriptor");
                LocalCalendarOffset value{offset->months,offset->days,offset->micros,offset->infinity};value.operation=offset->operation;
                if(value.operation)graph().version=std::max<uint32_t>(graph().version,64);
                if(offset->factor)value.factor=expression(offset->factor,{});
                for(uint32_t i=0;i<offset->arguments;++i)value.arguments.push_back(calendar_tree(offset->args[i],depth+1));return value;
            };
            auto calendar=[&](const CsparkPgCalendarOffset *offset)->std::optional<LocalCalendarOffset>{if(!offset)return {};return calendar_tree(offset,0);};
            frame.start_calendar=calendar(op.range_start_calendar);frame.end_calendar=calendar(op.range_end_calendar);
            const bool temporal=frame.start_calendar || frame.end_calendar;
            n.range_frame=std::move(frame);graph().version=std::max<uint32_t>(graph().version,temporal?59:55);
        }
        n.window_exclusion=static_cast<LocalWindowExclusion>(op.frame_exclusion);
        if(op.frame_groups || op.frame_exclusion)graph().version=std::max<uint32_t>(graph().version,48);
        for(uint32_t i=0;i<op.groups;++i)n.expressions.push_back(expression(op.group[i],{child}));
        if(kind==LocalNodeKind::WindowRows || kind==LocalNodeKind::WindowRange || (!rank && op.orders))graph().version=std::max<uint32_t>(graph().version,10);
        if(rank)graph().version=std::max<uint32_t>(graph().version,9);
        for(uint32_t i=0;i<op.orders;++i)n.sort_keys.push_back({expression(op.order[i].expression,{child}),bool(op.order[i].descending),bool(op.order[i].nulls_first)});
        if(n.range_frame && (n.range_frame->start_offset || n.range_frame->end_offset) && n.sort_keys.size()==1 && (n.sort_keys[0].expression->type.kind==TypeKind::Float || n.sort_keys[0].expression->type.kind==TypeKind::Double))graph().version=std::max<uint32_t>(graph().version,56);
        if(n.range_frame && (n.range_frame->start_calendar || n.range_frame->end_calendar) && n.sort_keys.size()==1 && n.sort_keys[0].expression->type.kind==TypeKind::Time)graph().version=std::max<uint32_t>(graph().version,60);
        if(n.range_frame && (n.range_frame->start_calendar || n.range_frame->end_calendar) && n.sort_keys.size()==1 && n.sort_keys[0].expression->type.kind==TypeKind::TimestampTz)graph().version=std::max<uint32_t>(graph().version,62);
        struct Ranking {std::string key;LocalNodeKind kind;ColumnField field;};
        auto fields=child.fields;std::vector<Ranking> rankings;
        std::vector<ColumnField> offset_fields,value_fields;
        std::set<std::string> window_keys;
        uint32_t next_field=0;for(const auto &f:n.schema)next_field=std::max(next_field,f.id);
        std::function<void(const CsparkPgExpr *)> collect=[&](const CsparkPgExpr *e){
            const auto key=signature(e);if(e->kind==CSPARK_PG_WINDOW){
                const auto name=text(e->value);
                const bool own_value=name=="lag" || name=="lead" || name=="first_value" || name=="last_value" || name=="nth_value";
                // PG winrefs are query-local. A nested query may reuse both
                // the ref and the child ordinal: deduplicate only this node.
                if(own_value?!window_keys.insert(key).second:fields.count(key))return;
                require(e->relation==op.window_ref,"window scope mismatch");
                if(name=="lag" || name=="lead"){
                    auto w=offset_window(e,{child});const auto id=++next_field;
                    offset_fields.push_back({id,"__offset"+std::to_string(id),w.value->type,true});
                    n.window_offsets.push_back(std::move(w));fields[key]=id;return;
                }
                if(name=="first_value" || name=="last_value" || name=="nth_value" || name=="ntile"){
                    auto w=value_window(e,{child});const auto id=++next_field;
                    value_fields.push_back({id,"__value"+std::to_string(id),w.value->type,true});
                    n.window_values.push_back(std::move(w));fields[key]=id;return;
                }
                if(name=="rank" || name=="dense_rank" || name=="row_number" || name=="percent_rank" || name=="cume_dist"){
                    require(!e->children,"unsupported ranking function");
                    const auto id=++next_field;
                    const auto kind=name=="percent_rank"?LocalNodeKind::WindowPercentRank:name=="cume_dist"?LocalNodeKind::WindowCumeDist:name=="dense_rank"?LocalNodeKind::WindowDenseRank:name=="row_number"?LocalNodeKind::WindowRowNumber:LocalNodeKind::WindowRank;
                    rankings.push_back({key,kind,{id,"__rank"+std::to_string(id),ranking_type(kind),false}});
                    if(ranking_type(kind).kind==TypeKind::Double)graph().version=std::max<uint32_t>(graph().version,46);
                    if(name!="rank")graph().version=std::max<uint32_t>(graph().version,11);
                    fields.emplace(key,id);return;
                }
                const bool star=name=="count_star",count=star || name=="count",pair_statistical=pair_statistical_name(name);
                require(pair_statistical || count || name=="var_samp" || name=="var_pop" || name=="stddev_pop" || name=="stddev_samp" || name=="avg" || name=="sum" || name=="min" || name=="max","unsupported whole-partition window function");
                if(name=="var_samp" || name=="var_pop" || name=="stddev_pop")graph().version=std::max<uint32_t>(graph().version,23);
                if(name=="stddev_samp")graph().version=std::max<uint32_t>(graph().version,10);
                if(name=="avg")graph().version=std::max<uint32_t>(graph().version,8);
                require(e->children<=10000 && (pair_statistical?e->children==2:count?(star?e->children==0:e->children>=1):e->children==1),"window aggregate arity");
                std::optional<Expression> argument;std::vector<Expression> arguments;
                if(!star && e->children==1)argument=expression(e->args[0],{child});
                if(e->children>=2){for(uint32_t i=0;i<e->children;++i){auto value=expression(e->args[i],{child});arguments.push_back(pair_statistical?cast_expression(value,{TypeKind::Double}):value);}graph().version=std::max<uint32_t>(graph().version,pair_statistical?pair_statistical_version(name):32);}
                const auto type=count?DataType{}:(pair_statistical_name(name) || name=="avg" || name=="stddev_samp" || name=="var_samp" || name=="var_pop" || name=="stddev_pop")?DataType{TypeKind::Double}:name=="sum"?sum_type((*argument)->type):(*argument)->type;
                const auto id=++next_field;n.schema.push_back({id,"__window"+std::to_string(id),type,!count});
                n.aggregates.push_back({pair_statistical?pair_statistical_kind(name):star?LocalAggregateKind::CountStar:count?LocalAggregateKind::Count:name=="var_samp"?LocalAggregateKind::VarianceSamp:name=="var_pop"?LocalAggregateKind::VariancePop:name=="stddev_pop"?LocalAggregateKind::StddevPop:name=="stddev_samp"?LocalAggregateKind::StddevSamp:name=="avg"?LocalAggregateKind::Average:name=="sum"?LocalAggregateKind::Sum:name=="min"?LocalAggregateKind::Min:LocalAggregateKind::Max,argument,false,std::move(arguments)});
                fields.emplace(key,id);return;
            }
            for(uint32_t i=0;i<e->children;++i)collect(e->args[i]);
        };
        for(uint32_t i=0;i<op.outputs;++i)collect(op.target[i].expression);
        if(op.post_predicate)collect(op.post_predicate);
        require(rank?!rankings.empty():(!n.aggregates.empty() || !n.window_offsets.empty() || !n.window_values.empty()),"window has no owned expressions");
        View result;
        if(rank){
            result=child;auto mapped=child.fields;
            for(size_t i=0;i<rankings.size();++i){
                LocalPlanNode ranking;ranking.kind=rankings[i].kind;ranking.children={result.node};ranking.schema=result.schema;
                ranking.schema.push_back(rankings[i].field);ranking.expressions=n.expressions;ranking.sort_keys=n.sort_keys;
                mapped.emplace(rankings[i].key,ranking.schema.back().id);result=append(std::move(ranking),mapped);
            }
        }else {
            if(!rankings.empty())graph().version=std::max<uint32_t>(graph().version,18);
            for(const auto &ranking:rankings){n.window_rankings.push_back(ranking.kind);n.schema.push_back(ranking.field);}
            n.schema.insert(n.schema.end(),offset_fields.begin(),offset_fields.end());
            n.schema.insert(n.schema.end(),value_fields.begin(),value_fields.end());
            result=append(std::move(n),std::move(fields));
        }
        if(op.post_predicate)result=filter(result,op.post_predicate);
        return project(op,{result});
    }
    bool demand_safe_aggregate(const LocalAggregate &aggregate) {
        if(aggregate.kind==LocalAggregateKind::Count || aggregate.kind==LocalAggregateKind::CountStar ||
           aggregate.kind==LocalAggregateKind::Min || aggregate.kind==LocalAggregateKind::Max)return true;
        if(aggregate.kind!=LocalAggregateKind::Average || !aggregate.argument)return false;
        const auto &type=(*aggregate.argument)->type;
        // DuckDB 2.0.0 BindDecimalAvg uses a HUGEINT sum for INT32/INT64
        // decimals. Even UINT64_MAX inputs of magnitude < 10^18 fit in it.
        // INT16 decimals use an INT64 sum; wider decimals can overflow HUGEINT.
        // Argument expressions and the input relation are checked separately.
        return type.kind==TypeKind::Decimal && type.precision>=5 && type.precision<=18;
    }
    bool fallible_subgraph(uint32_t root,std::set<uint32_t> &seen){
        if(!seen.insert(root).second)return false;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});require(found!=graph().nodes.end(),"EXISTS input root");
        const auto &node=*found;
        if(node.kind==LocalNodeKind::IntegerSeries && !integer_series_cardinality(node))return true;
        if(node.kind==LocalNodeKind::ScalarSubquery || node.frame_initialization_only || (node.rows_frame && (node.rows_frame->start_expression || node.rows_frame->end_expression)) || (node.range_frame && (node.range_frame->start_calendar || node.range_frame->end_calendar)))return true;
        if(node.predicate && expression_requires_acceptance(*node.predicate))return true;
        for(const auto &value:node.expressions)if(expression_requires_acceptance(value))return true;
        for(const auto &key:node.sort_keys)if(expression_requires_acceptance(key.expression))return true;
        for(const auto &aggregate:node.aggregates){
            if(!demand_safe_aggregate(aggregate))return true;
            if(aggregate.argument && expression_requires_acceptance(*aggregate.argument))return true;
            for(const auto &arg:aggregate.arguments)if(expression_requires_acceptance(arg))return true;
        }
        for(const auto &w:node.window_offsets)for(const auto &arg:{w.value,w.offset,w.default_value})if(expression_requires_acceptance(arg))return true;
        for(const auto &w:node.window_values){
            if(expression_requires_acceptance(w.value))return true;
            if(w.index && ((*w.index)->kind!=ExpressionKind::Integer || (*w.index)->integer<=0))return true;
        }
        for(auto child:node.children)if(fallible_subgraph(child,seen))return true;
        return false;
    }
    Expression series_literal(const Expression &e,unsigned depth=0) {
        require(depth<64,"integer series argument depth");
        if(e->kind==ExpressionKind::Integer || e->kind==ExpressionKind::BooleanLiteral || e->kind==ExpressionKind::Null)return e;
        if(e->kind==ExpressionKind::Cast && e->children.size()==1){
            const auto source=e->children[0]->type,target=e->type;
            require(source==target || (target.kind==TypeKind::BigInt && (source.kind==TypeKind::Integer || source.kind==TypeKind::SmallInt)) || (target.kind==TypeKind::Integer && source.kind==TypeKind::SmallInt),"integer series only permits lossless argument widening");
            return series_literal(e->children[0],depth+1);
        }
        auto boolean=[](bool value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},int64_t(value),{}});};
        if(e->kind==ExpressionKind::Compare && e->children.size()==2){
            auto left=series_literal(e->children[0],depth+1),right=series_literal(e->children[1],depth+1);
            if(left->kind==ExpressionKind::Null || right->kind==ExpressionKind::Null)return null_expression({TypeKind::Boolean});
            require((left->kind==ExpressionKind::Integer || left->kind==ExpressionKind::BooleanLiteral) && (right->kind==ExpressionKind::Integer || right->kind==ExpressionKind::BooleanLiteral),"integer series comparison domain");
            const auto a=left->integer,b=right->integer;const auto &op=e->name;
            require(op=="=" || op=="<>" || op=="<" || op=="<=" || op==">" || op==">=","integer series comparison operator");
            return boolean(op=="="?a==b:op=="<>"?a!=b:op=="<"?a<b:op=="<="?a<=b:op==">"?a>b:a>=b);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="distinct_from" && e->children.size()==2){
            auto left=series_literal(e->children[0],depth+1),right=series_literal(e->children[1],depth+1);
            require((left->kind==ExpressionKind::BooleanLiteral || left->kind==ExpressionKind::Null) && (right->kind==ExpressionKind::BooleanLiteral || right->kind==ExpressionKind::Null),"integer series Boolean test domain");
            if(left->kind==ExpressionKind::Null || right->kind==ExpressionKind::Null)return boolean(left->kind!=right->kind);
            return boolean(left->integer!=right->integer);
        }
        if(e->kind==ExpressionKind::And || e->kind==ExpressionKind::Or){bool unknown=false;
            for(const auto &child:e->children){auto value=series_literal(child,depth+1);require(value->kind==ExpressionKind::BooleanLiteral || value->kind==ExpressionKind::Null,"integer series Boolean domain");
                if(value->kind==ExpressionKind::Null)unknown=true;
                else if((e->kind==ExpressionKind::And && !value->integer) || (e->kind==ExpressionKind::Or && value->integer))return boolean(value->integer!=0);
            }return unknown?null_expression(DataType{TypeKind::Boolean}):boolean(e->kind==ExpressionKind::And);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="not" && e->children.size()==1){auto value=series_literal(e->children[0],depth+1);
            require(value->kind==ExpressionKind::BooleanLiteral || value->kind==ExpressionKind::Null,"integer series NOT domain");
            return value->kind==ExpressionKind::Null?null_expression(DataType{TypeKind::Boolean}):boolean(!value->integer);
        }
        if(e->kind==ExpressionKind::Scalar && (e->name=="greatest" || e->name=="least")){
            Expression selected;for(const auto &child:e->children){auto value=series_literal(child,depth+1);if(value->kind==ExpressionKind::Null)continue;
                require(value->kind==ExpressionKind::Integer,"integer series extremum domain");
                if(!selected || (e->name=="greatest"?value->integer>selected->integer:value->integer<selected->integer))selected=value;
            }return selected?selected:null_expression(e->type);
        }
        if(e->kind==ExpressionKind::Scalar && e->name=="null_if" && e->children.size()==2){
            auto left=series_literal(e->children[0],depth+1),right=series_literal(e->children[1],depth+1);
            require((left->kind==ExpressionKind::Integer || left->kind==ExpressionKind::Null) && (right->kind==ExpressionKind::Integer || right->kind==ExpressionKind::Null),"integer series NULLIF domain");
            return left->kind!=ExpressionKind::Null && right->kind!=ExpressionKind::Null && left->integer==right->integer?null_expression(e->type):left;
        }
        if(e->kind==ExpressionKind::Coalesce){for(const auto &child:e->children){auto value=series_literal(child,depth+1);if(value->kind!=ExpressionKind::Null)return value;}return null_expression(e->type);}
        if(e->kind==ExpressionKind::Case){for(size_t i=0;i+1<e->children.size();i+=2){auto condition=series_literal(e->children[i],depth+1);
                require(condition->kind==ExpressionKind::BooleanLiteral || condition->kind==ExpressionKind::Null,"integer series CASE condition");
                if(condition->kind==ExpressionKind::BooleanLiteral && condition->integer)return series_literal(e->children[i+1],depth+1);
            }return series_literal(e->children.back(),depth+1);}
        if((e->kind==ExpressionKind::IsNull || e->kind==ExpressionKind::IsNotNull) && e->children.size()==1){auto value=series_literal(e->children[0],depth+1);return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},int64_t((value->kind==ExpressionKind::Null)==(e->kind==ExpressionKind::IsNull)),{}});}
        throw std::invalid_argument("integer series requires a pure bound argument");
    }
    bool has_deferred_check(const Expression &e) {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
        for(const auto &child:e->children)if(has_deferred_check(child))return true;return false;
    }
    void limit_deferred_values() {
        // At most one empty-input filter per existing LIMIT. Keep node references
        // stable while appending those ordinary relational nodes.
        graph().nodes.reserve(graph().nodes.size()*2);
        std::vector<uint32_t> limits;
        std::map<uint32_t,LocalPlanNode *> nodes;std::map<uint32_t,unsigned> consumers;
        for(const auto &node:graph().nodes)if(node.kind==LocalNodeKind::Limit && node.limit)limits.push_back(node.id);
        for(auto &node:graph().nodes){nodes.emplace(node.id,&node);for(auto child:node.children)++consumers[child];}
        const std::set<uint32_t> shared(plan_.graph->shared_roots.begin(),plan_.graph->shared_roots.end());
        for(const auto &output:graph().outputs)++consumers[output.node];for(auto id:shared)++consumers[id];
        std::function<bool(uint32_t,std::set<uint32_t> &)> contains=[&](uint32_t id,std::set<uint32_t> &seen){
            if(shared.count(id) || !seen.insert(id).second)return false;
            if(deferred_values_.count(id))return true;for(auto child:nodes.at(id)->children)if(contains(child,seen))return true;return false;
        };
        for(auto limit_id:limits){
            const auto &limit=*nodes.at(limit_id);
            auto id=limit.children[0];bool found=false,complete=false;
            while(!shared.count(id) && consumers[id]==1){auto &node=*nodes.at(id);
                if(deferred_values_.count(id)){
                    if(*limit.limit==0){
                        require(node.children.size()==1,"deferred scalar VALUES input");
                        LocalPlanNode empty;empty.kind=LocalNodeKind::Filter;empty.children=node.children;
                        empty.schema=nodes.at(node.children[0])->schema;empty.predicate=comparison_expression("=",integer_expression(0),integer_expression(1));
                        auto filtered=append(std::move(empty),{});node.children={filtered.node};
                        nodes.emplace(filtered.node,&graph().nodes.back());deferred_values_.erase(id);found=true;break;
                    }
                    const auto count=*limit.limit>UINT64_MAX-limit.offset?UINT64_MAX:*limit.limit+limit.offset;const auto rows=node.expressions.size()/node.schema.size();
                    if(!complete && count<rows)node.expressions.resize(size_t(count)*node.schema.size());
                    bool remaining=false;for(const auto &e:node.expressions)remaining|=has_deferred_check(e);
                    if(!remaining)deferred_values_.erase(id);found=true;break;
                }
                if(node.children.size()!=1)break;
                if(node.kind==LocalNodeKind::Sort)complete=true;
                else if(node.kind!=LocalNodeKind::Project)break;
                id=node.children[0];
            }
            if(!found){std::set<uint32_t> seen;require(!contains(limit.children[0],seen),"deferred scalar VALUES requires a complete, sorted or simple prefix consumer");}
        }
    }
    Expression without_deferred_check(const Expression &e) {
        if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return null_expression(e->type);
        auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(without_deferred_check(child));return std::make_shared<const BoundExpression>(std::move(value));
    }
    void limit_scalar_projections() {
        // The cardinality guard belongs to the requested output rows. A global
        // prefix before its Project also protects partitioned source chunks;
        // limiting only the final native result would evaluate too many rows.
        graph().nodes.reserve(graph().nodes.size()*2);
        std::map<uint32_t,LocalPlanNode *> nodes;std::map<uint32_t,unsigned> consumers;
        std::vector<uint32_t> limits;
        for(auto &node:graph().nodes){nodes.emplace(node.id,&node);for(auto child:node.children)++consumers[child];
            if(node.kind==LocalNodeKind::Limit && node.limit && *node.limit)limits.push_back(node.id);}
        const std::set<uint32_t> shared(plan_.graph->shared_roots.begin(),plan_.graph->shared_roots.end());
        for(const auto &output:graph().outputs)++consumers[output.node];for(auto id:shared)++consumers[id];
        for(auto limit_id:limits){const auto &limit=*nodes.at(limit_id);auto current=limit.children[0];LocalPlanNode *project=nullptr;bool sorted_above=false;
            for(unsigned depth=0;depth<64;++depth){auto &node=*nodes.at(current);
                if(shared.count(current) || consumers[current]!=1)break;
                if(node.kind==LocalNodeKind::Sort && node.children.size()==1){sorted_above=true;current=node.children[0];continue;}
                if(node.kind==LocalNodeKind::Project && node.children.size()==1){
                    for(const auto &value:node.expressions)if(has_deferred_check(value)){project=&node;break;}
                    current=node.children[0];continue;
                }
                if(node.kind==LocalNodeKind::Filter && node.children.size()==1){
                    require(!node.predicate || !has_deferred_check(*node.predicate),"finite scalar-subquery predicate requires demand-sensitive filtering");
                    // A Filter above a scalar Project needs a row mask, not
                    // the unfiltered prefix. Keep that unresolved shape fenced.
                    {std::set<uint32_t> seen;
                        std::function<bool(uint32_t)> guarded=[&](uint32_t id){if(!seen.insert(id).second || shared.count(id))return false;const auto &n=*nodes.at(id);
                            for(const auto &value:n.expressions)if(has_deferred_check(value))return true;
                            for(auto child:n.children)if(guarded(child))return true;return false;};
                        require(!guarded(node.children[0]),"finite filtered scalar projection requires a consumer row mask");
                    }
                }
                // A Sort/aggregate/window/Join below the projection retains
                // its own complete domain. A Sort above it must still evaluate
                // all projected keys/values, so never move across that boundary.
                break;
            }
            if(!project)continue;
            // A sorted prefix must precede the demand-check projection.
            // Recover that position only with a proof for the fields/errors.
            if(sorted_above && nodes.at(project->children[0])->kind!=LocalNodeKind::Sort){
                // Internal demand checks may be placed below a key-only Sort
                // by PG. Commute only that exclusive, predicate-free Project;
                // other failures and guarded sort keys retain their full domain.
                if(project->predicate)continue;
                std::function<bool(const Expression &)> deferred_only=[&](const Expression &e){
                    for(const auto &child:e->children)if(!deferred_only(child))return false;
                    if(e->kind==ExpressionKind::Scalar && (e->name=="__cspark_scalar_value" || e->name=="__cspark_slice_bounds" || e->name=="__cspark_deferred_error"))return true;
                    auto probe=*e;probe.children.clear();for(const auto &child:e->children)probe.children.push_back(null_expression(child->type));
                    return !expression_requires_acceptance(std::make_shared<const BoundExpression>(std::move(probe)));
                };
                bool safe=true;for(const auto &value:project->expressions)safe&=deferred_only(value);if(!safe)continue;
                LocalPlanNode *sort=nullptr;for(auto &candidate:graph().nodes)if(candidate.kind==LocalNodeKind::Sort && candidate.children.size()==1 && candidate.children[0]==project->id && consumers[candidate.id]==1 && !shared.count(candidate.id)){sort=&candidate;break;}
                if(!sort)continue;
                std::function<Expression(const Expression &)> remap=[&](const Expression &e)->Expression{
                    if(e->kind==ExpressionKind::Column){
                        if(e->relation_id!=0){safe=false;return e;}
                        for(size_t i=0;i<project->schema.size();++i)if(project->schema[i].id==e->column_id)return project->expressions.at(i);
                        safe=false;return e;
                    }
                    auto value=*e;value.children.clear();for(const auto &child:e->children)value.children.push_back(remap(child));return std::make_shared<const BoundExpression>(std::move(value));
                };
                auto order=sort->sort_keys;for(auto &key:order){key.expression=remap(key.expression);safe&=!expression_requires_acceptance(key.expression);}if(!safe)continue;
                const auto source=project->children[0],sort_id=sort->id,project_id=project->id;
                for(auto &node:graph().nodes)for(auto &child:node.children)if(child==sort_id)child=project_id;
                sort->children={source};sort->schema=nodes.at(source)->schema;sort->sort_keys=std::move(order);project->children={sort_id};
            }
            require(*limit.limit<=uint64_t(INT64_MAX)-limit.offset,"scalar projection prefix exceeds native signed row count");
            LocalPlanNode cap;cap.kind=LocalNodeKind::Limit;cap.children=project->children;cap.schema=nodes.at(cap.children[0])->schema;cap.limit=*limit.limit+limit.offset;
            auto prefix=append(std::move(cap),{});project->children={prefix.node};nodes.emplace(prefix.node,&graph().nodes.back());consumers[prefix.node]=1;
        }
    }
    bool at_most_one(uint32_t root,unsigned depth=0) {
        if(depth>=64)return false;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});
        require(found!=graph().nodes.end(),"parameter cardinality node");const auto &n=*found;
        if(n.kind==LocalNodeKind::Empty || n.kind==LocalNodeKind::ScalarSubquery)return true;
        if(n.kind==LocalNodeKind::IntegerSeries){const auto count=integer_series_cardinality(n);return count && *count<=1;}
        if(n.kind==LocalNodeKind::Values)return n.expressions.size()==n.schema.size() && (n.children.empty() || (n.children.size()==1 && at_most_one(n.children[0],depth+1)));
        if(n.kind==LocalNodeKind::Aggregate && n.expressions.empty())return true;
        if(n.kind==LocalNodeKind::Limit && n.limit && *n.limit<=1)return true;
        if(n.kind==LocalNodeKind::NestedLoopJoin && n.children.size()==2)return at_most_one(n.children[0],depth+1) && at_most_one(n.children[1],depth+1);
        if(n.kind==LocalNodeKind::LeftMarkJoin && n.children.size()==2)return at_most_one(n.children[0],depth+1);
        if((n.kind==LocalNodeKind::Project || n.kind==LocalNodeKind::Filter || n.kind==LocalNodeKind::Sort || n.kind==LocalNodeKind::Limit) && n.children.size()==1)return at_most_one(n.children[0],depth+1);
        return false;
    }
    bool demand_safe_relation(uint32_t root,std::set<uint32_t> &seen) {
        if(!seen.insert(root).second)return true;
        const auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});require(found!=graph().nodes.end(),"parameter safety node");const auto &n=*found;
        switch(n.kind){
        case LocalNodeKind::IntegerSeries:if(!integer_series_cardinality(n))return false;break;
        case LocalNodeKind::Input:case LocalNodeKind::Empty:case LocalNodeKind::Values:case LocalNodeKind::Project:case LocalNodeKind::Filter:case LocalNodeKind::Sort:case LocalNodeKind::Limit:case LocalNodeKind::NestedLoopJoin:case LocalNodeKind::LeftMarkJoin:case LocalNodeKind::InnerJoin:case LocalNodeKind::LeftJoin:case LocalNodeKind::RightJoin:case LocalNodeKind::FullJoin:
        case LocalNodeKind::LeftSemiJoin:case LocalNodeKind::LeftAntiJoin:case LocalNodeKind::RightAntiJoin:case LocalNodeKind::UnionAll:case LocalNodeKind::Intersect:case LocalNodeKind::IntersectAll:case LocalNodeKind::Except:case LocalNodeKind::ExceptAll:break;
        case LocalNodeKind::ScalarSubquery:if(n.children.size()!=1 || !at_most_one(n.children[0]))return false;break;
        case LocalNodeKind::Aggregate:case LocalNodeKind::GroupingSets:
            for(const auto &aggregate:n.aggregates)if(!demand_safe_aggregate(aggregate))return false;
            break;
        default:return false;
        }
        if(n.predicate && expression_requires_acceptance(*n.predicate))return false;
        for(const auto &e:n.expressions)if(expression_requires_acceptance(e))return false;
        for(const auto &key:n.sort_keys)if(expression_requires_acceptance(key.expression))return false;
        for(const auto &a:n.aggregates){if(a.argument && expression_requires_acceptance(*a.argument))return false;for(const auto &e:a.arguments)if(expression_requires_acceptance(e))return false;}
        for(auto child:n.children)if(!demand_safe_relation(child,seen))return false;
        return true;
    }
    Expression truth_only_predicate(const Expression &value) {
        if(value->kind==ExpressionKind::And){std::vector<Expression> children;for(const auto &child:value->children)children.push_back(truth_only_predicate(child));return boolean_expression(ExpressionKind::And,children);}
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
        require(value->type==DataType{TypeKind::Boolean} && !expression_requires_acceptance(value),"truth-only single-side predicate requires a pure BOOLEAN");
        auto yes=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},1,{}});
        if(side(value,0))return comparison_expression("=",value,yes);
        if(side(value,1))return comparison_expression("=",yes,value);
        throw std::invalid_argument("truth-only mixed-side predicate requires conjunctive comparisons");
    }
    View attach_params(View child,const CsparkPgOperator &op,uint32_t ordinal=0,bool grouped=false) {
        std::map<uint32_t,const CsparkPgExpr *> needed;
        std::function<void(const CsparkPgExpr *,bool)> demand=[&](const CsparkPgExpr *e,bool conditional){
            if(!e || child.fields.count(signature(e)))return;
            if(e->kind==CSPARK_PG_EXEC_PARAM && conditional && fallible_exists_.count(e->slot))
                throw std::invalid_argument("conditional fallible EXISTS requires demand-sensitive subquery execution");
            if(e->kind==CSPARK_PG_EXEC_PARAM && conditional && fallible_scalars_.count(e->slot))
                throw std::invalid_argument("conditional fallible scalar producer requires deferred relation execution");
            for(uint32_t i=0;i<e->children;++i)demand(e->args[i],conditional || ((e->kind==CSPARK_PG_CASE || e->kind==CSPARK_PG_COALESCE) && i>0));
        };
        for(uint32_t i=0;i<op.outputs;++i)demand(op.target[i].expression,false);demand(op.predicate,false);demand(op.post_predicate,false);
        for(uint32_t i=0;i<op.groups;++i)demand(op.group[i],false);for(uint32_t i=0;i<op.orders;++i)demand(op.order[i].expression,false);
        // An aggregate/projection already represented by a field must not
        // reattach its input subqueries in the new output namespace.
        std::function<void(const CsparkPgExpr *)> collect=[&](const CsparkPgExpr *e){if(!e || child.fields.count(signature(e)))return;
            if(e->kind==CSPARK_PG_EXEC_PARAM && correlated_.count(e->slot))return;
            if(e->kind==CSPARK_PG_EXEC_PARAM){needed.emplace(e->slot,e);return;}
            for(uint32_t i=0;i<e->children;++i)collect(e->args[i]);};
        for(uint32_t i=0;i<op.outputs;++i)collect(op.target[i].expression);collect(op.predicate);collect(op.post_predicate);
        for(uint32_t i=0;i<op.groups;++i)collect(op.group[i]);for(uint32_t i=0;i<op.orders;++i)collect(op.order[i].expression);
        for(const auto &[id,e]:needed){const auto key=signature(e);if(child.fields.count(key))continue;
            const bool marked=marks_.count(id);require(marked || params_.count(id),"internal parameter has no owned producer");
            if(marked){std::set<uint32_t> sides;std::function<void(const CsparkPgExpr *)> refs=[&](const CsparkPgExpr *p){if(p->kind==CSPARK_PG_CHILD_COLUMN)sides.insert(p->relation);for(uint32_t j=0;j<p->children;++j)refs(p->args[j]);};refs(marks_.at(id).predicate);require(sides.size()<=1,"IN operand spans multiple operator children");if(!sides.empty() && *sides.begin()!=ordinal)continue;}
            else if(ordinal)continue;
            auto value=marked?marks_.at(id).input:params_.at(id);
            if(!used_params_.insert(id).second){
                // Separate consumers get independent pure subplans. No general
                // shared computation/cache or materialized CTE is introduced.
                std::map<uint32_t,uint32_t> copied;
                std::function<uint32_t(uint32_t)> clone=[&](uint32_t root){if(copied.count(root))return copied.at(root);
                    auto found=std::find_if(graph().nodes.begin(),graph().nodes.end(),[&](const auto &n){return n.id==root;});require(found!=graph().nodes.end(),"scalar clone root");auto node=*found;
                    for(auto &input:node.children)input=clone(input);auto copy=append(std::move(node),{});copied.emplace(root,copy.node);return copy.node;};
                value.node=clone(value.node);
            }
            if(marked){
                graph().version=std::max<uint32_t>(graph().version,15);LocalPlanNode join;join.kind=LocalNodeKind::LeftMarkJoin;join.children={child.node,value.node};join.schema=child.schema;
                uint32_t next=0;for(const auto &field:child.schema)next=std::max(next,field.id);++next;
                join.mark_true_only=marks_.at(id).true_only;if(join.mark_true_only)graph().version=std::max<uint32_t>(graph().version,66);
                join.schema.push_back({next,"__mark"+std::to_string(next_),{TypeKind::Boolean},!join.mark_true_only});mark_predicate_=true;mark_grouped_=grouped;mark_ordinal_=ordinal;if(marks_.at(id).predicate->kind==CSPARK_PG_NULL){
                    // A folded UNKNOWN predicate is false on empty RHS, UNKNOWN otherwise.
                    const auto right=column(value,value.schema[0].id,1);
                    join.predicate=comparison_expression("=",null_expression(right->type),right);
                }else join.predicate=expression(marks_.at(id).predicate,{child,value});mark_predicate_=false;mark_grouped_=false;
                if(join.mark_true_only)join.predicate=truth_only_predicate(*join.predicate);
                if((*join.predicate)->name!="=")graph().version=std::max<uint32_t>(graph().version,47);
                auto fields=child.fields;fields.emplace(key,next);child=append(std::move(join),std::move(fields));continue;
            }
            LocalPlanNode join;join.kind=LocalNodeKind::NestedLoopJoin;join.children={child.node,value.node};join.schema=child.schema;
            for(const auto &field:child.schema)join.expressions.push_back(column(child,field.id,0));
            uint32_t next=0;for(const auto &field:child.schema)next=std::max(next,field.id);++next;
            auto field=value.schema[0];field.id=next;field.name="__scalar"+std::to_string(next_);join.schema.push_back(field);join.expressions.push_back(column(value,value.schema[0].id,1));
            auto fields=child.fields;fields.emplace(key,next);
            if(deferred_params_.count(id)){
                require(value.schema.size()==2,"deferred scalar pair schema");auto count=value.schema[1];count.id=++next;count.name="__scalar_count"+std::to_string(next_);
                join.schema.push_back(count);join.expressions.push_back(column(value,value.schema[1].id,1));fields.emplace(key+"#scalar_count",next);
            }
            child=append(std::move(join),std::move(fields));
        }
        return child;
    }
    View aggregate(const CsparkPgOperator &op,const View &child) {
        LocalPlanNode n;n.kind=LocalNodeKind::Aggregate;n.children={child.node};std::map<std::string,uint32_t> fields;
        require(op.groups<=10000 && (!op.groups || op.group),"group dimensions");
        for(uint32_t i=0;i<op.groups;++i){auto e=expression(op.group[i],{child});auto id=i+1;n.expressions.push_back(e);n.schema.push_back({id,"__group"+std::to_string(id),e->type,e->nullable});fields.emplace(signature(op.group[i]),id);}
        if(op.grouping_sets){
            require(op.sets && op.grouping_sets<=10000,"grouping sets ABI");graph().version=std::max<uint32_t>(graph().version,12);n.kind=LocalNodeKind::GroupingSets;
            for(uint32_t i=0;i<op.grouping_sets;++i){const auto &set=op.sets[i];require(set.count<=op.groups && (!set.count || set.keys),"grouping set dimensions");
                std::vector<uint32_t> keys;for(uint32_t j=0;j<set.count;++j){require(set.keys[j]<op.groups,"grouping set key");keys.push_back(set.keys[j]);}n.grouping_sets.push_back(std::move(keys));}
            for(auto &field:n.schema)field.nullable=true;
        }
        // PG may remove constant/functionally determined grouping columns while
        // retaining their child slots in the output. Keep those values as keys:
        // expanding a proven group this way preserves its complete row domain.
        std::set<uint32_t> group_consumer_marks;
        std::function<void(const CsparkPgExpr *)> retain_group=[&](const CsparkPgExpr *e){
            if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){if(group_consumer_marks.insert(e->slot).second)retain_group(marks_.at(e->slot).predicate);return;}
            if(e->kind==CSPARK_PG_AGGREGATE)return;
            if(e->kind==CSPARK_PG_CHILD_COLUMN){const auto key=signature(e);if(!fields.count(key)){
                auto value=expression(e,{child});uint32_t id=n.schema.size()+1;
                n.expressions.push_back(value);n.schema.push_back({id,"__group"+std::to_string(id),value->type,value->nullable});fields.emplace(key,id);
            }return;}
            for(uint32_t i=0;i<e->children;++i)retain_group(e->args[i]);
        };
        if(!op.grouping_sets){for(uint32_t i=0;i<op.outputs;++i)retain_group(op.target[i].expression);
        if(op.predicate)retain_group(op.predicate);}
        std::map<std::string,uint32_t> states;
        auto state=[&](LocalAggregateKind kind,const CsparkPgExpr *source,std::optional<Expression> argument,bool distinct=false){
            const auto key=std::to_string(unsigned(kind))+(distinct?":distinct:":":")+(source?signature(source):"star");
            auto found=states.find(key);if(found!=states.end())return found->second;
            const bool count=kind==LocalAggregateKind::Count || kind==LocalAggregateKind::CountStar;
            require(count || bool(argument),"aggregate argument missing");
            auto type=count?DataType{}:(is_statistical_aggregate(kind) || kind==LocalAggregateKind::Average)?DataType{TypeKind::Double}:kind==LocalAggregateKind::Sum?sum_type((*argument)->type):(*argument)->type;
            auto id=uint32_t(n.schema.size()+1);n.schema.push_back({id,"__state"+std::to_string(id),type,!count});
            if(is_statistical_aggregate(kind) && (kind!=LocalAggregateKind::StddevSamp || distinct))graph().version=std::max<uint32_t>(graph().version,23);
            if(kind==LocalAggregateKind::Average)graph().version=std::max<uint32_t>(graph().version,4);
            if(distinct || kind==LocalAggregateKind::StddevSamp)graph().version=std::max<uint32_t>(graph().version,distinct && kind!=LocalAggregateKind::Count?17:3);
            n.aggregates.push_back({kind,argument,distinct});states.emplace(key,id);return id;
        };
        std::vector<const CsparkPgExpr *> grouping;
        std::map<std::string,std::pair<uint32_t,uint32_t>> averages;
        std::set<uint32_t> aggregate_consumer_marks;
        std::function<void(const CsparkPgExpr *)> collect=[&](const CsparkPgExpr *e){
            if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){if(aggregate_consumer_marks.insert(e->slot).second)collect(marks_.at(e->slot).predicate);return;}
            const auto key=signature(e);
            if(e->kind==CSPARK_PG_GROUPING){grouping.push_back(e);return;}
            if(e->kind==CSPARK_PG_AGGREGATE){
                if(fields.count(key))return;
                require(e->relation==op.window_ref,"window scope mismatch");
                auto name=text(e->value);LocalAggregate a;
                const bool filtered=name.size()>9 && name.substr(name.size()-9)=="_filtered";if(filtered)name.resize(name.size()-9);
                a.distinct=name.size()>9 && name.substr(name.size()-9)=="_distinct";if(a.distinct)name.resize(name.size()-9);
                require(e->children>=(filtered?1u:0u),"aggregate FILTER arity");
                const auto arguments=e->children-(filtered?1u:0u);
                const bool pair_statistical=pair_statistical_name(name);
                if(pair_statistical || (name=="count" && arguments>=2)){
                    require(pair_statistical?arguments==2:arguments<=10000,"multi-argument aggregate arity");a.kind=pair_statistical?pair_statistical_kind(name):LocalAggregateKind::Count;
                    std::optional<Expression> predicate;if(filtered){predicate=expression(e->args[e->children-1],{child});require((*predicate)->type==DataType{TypeKind::Boolean},"aggregate FILTER requires BOOLEAN");}
                    for(uint32_t i=0;i<arguments;++i){auto value=expression(e->args[i],{child});if(pair_statistical)value=cast_expression(value,{TypeKind::Double});if(predicate)value=case_expression({*predicate,value,null_expression(value->type)});a.arguments.push_back(value);}
                    graph().version=std::max<uint32_t>(graph().version,pair_statistical?pair_statistical_version(name):31);
                    auto id=uint32_t(n.schema.size()+1);n.schema.push_back({id,"__state"+std::to_string(id),pair_statistical?DataType{TypeKind::Double}:DataType{},pair_statistical});n.aggregates.push_back(std::move(a));fields.emplace(key,id);return;
                }
                require(arguments==(name=="count_star"?0u:1u),"aggregate arity");
                if(arguments)a.argument=expression(e->args[0],{child});
                if(filtered){
                    auto predicate=expression(e->args[e->children-1],{child});require(predicate->type==DataType{TypeKind::Boolean},"aggregate FILTER requires BOOLEAN");
                    auto value=name=="count_star"?integer_expression(1):*a.argument;
                    a.argument=case_expression({predicate,value,null_expression(value->type)});
                    if(name=="count_star")name="count";
                }
                // FILTER is part of state identity even when the argument matches.
                const auto *source=filtered?e:arguments?e->args[0]:nullptr;
                if(name=="avg"){
                    require(bool(a.argument),"AVG argument missing");auto argument=*a.argument;
                    if(argument->type.kind==TypeKind::Decimal){
                        fields.emplace(key,state(LocalAggregateKind::Average,source,argument,a.distinct));return;
                    }
                    auto sum_id=state(LocalAggregateKind::Sum,source,argument,a.distinct);
                    auto count_id=state(LocalAggregateKind::Count,source,argument,a.distinct);
                    averages.emplace(key,std::make_pair(sum_id,count_id));fields.emplace(key,sum_id);return;
                }
                if(name=="sum")a.kind=LocalAggregateKind::Sum;
                else if(name=="count")a.kind=LocalAggregateKind::Count;
                else if(name=="stddev_samp")a.kind=LocalAggregateKind::StddevSamp;
                else if(name=="var_samp")a.kind=LocalAggregateKind::VarianceSamp;
                else if(name=="var_pop")a.kind=LocalAggregateKind::VariancePop;
                else if(name=="stddev_pop")a.kind=LocalAggregateKind::StddevPop;
                else if(name=="count_star")a.kind=LocalAggregateKind::CountStar;
                else if(name=="min")a.kind=LocalAggregateKind::Min;
                else if(name=="max")a.kind=LocalAggregateKind::Max;
                else throw std::invalid_argument("unsupported aggregate operator");
                fields.emplace(key,state(a.kind,source,a.argument,a.distinct));return;
            }
            for(uint32_t i=0;i<e->children;++i)collect(e->args[i]);
        };
        for(uint32_t i=0;i<op.outputs;++i)collect(op.target[i].expression);
        if(op.predicate)collect(op.predicate);
        for(const auto *e:grouping){const auto key=signature(e);if(fields.count(key))continue;
            require(op.grouping_sets && e->value,"GROUPING outside grouping sets");std::istringstream in(e->value);std::vector<uint32_t> keys;uint32_t index;
            while(in>>index){uint32_t key=0;for(;key<op.groups;++key)if(op.group[key]->slot==index)break;require(key<op.groups,"GROUPING index");keys.push_back(key);}require(!keys.empty(),"GROUPING arguments missing");
            n.grouping_functions.push_back(std::move(keys));auto id=uint32_t(n.schema.size()+1);n.schema.push_back({id,"__grouping"+std::to_string(id),{},false});fields.emplace(key,id);
        }
        // EXISTS can retain a global aggregate after PG removes every output.
        // Keep its one-row/empty-group cardinality using a private COUNT state.
        if(n.schema.empty())state(LocalAggregateKind::CountStar,nullptr,std::nullopt);
        auto result=append(std::move(n),std::move(fields));
        if(!averages.empty()){
            LocalPlanNode derived;derived.kind=LocalNodeKind::Project;derived.children={result.node};derived.schema=result.schema;
            for(const auto &f:result.schema)derived.expressions.push_back(column(result,f.id,0));
            auto mapped=result.fields;
            for(const auto &avg:averages){auto count=column(result,avg.second.second,0);auto sum=column(result,avg.second.first,0);
                auto value=case_expression({comparison_expression("=",count,integer_expression(0)),null_expression({TypeKind::Double}),arithmetic_expression(ExpressionKind::Divide,sum,count)});
                auto id=uint32_t(derived.schema.size()+1);derived.schema.push_back({id,"__avg"+std::to_string(id),value->type,true});derived.expressions.push_back(value);mapped[avg.first]=id;
            }
            result=append(std::move(derived),std::move(mapped));
        }
        result=attach_params(std::move(result),op,0,true);result=filter(std::move(result),op.predicate,true);return project(op,{result},LocalNodeKind::Project,true);
    }
public:
    explicit GraphAdapter(const CsparkPgGraph &input):input_(input){
        require(input.sources<=128 && input.nodes && input.nodes<=10000 && (!input.sources || (input.bindings && input.aliases)) && input.operators,"operator graph dimensions");
        plan_.format_version=4;plan_.graph=BoundOperatorGraph{};graph().version=2;
        for(uint32_t i=0;i<input.sources;++i){auto seed=decode_bound_plan(text_wire(input.bindings[i]));require(!bound_relations(seed) && !seed.source_name.empty(),"invalid graph source binding");TableDefinition t;t.schema=seed.source_schema;t.snapshot=seed.snapshot;plan_.graph->sources.push_back({i+1,seed.source_name,text(input.aliases[i]),t});graph().inputs.push_back({i+1,t.schema});}
    }
    static std::string text_wire(const char *wire){require(wire && std::strlen(wire)<=512*1024,"binding wire limit");return wire;}
    DataType infer(const CsparkPgExpr *e){
        inferring_=true;std::vector<View> sources;
        for(const auto &source:plan_.graph->sources){View v{source.id,source.definition.schema,{}};
            for(auto &field:v.schema)field.type=widened_integer_type(field.type);
            for(uint32_t i=0;i<v.schema.size();++i){CsparkPgExpr ref{};ref.kind=CSPARK_PG_COLUMN;ref.type=unsigned(v.schema[i].type.kind);ref.relation=source.id;ref.slot=i+1;v.fields.emplace(signature(&ref),v.schema[i].id);}
            sources.push_back(std::move(v));}
        return expression(e,sources)->type;
    }
    BoundPlan build() {
        std::function<void(const CsparkPgExpr *,unsigned)> refs=[&](const CsparkPgExpr *e,unsigned depth){
            if(!e)return;require(depth<64 && e->children<=10000 && (!e->children || e->args),"parameter reference shape");
            for(uint32_t i=0;i<e->children;++i)refs(e->args[i],depth+1);
        };
        for(uint32_t i=0;i<input_.nodes;++i){const auto &op=input_.operators[i];require(op.outputs<=10000 && (!op.outputs || op.target) && op.groups<=10000 && (!op.groups || op.group) && op.orders<=10000 && (!op.orders || op.order),"operator target dimensions");
            for(uint32_t j=0;j<op.outputs;++j)refs(op.target[j].expression,0);
            refs(op.predicate,0);refs(op.post_predicate,0);
            for(uint32_t j=0;j<op.groups;++j)refs(op.group[j],0);for(uint32_t j=0;j<op.orders;++j)refs(op.order[j].expression,0);
            refs(op.range_start_offset,0);refs(op.range_end_offset,0);
            if(op.kind==CSPARK_PG_OP_VALUES){require(uint64_t(op.value_rows)*op.outputs<=10000 && op.values,"VALUES parameter dimensions");for(uint32_t j=0;j<op.value_rows*op.outputs;++j)refs(op.values[j],0);}
        }
        for(uint32_t i=0;i<input_.nodes;++i){const auto &op=input_.operators[i];require(!views_.count(op.id) && op.kind<=CSPARK_PG_OP_CORRELATED_SCALAR && op.children<=128 && (!op.children || op.child_ids),"operator identity/arity");
            require(op.mark_true_only>=0 && op.mark_true_only<=1 && (!op.mark_true_only || op.kind==CSPARK_PG_OP_MARK_SUBQUERY),"truth-only mark descriptor kind/mode");
            if(op.kind==CSPARK_PG_OP_INTEGER_SERIES){
                require(!op.children && (op.outputs==1 || op.outputs==2) && op.target && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders,"integer series descriptor");
                graph().version=std::max<uint32_t>(graph().version,63);LocalPlanNode node;node.kind=LocalNodeKind::IntegerSeries;
                for(uint32_t column=0;column<op.outputs;++column){const auto prior=inferring_;const auto type=infer(op.target[column].expression);inferring_=prior;
                    node.schema.push_back({column+1,column?"ordinality":"value",type,false});}
                for(const auto *value:{op.series_start,op.series_end,op.series_step}){
                    require(value,"missing integer series argument");auto literal=expression(value,{});const auto type=node.schema[0].type;
                    require(literal->type==type,"integer series bound type");
                    literal=series_literal(literal);
                    require(literal->kind==ExpressionKind::Integer || literal->kind==ExpressionKind::Null,"integer series requires a bound integer literal");
                    node.expressions.push_back(literal->kind==ExpressionKind::Null?null_expression(type):std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,type,false,0,0,{},{},literal->integer,{}}));
                }
                views_.emplace(op.id,append(std::move(node),{}));continue;
            }
            if(op.kind==CSPARK_PG_OP_VALUES){
                require(!op.children && op.outputs && op.outputs<=10000 && op.target && op.value_rows && uint64_t(op.value_rows)*op.outputs<=10000 && op.values && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders,"VALUES descriptor");
                graph().version=std::max<uint32_t>(graph().version,52);LocalPlanNode node;node.kind=LocalNodeKind::Values;
                for(uint32_t column=0;column<op.outputs;++column){const auto prior=inferring_;std::optional<DataType> type;
                    if(op.target[column].expression)type=infer(op.target[column].expression);
                    if(type && type->kind==TypeKind::Decimal && !type->precision)type.reset();
                    if(!type)for(uint32_t row=0;row<op.value_rows;++row){const auto *cell=op.values[row*op.outputs+column];
                        require(cell,"missing VALUES cell");if(cell->kind==CSPARK_PG_NULL && cell->type==1 && !cell->precision)continue;
                        auto current=infer(cell);type=type?common_numeric_type(*type,current):current;
                    }
                    if(!type)type=infer(op.values[column]);inferring_=prior;
                    node.schema.push_back({column+1,"__n"+std::to_string(next_)+"_f"+std::to_string(column+1),*type,true});}
                bool parameterized=false,deferred_guard=false;
                std::function<void(const CsparkPgExpr *)> has_parameter=[&](const CsparkPgExpr *e){require(e,"missing VALUES cell");parameterized|=e->kind==CSPARK_PG_EXEC_PARAM;deferred_guard|=e->kind==CSPARK_PG_SCALAR && (text(e->value)=="__cspark_scalar_value" || text(e->value)=="__cspark_slice_bounds" || text(e->value)=="__cspark_deferred_error");for(uint32_t i=0;i<e->children;++i)has_parameter(e->args[i]);};
                for(uint32_t cell=0;cell<op.value_rows*op.outputs;++cell)has_parameter(op.values[cell]);
                if(parameterized || deferred_guard){
                    LocalPlanNode seed;seed.kind=LocalNodeKind::Values;seed.schema={{1,"__values_one",{},false}};seed.expressions={integer_expression(1)};
                    auto input=append(std::move(seed),{});
                    std::vector<CsparkPgOutput> targets(op.value_rows*op.outputs);
                    for(uint32_t cell=0;cell<targets.size();++cell)targets[cell].expression=op.values[cell];
                    CsparkPgOperator parameters{};parameters.outputs=uint32_t(targets.size());parameters.target=targets.data();input=attach_params(std::move(input),parameters);
                    require(at_most_one(input.node),"VALUES parameter input must have at most one row");
                    std::set<uint32_t> seen;require(demand_safe_relation(input.node,seen),"VALUES cell subquery requires demand-safe producer or deferred parameter execution");
                    node.children={input.node};
                    for(uint32_t cell=0;cell<op.value_rows*op.outputs;++cell){auto value=cast_expression(expression(op.values[cell],{input}),node.schema[cell%op.outputs].type);
                        require(!expression_requires_acceptance(without_deferred_check(value)),"VALUES cell expression requires deferred parameter execution");node.expressions.push_back(std::move(value));}
                    graph().version=std::max<uint32_t>(graph().version,57);bool checked=false;for(const auto &e:node.expressions)checked|=has_deferred_check(e);
                    auto value=append(std::move(node),{});if(checked)deferred_values_.insert(value.node);views_.emplace(op.id,std::move(value));continue;
                }
                for(uint32_t cell=0;cell<op.value_rows*op.outputs;++cell)node.expressions.push_back(cast_expression(expression(op.values[cell],{}),node.schema[cell%op.outputs].type));
                views_.emplace(op.id,append(std::move(node),{}));continue;
            }
            if(op.kind==CSPARK_PG_OP_EMPTY){
                require(!op.children && op.outputs<=10000 && (!op.outputs || op.target) && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders,"empty relation descriptor");
                graph().version=std::max<uint32_t>(graph().version,35);LocalPlanNode node;node.kind=LocalNodeKind::Empty;
                std::map<std::string,uint32_t> fields;
                for(uint32_t j=0;j<op.outputs;++j) {
                    const auto prior=inferring_;const auto type=infer(op.target[j].expression);inferring_=prior;
                    const auto id=j+1;node.schema.push_back({id,"__n"+std::to_string(next_)+"_f"+std::to_string(id),type,true});
                    fields.emplace(signature(op.target[j].expression),id);
                }
                if(node.schema.empty())node.schema.push_back({1,"__empty_row",{},true});
                views_.emplace(op.id,append(std::move(node),std::move(fields)));continue;
            }
            if(op.kind==CSPARK_PG_OP_EXISTS_SUBQUERY){
                require(op.children==1 && views_.count(op.child_ids[0]) && !op.outputs && !op.predicate && !op.source && !op.groups && !op.orders && !params_.count(op.exec_param),"EXISTS producer descriptor");
                graph().version=std::max<uint32_t>(graph().version,13);const auto child=views_.at(op.child_ids[0]);
                std::set<uint32_t> checked;if(fallible_subgraph(child.node,checked))fallible_exists_.insert(op.exec_param);
                LocalPlanNode cap;cap.kind=LocalNodeKind::Limit;cap.children={child.node};cap.schema=child.schema;cap.limit=1;
                auto limited=append(std::move(cap),{});
                LocalPlanNode count;count.kind=LocalNodeKind::Aggregate;count.children={limited.node};count.schema={{1,"__exists_count",{},false}};count.aggregates={{LocalAggregateKind::CountStar,{}}};
                auto counted=append(std::move(count),{});LocalPlanNode result;result.kind=LocalNodeKind::Project;result.children={counted.node};
                auto present=comparison_expression(">",column(counted,1,0),integer_expression(0));result.expressions={present};result.schema={{1,"__exists",{TypeKind::Boolean},false}};
                auto value=append(std::move(result),{});params_.emplace(op.exec_param,value);views_.emplace(op.id,value);continue;
            }
            if(op.kind==CSPARK_PG_OP_SHARED_ROOT){
                require(op.children==1 && views_.count(op.child_ids[0]) && !op.outputs && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders && !op.exec_param && !op.final_output && !op.has_limit,"shared root descriptor");
                const auto child=views_.at(op.child_ids[0]);auto &roots=plan_.graph->shared_roots;
                require(std::find(roots.begin(),roots.end(),child.node)==roots.end(),"duplicate shared producer marker");
                roots.push_back(child.node);plan_.format_version=std::max<uint32_t>(5,plan_.format_version);views_.emplace(op.id,child);continue;
            }
            if(op.kind==CSPARK_PG_OP_CORRELATED_SCALAR){
                require(op.children==1 && views_.count(op.child_ids[0]) && op.parameters>0 && op.parameters<=32 && op.parameter_args && !correlated_.count(op.exec_param),"correlated scalar ABI");
                auto rhs=views_.at(op.child_ids[0]);require(rhs.schema.size()==1,"correlated scalar width");
                const auto id=uint32_t(plan_.graph->subqueries.size()+1);BoundScalarSubquery q;q.id=id;q.root=rhs.node;
                Correlated value{id,rhs,{}};for(uint32_t i=0;i<op.parameters;++i){value.arguments.push_back(op.parameter_args[i]);auto t=scalar(op.parameter_args[i]->type);q.parameters.push_back(t);}
                plan_.graph->subqueries.push_back(std::move(q));correlated_.emplace(op.exec_param,std::move(value));plan_.format_version=6;
                views_.emplace(op.id,rhs);continue;
            }
            if(op.kind==CSPARK_PG_OP_MARK_SUBQUERY){
                require(op.children==1 && views_.count(op.child_ids[0]) && op.predicate && !marks_.count(op.exec_param),"mark subquery descriptor");
                const auto right=views_.at(op.child_ids[0]);require(op.mark_true_only>=0 && op.mark_true_only<=1 && !right.schema.empty() && (right.schema.size()==1 || op.mark_true_only),"IN subquery output width/mode");marks_.emplace(op.exec_param,Mark{right,op.predicate,bool(op.mark_true_only)});views_.emplace(op.id,right);continue;
            }
            auto kind=op.kind==CSPARK_PG_OP_SEMI_JOIN?LocalNodeKind::LeftSemiJoin:op.kind==CSPARK_PG_OP_SCALAR_SUBQUERY?LocalNodeKind::ScalarSubquery:op.kind==CSPARK_PG_OP_WINDOW_ROWS?LocalNodeKind::WindowRows:op.kind==CSPARK_PG_OP_WINDOW_RANGE?LocalNodeKind::WindowRange:op.kind==CSPARK_PG_OP_WINDOW_RANK?LocalNodeKind::WindowRank:op.kind==CSPARK_PG_OP_WINDOW_AGGREGATE?LocalNodeKind::WindowAggregate:op.kind==CSPARK_PG_OP_INTERSECT?LocalNodeKind::Intersect:op.kind==CSPARK_PG_OP_INTERSECT_ALL?LocalNodeKind::IntersectAll:op.kind==CSPARK_PG_OP_EXCEPT?LocalNodeKind::Except:op.kind==CSPARK_PG_OP_EXCEPT_ALL?LocalNodeKind::ExceptAll:op.kind==CSPARK_PG_OP_ANTI_JOIN?LocalNodeKind::LeftAntiJoin:op.kind==CSPARK_PG_OP_RIGHT_ANTI_JOIN?LocalNodeKind::RightAntiJoin:op.kind==CSPARK_PG_OP_LEFT_JOIN?LocalNodeKind::LeftJoin:op.kind==CSPARK_PG_OP_RIGHT_JOIN?LocalNodeKind::RightJoin:op.kind==CSPARK_PG_OP_FULL_JOIN?LocalNodeKind::FullJoin:static_cast<LocalNodeKind>(op.kind);std::vector<View> children;for(uint32_t j=0;j<op.children;++j){require(views_.count(op.child_ids[j]),"operator topology");children.push_back(views_.at(op.child_ids[j]));}
            require(!op.has_rows_frame || kind==LocalNodeKind::WindowRows || (kind==LocalNodeKind::WindowAggregate && op.frame_initialization_only==1),"ROWS frame on non-window operator");
            require(!op.post_predicate || is_window_node(kind) || kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftJoin || kind==LocalNodeKind::RightJoin || kind==LocalNodeKind::FullJoin || kind==LocalNodeKind::LeftAntiJoin || kind==LocalNodeKind::RightAntiJoin,"post predicate on unsupported operator");
            if(kind==LocalNodeKind::Aggregate){
                // Group inputs/aggregate arguments consume pre-group params;
                // SELECT/HAVING expressions consume the materialized group.
                std::vector<CsparkPgOutput> targets;
                std::set<uint32_t> input_consumer_marks;
                std::function<void(const CsparkPgExpr *)> inputs=[&](const CsparkPgExpr *e){if(!e)return;
                    if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){if(input_consumer_marks.insert(e->slot).second)inputs(marks_.at(e->slot).predicate);return;}
                    if(e->kind==CSPARK_PG_AGGREGATE){for(uint32_t i=0;i<e->children;++i)targets.push_back({"__aggregate_parameter",e->args[i]});return;}
                    for(uint32_t i=0;i<e->children;++i)inputs(e->args[i]);};
                for(uint32_t i=0;i<op.groups;++i)targets.push_back({"__group_parameter",op.group[i]});
                for(uint32_t i=0;i<op.outputs;++i)inputs(op.target[i].expression);inputs(op.predicate);
                CsparkPgOperator parameters{};parameters.outputs=uint32_t(targets.size());parameters.target=targets.data();
                for(uint32_t side=0;side<children.size();++side)children[side]=attach_params(std::move(children[side]),parameters,side);
            }else if(kind!=LocalNodeKind::ScalarSubquery)for(uint32_t side=0;side<children.size();++side)children[side]=attach_params(std::move(children[side]),op,side);
            View result;
            if(kind==LocalNodeKind::ScalarSubquery){
                require(children.size()==1 && children[0].schema.size()==1 && !params_.count(op.exec_param),"scalar producer dimensions/identity");
                graph().version=std::max<uint32_t>(graph().version,13);
                std::set<uint32_t> checked;
                if(!at_most_one(children[0].node) && demand_safe_relation(children[0].node,checked)){
                    LocalPlanNode cap;cap.kind=LocalNodeKind::Limit;cap.children={children[0].node};cap.schema=children[0].schema;cap.limit=2;auto limited=append(std::move(cap),{});
                    LocalPlanNode collect;collect.kind=LocalNodeKind::Aggregate;collect.children={limited.node};collect.schema={{1,"__scalar_value",children[0].schema[0].type,true},{2,"__scalar_rows",{},false}};
                    collect.aggregates={{LocalAggregateKind::Min,column(limited,limited.schema[0].id,0)},{LocalAggregateKind::CountStar,{}}};
                    result=append(std::move(collect),{});deferred_params_.insert(op.exec_param);
                }else{
                    std::set<uint32_t> errors;if(fallible_subgraph(children[0].node,errors))fallible_scalars_.insert(op.exec_param);
                    LocalPlanNode n;n.kind=kind;n.children={children[0].node};n.schema=children[0].schema;n.schema[0].nullable=true;result=append(std::move(n),{});
                }
                params_.emplace(op.exec_param,result);
            }else if(kind==LocalNodeKind::Input){
                require(op.source>=1 && op.source<=input_.sources && children.empty(),"source operator");const auto &s=plan_.graph->sources[op.source-1].definition.schema;
                LocalPlanNode n;n.input_port=op.source;n.schema=s;std::map<std::string,uint32_t> fields;
                bool widen=false;
                for(uint32_t k=0;k<s.size();++k){const auto visible=widened_integer_type(s[k].type);widen|=visible!=s[k].type;CsparkPgExpr e{CSPARK_PG_COLUMN,unsigned(visible.kind),op.source,k+1,0,nullptr,nullptr,0,0};fields.emplace(signature(&e),s[k].id);}
                auto source=append(std::move(n),fields);
                if(widen){
                    LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children={source.node};projection.schema=s;
                    for(auto &field:projection.schema){field.type=widened_integer_type(field.type);projection.expressions.push_back(cast_expression(column(source,field.id,0),field.type));}
                    source=append(std::move(projection),std::move(fields));
                }
                source=filter(attach_params(std::move(source),op),op.predicate);result=op.outputs?project(op,{source}):source;
            }else if(kind==LocalNodeKind::Filter){require(children.size()==1 && op.predicate,"filter children/predicate");result=filter(children[0],op.predicate);}
            else if(is_window_node(kind)){require(children.size()==1,"window children");result=window(op,children[0],kind);}
            else if(kind==LocalNodeKind::Aggregate){require(children.size()==1,"aggregate children");result=aggregate(op,children[0]);}
            else if(kind==LocalNodeKind::Project) {require(children.size()==1,"project children");result=project(op,{filter(children[0],op.predicate)});}
            else if(kind==LocalNodeKind::InnerJoin){require(children.size()==2,"Join children");result=project(op,children,kind);}
            else if(kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftJoin || kind==LocalNodeKind::RightJoin || kind==LocalNodeKind::FullJoin || kind==LocalNodeKind::LeftAntiJoin || kind==LocalNodeKind::RightAntiJoin)result=outer_join(op,children,kind);
            else if(kind==LocalNodeKind::UnionAll || kind==LocalNodeKind::Intersect || kind==LocalNodeKind::IntersectAll || kind==LocalNodeKind::Except || kind==LocalNodeKind::ExceptAll)result=set_operation(op,children,kind);
            else if(kind==LocalNodeKind::Sort || kind==LocalNodeKind::Limit){
                require(children.size()==1,"sort/limit children");LocalPlanNode n;n.kind=kind;n.children={children[0].node};n.schema=children[0].schema;
                if(kind==LocalNodeKind::Sort){require(op.orders && op.orders<=10000 && op.order,"sort dimensions");for(uint32_t j=0;j<op.orders;++j)n.sort_keys.push_back({expression(op.order[j].expression,children),bool(op.order[j].descending),bool(op.order[j].nulls_first)});}
                else {if(op.has_limit)n.limit=op.limit;n.offset=op.offset;}
                result=append(std::move(n),children[0].fields);
            }else throw std::invalid_argument("unsupported PG operator kind");
            views_.emplace(op.id,std::move(result));
        }
        require(views_.count(input_.result),"operator graph result");graph().outputs={{0,views_.at(input_.result).node,true}};
        if(!correlated_.empty()){
            // PG may eliminate a consumer (constant false input or dead arm).
            // Drop its private descriptor structurally, keeping original ACL checks.
            std::map<uint32_t,const LocalPlanNode *> nodes;
            for(const auto &n:graph().nodes)nodes.emplace(n.id,&n);
            std::set<uint32_t> reachable,consumed;
            std::function<void(uint32_t)> walk=[&](uint32_t id){if(!reachable.insert(id).second)return;auto n=*nodes.at(id);
                visit_bound_expressions(n,[&](Expression &e){std::function<void(const Expression &)> refs=[&](const Expression &v){
                    if(is_bound_marker(v) && v->name=="__cspark_bound_subquery")consumed.insert(uint32_t(v->children[1]->integer));
                    for(const auto &child:v->children)refs(child);
                };refs(e);});for(auto child:n.children)walk(child);
            };
            walk(graph().outputs[0].node);
            auto &queries=plan_.graph->subqueries;
            queries.erase(std::remove_if(queries.begin(),queries.end(),[&](const auto &q){return !consumed.count(q.id);}),queries.end());
            for(const auto &q:queries){graph().outputs.push_back({q.id,q.root,false});walk(q.root);}
            auto &nodes_list=graph().nodes;nodes_list.erase(std::remove_if(nodes_list.begin(),nodes_list.end(),[&](const auto &n){return !reachable.count(n.id);}),nodes_list.end());
            if(queries.empty())plan_.format_version=plan_.graph->shared_roots.empty()?4:5;
        }
        // PG may prune an empty UNION branch while retaining its permission
        // entries. Only actual scan inputs belong to the owned computation.
        std::set<uint32_t> used;for(const auto &node:graph().nodes)if(node.kind==LocalNodeKind::Input)used.insert(node.input_port);
        auto &sources=plan_.graph->sources;
        sources.erase(std::remove_if(sources.begin(),sources.end(),[&](const auto &s){return !used.count(s.id);}),sources.end());
        graph().inputs.erase(std::remove_if(graph().inputs.begin(),graph().inputs.end(),[&](const auto &i){return !used.count(i.id);}),graph().inputs.end());
        // A filtered/partitioned finite consumer needs a wider demand mask than
        // the task-private, partition-free prefix lowering can currently prove.
        // Reject that unresolved shape instead of exposing eager parameter errors.
        std::map<uint32_t,const LocalPlanNode *> nodes;for(const auto &node:graph().nodes)nodes.emplace(node.id,&node);
        std::map<uint32_t,unsigned> prefix_consumers;
        for(const auto &node:graph().nodes)for(auto child:node.children)++prefix_consumers[child];
        for(auto id:plan_.graph->shared_roots)prefix_consumers[id]+=2;
        auto window_prefix_safe=[&](const LocalPlanNode &limit){
            std::vector<Expression> predicates;std::vector<LocalSortKey> orders;bool ordered=false,filtered=false;
            auto current=nodes.at(limit.children[0]);
            for(unsigned depth=0;depth<64;++depth){
                if(prefix_consumers[current->id]!=1)return false;
                if(is_window_node(current->kind)){
                    if((!filtered && current->expressions.empty()) || *limit.limit>uint64_t(INT64_MAX) || limit.offset>uint64_t(INT64_MAX)-*limit.limit)return false;
                    if(!ordered)for(const auto &key:current->expressions)if(key->kind!=ExpressionKind::Column)return false;
                    if(ordered){const auto partitions=current->expressions.size();if(orders.size()!=partitions+current->sort_keys.size())return false;
                        for(size_t i=0;i<partitions;++i){const auto &a=orders[i];const auto &b=current->expressions[i];
                            if(a.descending || a.nulls_first || a.expression->kind!=ExpressionKind::Column || b->kind!=ExpressionKind::Column || a.expression->column_id!=b->column_id)return false;
                        }
                        for(size_t i=0;i<current->sort_keys.size();++i){const auto &a=orders[partitions+i],&b=current->sort_keys[i];
                            if(a.descending!=b.descending || a.nulls_first!=b.nulls_first || a.expression->kind!=ExpressionKind::Column || b.expression->kind!=ExpressionKind::Column || a.expression->column_id!=b.expression->column_id)return false;
                        }
                    }
                    const auto &schema=current->schema;
                    const auto &raw_schema=nodes.at(current->children[0])->schema;
                    bool output_filter=false;
                    std::function<void(const Expression &)> dependency=[&](const Expression &value){if(value->kind==ExpressionKind::Column && std::none_of(raw_schema.begin(),raw_schema.end(),[&](const auto &field){return field.id==value->column_id;}))output_filter=true;for(const auto &child:value->children)dependency(child);};
                    for(const auto &predicate:predicates)dependency(predicate);
                    std::function<bool(const Expression &)> raw=[&](const Expression &value){if(value->kind==ExpressionKind::Column)return std::any_of(schema.begin(),schema.end(),[&](const auto &field){return field.id==value->column_id;});for(const auto &child:value->children)if(!raw(child))return false;return true;};
                    for(const auto &predicate:predicates)if(expression_requires_acceptance(predicate) || !raw(predicate))return false;
                    if(output_filter)graph().version=std::max<uint32_t>(graph().version,69);
                    return true;
                }
                if(current->children.size()!=1)return false;
                if(current->kind==LocalNodeKind::Filter){if(!current->predicate)return false;predicates.push_back(*current->predicate);filtered=true;}
                else if(current->kind==LocalNodeKind::Sort){if(!ordered){orders=current->sort_keys;ordered=true;}}
                else if(current->kind==LocalNodeKind::Project){
                    std::function<Expression(const Expression &)> inline_fields=[&](const Expression &value)->Expression{
                        if(value->kind==ExpressionKind::Column){for(size_t i=0;i<current->schema.size();++i)if(current->schema[i].id==value->column_id)return current->expressions.at(i);return value;}
                        auto copy=*value;copy.children.clear();for(const auto &child:value->children)copy.children.push_back(inline_fields(child));return std::make_shared<const BoundExpression>(std::move(copy));};
                    for(auto &predicate:predicates)predicate=inline_fields(predicate);for(auto &order:orders)order.expression=inline_fields(order.expression);
                }else return false;
                current=nodes.at(current->children[0]);
            }
            return false;
        };
        for(const auto &limit:graph().nodes)if(limit.kind==LocalNodeKind::Limit && limit.limit && *limit.limit){
            auto calendar=nodes.at(limit.children[0]);
            for(unsigned depth=0;depth<64;++depth){
                require(!calendar->range_frame || (!calendar->range_frame->start_calendar && !calendar->range_frame->end_calendar),"calendar RANGE finite consumer requires demand-sensitive frame evaluation");
                if(calendar->children.size()!=1 || (!is_window_node(calendar->kind) && calendar->kind!=LocalNodeKind::Project && calendar->kind!=LocalNodeKind::Filter && calendar->kind!=LocalNodeKind::Sort))break;
                calendar=nodes.at(calendar->children[0]);
            }
            auto current=nodes.at(limit.children[0]);bool filtered=false;
            for(unsigned depth=0;depth<64;++depth){
                if(is_window_node(current->kind)){
                    bool fallible=false;
                    for(const auto &w:current->window_values)if(w.kind==LocalValueWindowKind::Ntile){
                        auto value=w.value;while(value->kind==ExpressionKind::Cast)value=value->children[0];
                        const bool safe=value->kind==ExpressionKind::Null || (value->kind==ExpressionKind::Integer && value->integer>0 && value->integer<=INT32_MAX);
                        fallible|=!safe;
                    }
                    require(!fallible || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered or partitioned NTILE LIMIT requires demand-sensitive window consumers");
                    bool deferred_value=false;
                    for(const auto &w:current->window_offsets)for(const auto &argument:{w.value,w.offset,w.default_value})deferred_value|=expression_requires_acceptance(argument);
                    for(const auto &w:current->window_values)if(w.kind!=LocalValueWindowKind::Ntile){
                        deferred_value|=expression_requires_acceptance(w.value);
                        if(w.index)deferred_value|=expression_requires_acceptance(*w.index);
                        if(w.kind==LocalValueWindowKind::Nth && w.index){
                            auto index=*w.index;
                            if(index->kind==ExpressionKind::Cast && index->children.size()==1 && index->children[0]->kind==ExpressionKind::Integer && index->children[0]->integer>0 && index->children[0]->integer<=INT32_MAX)index=index->children[0];
                            deferred_value|=!(index->kind==ExpressionKind::Null || (index->kind==ExpressionKind::Integer && index->integer>0));
                        }
                    }
                    require(!deferred_value || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered deferred window LIMIT requires a demand-preserving consumer boundary");
                    bool aggregate_fallible=false;
                    for(const auto &a:current->aggregates){
                        if(a.argument)aggregate_fallible|=expression_requires_acceptance(*a.argument);
                        for(const auto &argument:a.arguments)aggregate_fallible|=expression_requires_acceptance(argument);
                    }
                    require(!aggregate_fallible || (!filtered && current->expressions.empty()) || window_prefix_safe(limit),"filtered or partitioned aggregate LIMIT requires demand-sensitive window consumers");break;
                }
                if(current->children.size()!=1 || (current->kind!=LocalNodeKind::Project && current->kind!=LocalNodeKind::Sort && current->kind!=LocalNodeKind::Filter))break;
                filtered|=current->kind==LocalNodeKind::Filter;current=nodes.at(current->children[0]);
            }
        }
        validate_bound_plan(plan_);limit_deferred_values();limit_scalar_projections();validate_bound_plan(plan_);return plan_;
    }
};
}
} // namespace cspark
extern "C" void *cspark_pg_adapt_graph(const CsparkPgGraph *graph,CsparkPgError *error) {
    try {if(!graph)throw std::invalid_argument("missing PG operator graph");auto plan=cspark::GraphAdapter(*graph).build();return cspark::retain_pg_graph_plan(plan);}
    catch(const std::bad_alloc &){if(error){std::memcpy(error->sqlstate,"53200",6);std::strcpy(error->message,"operator graph allocation failed");}return nullptr;}
    catch(const std::exception &e){if(error){std::memcpy(error->sqlstate,"0A000",6);std::strncpy(error->message,e.what(),4096);error->message[4096]=0;}return nullptr;}
    catch(...){if(error){std::memcpy(error->sqlstate,"XX000",6);std::strcpy(error->message,"unknown operator graph failure");}return nullptr;}
}

extern "C" int cspark_pg_union_type(const CsparkPgField *left,const CsparkPgField *right,CsparkPgField *result,CsparkPgError *error) {
    try {
        if(!left || !right || !result)throw std::invalid_argument("missing UNION ALL type");
        auto type=[](const CsparkPgField &f) {auto t=cspark::scalar(f.type);if(f.type==1)t={cspark::TypeKind::Decimal,f.precision,f.scale};cspark::type_sql(t);return t;};
        const auto common=cspark::union_type(type(*left),type(*right));
        result->type=unsigned(common.kind);result->precision=common.precision;result->scale=common.scale;
        result->nullable=left->nullable || right->nullable;return 1;
    }catch(const std::exception &e){if(error){std::memcpy(error->sqlstate,"0A000",6);std::strncpy(error->message,e.what(),4096);error->message[4096]=0;}return 0;}
    catch(...){if(error){std::memcpy(error->sqlstate,"XX000",6);std::strcpy(error->message,"UNION ALL typing failed");}return 0;}
}

extern "C" int cspark_pg_infer_expressions(const CsparkPgGraph *graph,uint32_t count,const CsparkPgExpr *const *expressions,CsparkPgField *fields,CsparkPgError *error) {
    try {
        if(!graph || !count || count>10000 || !expressions || !fields)throw std::invalid_argument("invalid inference batch");
        const cspark::GraphAdapter sources(*graph);
        std::vector<CsparkPgField> result(count);
        for(uint32_t i=0;i<count;++i) {
            // Each expression retains the original limits, graph version and scratch
            // state. Only already-decoded owned source definitions are copied.
            auto independent=sources;
            const auto type=independent.infer(expressions[i]);
            result[i].type=unsigned(type.kind);result[i].precision=type.precision;result[i].scale=type.scale;
        }
        for(uint32_t i=0;i<count;++i)fields[i]=result[i];
        return 1;
    }catch(const std::exception &e){if(error){std::memcpy(error->sqlstate,"0A000",6);std::strncpy(error->message,e.what(),4096);error->message[4096]=0;}return 0;}
    catch(...){if(error){std::memcpy(error->sqlstate,"XX000",6);std::strcpy(error->message,"type inference failed");}return 0;}
}

extern "C" int cspark_pg_infer_expression(const CsparkPgGraph *graph,const CsparkPgExpr *expr,CsparkPgField *field,CsparkPgError *error){
    try {if(!graph || !field)throw std::invalid_argument("missing inference input");auto t=cspark::GraphAdapter(*graph).infer(expr);
        field->type=unsigned(t.kind);field->precision=t.precision;field->scale=t.scale;return 1;
    }catch(const std::exception &e){if(error){std::memcpy(error->sqlstate,"0A000",6);std::strncpy(error->message,e.what(),4096);error->message[4096]=0;}return 0;}
    catch(...){if(error){std::memcpy(error->sqlstate,"XX000",6);std::strcpy(error->message,"type inference failed");}return 0;}
}
