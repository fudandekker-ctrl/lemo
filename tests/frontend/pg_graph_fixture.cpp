#include "pg_graph_fixture.hpp"
#include "../../src/frontend/pg_plan_handle.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/bound_subquery.hpp"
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
    std::map<uint32_t,View> views_;
    struct Independent {uint32_t id;View rhs;bool exists;};
    std::map<uint32_t,Independent> independent_;
    struct Correlated {uint32_t id; View rhs; std::vector<const CsparkPgExpr *> arguments;bool exists=false;};
    std::map<uint32_t,Correlated> correlated_;
    struct Mark {uint32_t id;View input;const CsparkPgExpr *predicate;bool true_only;std::vector<const CsparkPgExpr *> arguments;};
    std::map<uint32_t,Mark> marks_;
    uint32_t next_=1,entries_=0;
    bool inferring_=false;
    const Mark *mark_scope_=nullptr;
    std::optional<ColumnField> series_output_;
    uint32_t next_subquery_id(const CsparkPgOperator &op) {
        if(op.scope)return op.scope;
        std::set<uint32_t> used;for(const auto &q:plan_.graph->subqueries)used.insert(q.id);
        for(uint32_t i=0;i<input_.nodes;++i)if(input_.operators[i].scope)used.insert(input_.operators[i].scope);
        for(uint32_t id=1;id<=10000;++id)if(!used.count(id))return id;
        throw std::invalid_argument("subquery scope identity budget");
    }
    DataType capture_type(const CsparkPgExpr *value){
        require(value,"missing capture type");auto type=scalar(value->type);
        if(type.kind==TypeKind::Decimal && value->precision)type={TypeKind::Decimal,value->precision,value->scale};
        type_sql(type);return type;
    }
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
        if(e->kind==CSPARK_PG_EXEC_PARAM && independent_.count(e->slot)){
            const auto &q=independent_.at(e->slot);const auto type=q.exists?DataType{TypeKind::Boolean}:q.rhs.schema[0].type;
            return scalar_expression(q.exists?"__cspark_bound_exists":"__cspark_bound_subquery",{null_expression(type),integer_expression(q.id)});
        }
        if(e->kind==CSPARK_PG_EXEC_PARAM && correlated_.count(e->slot)){
            const auto &q=correlated_.at(e->slot);std::vector<Expression> args{null_expression(q.exists?DataType{TypeKind::Boolean}:q.rhs.schema[0].type),integer_expression(q.id)};
            for(const auto *arg:q.arguments)args.push_back(expression(arg,children,depth+1,aggregate_result));
            return scalar_expression(q.exists?"__cspark_bound_exists":"__cspark_bound_subquery",std::move(args));
        }
        if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){
            const auto &q=marks_.at(e->slot);const auto *previous=mark_scope_;mark_scope_=&q;
            auto predicate=expression(q.predicate,children,depth+1,aggregate_result);mark_scope_=previous;
            std::vector<Expression> args{null_expression({TypeKind::Boolean}),integer_expression(q.id),predicate};
            for(const auto *arg:q.arguments)args.push_back(expression(arg,children,depth+1,aggregate_result));
            return scalar_expression(q.true_only?"__cspark_bound_mark_true":"__cspark_bound_mark",std::move(args));
        }
        if(e->kind==CSPARK_PG_SERIES_OUTPUT){
            const auto type=scalar(e->type);const auto id=series_output_?series_output_->id:1;
            return scalar_expression("__cspark_bound_series_value",{null_expression(type),integer_expression(id)});
        }
        if(e->kind==CSPARK_PG_SUBLINK_COLUMN){
            require(mark_scope_ && e->slot>0 && e->slot<=mark_scope_->input.schema.size(),"sublink right column");
            const auto &field=mark_scope_->input.schema[e->slot-1];
            return scalar_expression("__cspark_bound_mark_output",{null_expression(field.type),integer_expression(field.id),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},int64_t(field.nullable),{}})});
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
            auto value=column(children[i],found->second,i);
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
        require(children.size()>=1 && op.outputs<=10000 && (!op.outputs || op.target) && !op.predicate,"UNION ALL dimensions");
        if(!op.outputs){
            // A zero-attribute tuple still carries one bag occurrence. Its
            // private presence encoding is independent of branch target slots.
            const Schema presence{{1,"__set_present",{},false}};LocalPlanNode united;united.kind=kind;united.schema=presence;
            for(const auto &child:children){LocalPlanNode projected;projected.kind=LocalNodeKind::Project;projected.children={child.node};projected.schema=presence;projected.expressions={integer_expression(1)};united.children.push_back(append(std::move(projected),{}).node);}
            if(united.children.size()==1){const auto id=united.children[0];return View{id,presence,{}};}
            return append(std::move(united),{});
        }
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
        if(rank){n.kind=LocalNodeKind::WindowAggregate;plan_.format_version=7;}
        if(!rankings.empty())graph().version=std::max<uint32_t>(graph().version,18);
        for(const auto &ranking:rankings){n.window_rankings.push_back(ranking.kind);n.schema.push_back(ranking.field);}
        n.schema.insert(n.schema.end(),offset_fields.begin(),offset_fields.end());
        n.schema.insert(n.schema.end(),value_fields.begin(),value_fields.end());
        result=append(std::move(n),std::move(fields));
        if(op.post_predicate)result=filter(result,op.post_predicate);
        return project(op,{result});
    }
    View aggregate(const CsparkPgOperator &op,const View &child) {
        plan_.format_version=7;
        LocalPlanNode n;n.kind=LocalNodeKind::Aggregate;n.children={child.node};std::map<std::string,uint32_t> fields;
        require(op.groups<=10000 && (!op.groups || op.group),"group dimensions");
        for(uint32_t i=0;i<op.groups;++i){auto e=expression(op.group[i],{child});auto id=i+1;n.expressions.push_back(e);n.schema.push_back({id,"__group"+std::to_string(id),e->type,e->nullable});fields.emplace(signature(op.group[i]),id);}
        if(op.grouping_sets){
            require(op.sets && op.grouping_sets<=10000,"grouping sets ABI");graph().version=std::max<uint32_t>(graph().version,12);n.kind=LocalNodeKind::GroupingSets;
            for(uint32_t i=0;i<op.grouping_sets;++i){const auto &set=op.sets[i];require(set.count<=op.groups && (!set.count || set.keys),"grouping set dimensions");
                std::vector<uint32_t> keys;for(uint32_t j=0;j<set.count;++j){require(set.keys[j]<op.groups,"grouping set key");keys.push_back(set.keys[j]);}n.grouping_sets.push_back(std::move(keys));}
            for(auto &field:n.schema)field.nullable=true;
        }
        // PG has already admitted these group-determined outputs. Preserve the
        // operands separately; master chooses their relational implementation.
        std::vector<BoundAggregatePassthrough> passthroughs;
        std::set<uint32_t> group_consumer_marks;
        std::function<bool(const CsparkPgExpr *)> group_boundary=[&](const CsparkPgExpr *e){
            if(e->kind==CSPARK_PG_AGGREGATE || e->kind==CSPARK_PG_GROUPING || e->kind==CSPARK_PG_SUBLINK_COLUMN ||
                (e->kind==CSPARK_PG_EXEC_PARAM && (independent_.count(e->slot) || correlated_.count(e->slot) || marks_.count(e->slot))))return true;
            for(uint32_t i=0;i<e->children;++i)if(group_boundary(e->args[i]))return true;return false;
        };
        std::function<bool(const CsparkPgExpr *)> needs_group_value=[&](const CsparkPgExpr *e){
            if(fields.count(signature(e)))return false;
            if(e->kind==CSPARK_PG_CHILD_COLUMN)return true;
            for(uint32_t i=0;i<e->children;++i)if(needs_group_value(e->args[i]))return true;return false;
        };
        std::function<void(const CsparkPgExpr *)> retain_group=[&](const CsparkPgExpr *e){
            if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){if(group_consumer_marks.insert(e->slot).second)retain_group(marks_.at(e->slot).predicate);return;}
            if(e->kind==CSPARK_PG_EXEC_PARAM && correlated_.count(e->slot)){if(group_consumer_marks.insert(e->slot).second)for(const auto *arg:correlated_.at(e->slot).arguments)retain_group(arg);return;}
            if(e->kind==CSPARK_PG_AGGREGATE || e->kind==CSPARK_PG_GROUPING)return;
            if(!group_boundary(e) && needs_group_value(e)){
                // Preserve the operand PG proved constant within one group.
                // Its leaves need not be constant: CASE(active,id,0), for
                // example, groups many different id values into one zero key.
                const auto key=signature(e);auto value=expression(e,{child});uint32_t id=n.schema.size()+1;
                ColumnField field{id,"__group"+std::to_string(id),value->type,value->nullable};
                n.schema.push_back(field);passthroughs.push_back({0,value,field,bool(op.aggregate_global)});fields.emplace(key,id);return;
            }
            for(uint32_t i=0;i<e->children;++i)retain_group(e->args[i]);
        };
        if(!op.grouping_sets){
            // Seed direct bindings before wrappers so an already retained
            // grouping operand is evaluated by its original post-Agg target.
            for(uint32_t i=0;i<op.outputs;++i)if(op.target[i].expression->kind==CSPARK_PG_CHILD_COLUMN)retain_group(op.target[i].expression);
            for(uint32_t i=0;i<op.outputs;++i)retain_group(op.target[i].expression);
            if(op.predicate)retain_group(op.predicate);
        }
        std::vector<uint32_t> transitions;
        std::vector<BoundAggregateFilter> filters;
        auto state=[&](LocalAggregateKind kind,std::optional<Expression> argument,bool distinct=false,uint32_t transition=0){
            const bool count=kind==LocalAggregateKind::Count || kind==LocalAggregateKind::CountStar;
            require(count || bool(argument),"aggregate argument missing");
            auto type=count?DataType{}:(is_statistical_aggregate(kind) || kind==LocalAggregateKind::Average)?DataType{TypeKind::Double}:kind==LocalAggregateKind::Sum?sum_type((*argument)->type):(*argument)->type;
            auto id=uint32_t(n.schema.size()+1);n.schema.push_back({id,"__state"+std::to_string(id),type,!count});
            if(is_statistical_aggregate(kind) && (kind!=LocalAggregateKind::StddevSamp || distinct))graph().version=std::max<uint32_t>(graph().version,23);
            if(kind==LocalAggregateKind::Average)graph().version=std::max<uint32_t>(graph().version,4);
            if(distinct || kind==LocalAggregateKind::StddevSamp)graph().version=std::max<uint32_t>(graph().version,distinct && kind!=LocalAggregateKind::Count?17:3);
            n.aggregates.push_back({kind,argument,distinct});transitions.push_back(transition);plan_.format_version=7;return id;
        };
        std::vector<const CsparkPgExpr *> grouping;
        std::set<uint32_t> aggregate_consumer_marks;
        std::function<void(const CsparkPgExpr *)> collect=[&](const CsparkPgExpr *e){
            if(e->kind==CSPARK_PG_EXEC_PARAM && marks_.count(e->slot)){if(aggregate_consumer_marks.insert(e->slot).second)collect(marks_.at(e->slot).predicate);return;}
            if(e->kind==CSPARK_PG_EXEC_PARAM && correlated_.count(e->slot)){if(aggregate_consumer_marks.insert(e->slot).second)for(const auto *arg:correlated_.at(e->slot).arguments)collect(arg);return;}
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
                if(filtered){auto predicate=expression(e->args[e->children-1],{child});require(predicate->type==DataType{TypeKind::Boolean},"aggregate FILTER requires BOOLEAN");filters.push_back({0,uint32_t(n.aggregates.size()),predicate});}
                if(pair_statistical || (name=="count" && arguments>=2)){
                    require(pair_statistical?arguments==2:arguments<=10000,"multi-argument aggregate arity");a.kind=pair_statistical?pair_statistical_kind(name):LocalAggregateKind::Count;
                    for(uint32_t i=0;i<arguments;++i){auto value=expression(e->args[i],{child});if(pair_statistical)value=cast_expression(value,{TypeKind::Double});a.arguments.push_back(value);}
                    graph().version=std::max<uint32_t>(graph().version,pair_statistical?pair_statistical_version(name):31);
                    auto id=uint32_t(n.schema.size()+1);n.schema.push_back({id,"__state"+std::to_string(id),pair_statistical?DataType{TypeKind::Double}:DataType{},pair_statistical});n.aggregates.push_back(std::move(a));transitions.push_back(e->transition);fields.emplace(key,id);return;
                }
                require(arguments==(name=="count_star"?0u:1u),"aggregate arity");
                if(arguments)a.argument=expression(e->args[0],{child});
                if(name=="avg"){
                    require(bool(a.argument),"AVG argument missing");
                    fields.emplace(key,state(LocalAggregateKind::Average,a.argument,a.distinct,e->transition));return;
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
                fields.emplace(key,state(a.kind,a.argument,a.distinct,e->transition));return;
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
        // Preserve its zero-width cardinality demand; master chooses its state.
        const bool empty_aggregate=n.schema.empty();
        if(empty_aggregate)n.schema.push_back({1,"__aggregate_present",{},false});
        auto result=append(std::move(n),std::move(fields));
        plan_.graph->aggregate_demands.push_back({result.node,std::move(transitions)});
        if(op.blocking_input)plan_.graph->blocking_demands.push_back({result.node,op.blocking_input==2});
        if(empty_aggregate)plan_.graph->empty_aggregates.push_back({result.node,result.schema[0]});
        for(auto &value:filters){value.node=result.node;plan_.graph->aggregate_filters.push_back(std::move(value));}
        for(auto &value:passthroughs){value.node=result.node;plan_.graph->aggregate_passthroughs.push_back(std::move(value));}
        result=filter(std::move(result),op.predicate,true);return project(op,{result},LocalNodeKind::Project,true);
    }
public:
    explicit GraphAdapter(const CsparkPgGraph &input):input_(input){
        require(input.sources<=128 && input.nodes && input.nodes<=10000 && (!input.sources || (input.bindings && input.aliases)) && input.operators,"operator graph dimensions");
        plan_.format_version=4;plan_.graph=BoundOperatorGraph{};graph().version=2;
        for(uint32_t i=0;i<input.sources;++i){auto seed=decode_source_binding(text_wire(input.bindings[i]));TableDefinition t;t.schema=seed.source_schema;t.snapshot=seed.snapshot;plan_.graph->sources.push_back({i+1,seed.source_name,text(input.aliases[i]),t});graph().inputs.push_back({i+1,t.schema});}
    }
    static std::string text_wire(const char *wire){require(wire && std::strlen(wire)<=512*1024,"binding wire limit");return wire;}
    DataType infer(const CsparkPgExpr *e){
        inferring_=true;std::vector<View> sources;
        for(const auto &source:plan_.graph->sources){View v{source.id,source.definition.schema,{}};
            for(auto &field:v.schema)field.type=widened_integer_type(field.type);
            for(uint32_t i=0;i<v.schema.size();++i){CsparkPgExpr ref{};ref.kind=CSPARK_PG_COLUMN;ref.type=unsigned(v.schema[i].type.kind);ref.relation=source.id;ref.slot=i+1;v.fields.emplace(signature(&ref),v.schema[i].id);ref.precision=v.schema[i].type.precision;ref.scale=v.schema[i].type.scale;v.fields.emplace(signature(&ref),v.schema[i].id);}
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
            refs(op.range_start_offset,0);refs(op.range_end_offset,0);refs(op.limit_expression,0);refs(op.offset_expression,0);refs(op.series_start,0);refs(op.series_end,0);refs(op.series_step,0);
            if(op.kind==CSPARK_PG_OP_VALUES){require(uint64_t(op.value_rows)*op.outputs<=10000 && op.values,"VALUES parameter dimensions");for(uint32_t j=0;j<op.value_rows*op.outputs;++j)refs(op.values[j],0);}
        }
        for(uint32_t i=0;i<input_.nodes;++i){const auto &op=input_.operators[i];require(!views_.count(op.id) && op.kind<=CSPARK_PG_OP_PROJECT_SET && op.children<=128 && (!op.children || op.child_ids),"operator identity/arity");
            require(op.mark_true_only>=0 && op.mark_true_only<=1 && (!op.mark_true_only || op.kind==CSPARK_PG_OP_MARK_SUBQUERY),"truth-only mark descriptor kind/mode");
            if(op.kind==CSPARK_PG_OP_UNIQUE){
                require(op.children==1 && views_.count(op.child_ids[0]) && op.groups && op.groups<=10000 && op.group && !op.predicate && !op.post_predicate,"Unique descriptor");
                const auto child=views_.at(op.child_ids[0]);BoundUnique unique;
                for(uint32_t i=0;i<op.groups;++i){auto key=expression(op.group[i],{child});require(key->kind==ExpressionKind::Column && !key->relation_id,"Unique key binding");unique.keys.push_back(key->column_id);}
                for(uint32_t i=0;i<op.orders;++i){auto key=expression(op.order[i].expression,{child});require(key->kind==ExpressionKind::Column && !key->relation_id,"Unique ordering binding");unique.order.push_back({key->column_id,bool(op.order[i].descending),bool(op.order[i].nulls_first)});}
                auto value=project(op,{child});unique.node=value.node;plan_.graph->uniques.push_back(std::move(unique));
                plan_.format_version=7;views_.emplace(op.id,std::move(value));continue;
            }
            if(op.kind==CSPARK_PG_OP_PROJECT_SET){
                require(op.children==1 && views_.count(op.child_ids[0]) && op.series_start && op.series_end && op.series_step,"ProjectSet descriptor");
                const auto child=views_.at(op.child_ids[0]);uint64_t next=1;for(const auto &field:child.schema)next=std::max(next,uint64_t(field.id)+1);require(next<=UINT32_MAX,"ProjectSet field budget");
                std::optional<DataType> output_type;uint32_t outputs=0;
                std::function<void(const CsparkPgExpr *)> find=[&](const CsparkPgExpr *e){if(e->kind==CSPARK_PG_SERIES_OUTPUT){++outputs;output_type=scalar(e->type);}for(uint32_t i=0;i<e->children;++i)find(e->args[i]);};
                for(uint32_t i=0;i<op.outputs;++i)find(op.target[i].expression);
                require(outputs==1 && output_type && (output_type->kind==TypeKind::Integer || output_type->kind==TypeKind::BigInt),"ProjectSet single integer generator");
                ColumnField field{uint32_t(next),"__series_value",*output_type,false};series_output_=field;
                auto value=project(op,{child});series_output_.reset();
                plan_.graph->project_sets.push_back({value.node,field,expression(op.series_start,{child}),expression(op.series_end,{child}),expression(op.series_step,{child})});
                plan_.format_version=7;graph().version=std::max<uint32_t>(graph().version,63);views_.emplace(op.id,std::move(value));continue;
            }
            if(op.kind==CSPARK_PG_OP_INTEGER_SERIES){
                require(!op.children && (op.outputs==1 || op.outputs==2) && op.target && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders,"integer series descriptor");
                graph().version=std::max<uint32_t>(graph().version,63);LocalPlanNode node;node.kind=LocalNodeKind::IntegerSeries;
                for(uint32_t column=0;column<op.outputs;++column){const auto prior=inferring_;const auto type=infer(op.target[column].expression);inferring_=prior;
                    node.schema.push_back({column+1,column?"ordinality":"value",type,false});}
                for(const auto *value:{op.series_start,op.series_end,op.series_step}){
                    require(value,"missing integer series argument");auto literal=expression(value,{});const auto type=node.schema[0].type;
                    require(literal->type==type,"integer series bound type");
                    node.expressions.push_back(std::move(literal));
                }
                plan_.format_version=7;views_.emplace(op.id,append(std::move(node),{}));continue;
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
                for(uint32_t cell=0;cell<op.value_rows*op.outputs;++cell)node.expressions.push_back(cast_expression(expression(op.values[cell],{}),node.schema[cell%op.outputs].type));
                if(std::any_of(node.expressions.begin(),node.expressions.end(),[](const auto &e){return expression_requires_acceptance(e);}))plan_.format_version=7;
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
            if(op.kind==CSPARK_PG_OP_EXISTS_SUBQUERY || op.kind==CSPARK_PG_OP_SCALAR_SUBQUERY || op.kind==CSPARK_PG_OP_CORRELATED_SCALAR){
                const bool exists=op.kind==CSPARK_PG_OP_EXISTS_SUBQUERY || op.subquery_kind==1;
                require(op.children==1 && views_.count(op.child_ids[0]) && !independent_.count(op.exec_param) && !correlated_.count(op.exec_param) && !op.outputs && !op.predicate && !op.source && !op.groups && !op.orders,"subquery descriptor");
                const auto rhs=views_.at(op.child_ids[0]);require(exists || rhs.schema.size()==1,"scalar producer width");
                BoundScalarSubquery q;q.id=next_subquery_id(op);q.root=rhs.node;q.kind=exists?BoundSubqueryKind::Exists:BoundSubqueryKind::Scalar;
                if(op.parameters){
                    require(op.parameters<=32 && op.parameter_args,"subquery binding dimensions");Correlated value{q.id,rhs,{},exists};
                    for(uint32_t i=0;i<op.parameters;++i){value.arguments.push_back(op.parameter_args[i]);q.parameters.push_back(capture_type(op.parameter_args[i]));}
                    correlated_.emplace(op.exec_param,std::move(value));
                }else independent_.emplace(op.exec_param,Independent{q.id,rhs,exists});
                plan_.graph->subqueries.push_back(std::move(q));plan_.format_version=7;
                graph().version=std::max<uint32_t>(13,graph().version);views_.emplace(op.id,rhs);continue;
            }
            if(op.kind==CSPARK_PG_OP_SHARED_ROOT){
                require(op.children==1 && views_.count(op.child_ids[0]) && !op.outputs && !op.predicate && !op.post_predicate && !op.source && !op.groups && !op.orders && !op.exec_param && !op.final_output && !op.has_limit,"shared root descriptor");
                const auto child=views_.at(op.child_ids[0]);auto &roots=plan_.graph->shared_roots;
                require(std::find(roots.begin(),roots.end(),child.node)==roots.end(),"duplicate shared producer marker");
                roots.push_back(child.node);
                if(op.scope){plan_.graph->shared_scopes.push_back({child.node,op.scope});plan_.format_version=7;}
                else plan_.format_version=std::max<uint32_t>(5,plan_.format_version);
                views_.emplace(op.id,child);continue;
            }
            if(op.kind==CSPARK_PG_OP_MARK_SUBQUERY){
                require(op.children==1 && views_.count(op.child_ids[0]) && op.predicate && !marks_.count(op.exec_param),"mark subquery descriptor");
                const auto right=views_.at(op.child_ids[0]);require(op.mark_true_only>=0 && op.mark_true_only<=1 && !right.schema.empty(),"mark subquery output width/mode");
                BoundScalarSubquery q;q.id=next_subquery_id(op);q.root=right.node;q.kind=op.mark_true_only?BoundSubqueryKind::TrueOnly:op.subquery_kind==3?BoundSubqueryKind::All:BoundSubqueryKind::Any;
                Mark value{q.id,right,op.predicate,bool(op.mark_true_only),{}};
                for(uint32_t i=0;i<op.parameters;++i){require(op.parameter_args,"mark bindings");value.arguments.push_back(op.parameter_args[i]);q.parameters.push_back(capture_type(op.parameter_args[i]));}
                plan_.graph->subqueries.push_back(std::move(q));marks_.emplace(op.exec_param,std::move(value));plan_.format_version=7;views_.emplace(op.id,right);continue;
            }
            auto kind=op.kind==CSPARK_PG_OP_SEMI_JOIN?LocalNodeKind::LeftSemiJoin:op.kind==CSPARK_PG_OP_SCALAR_SUBQUERY?LocalNodeKind::ScalarSubquery:op.kind==CSPARK_PG_OP_WINDOW_ROWS?LocalNodeKind::WindowRows:op.kind==CSPARK_PG_OP_WINDOW_RANGE?LocalNodeKind::WindowRange:op.kind==CSPARK_PG_OP_WINDOW_RANK?LocalNodeKind::WindowRank:op.kind==CSPARK_PG_OP_WINDOW_AGGREGATE?LocalNodeKind::WindowAggregate:op.kind==CSPARK_PG_OP_INTERSECT?LocalNodeKind::Intersect:op.kind==CSPARK_PG_OP_INTERSECT_ALL?LocalNodeKind::IntersectAll:op.kind==CSPARK_PG_OP_EXCEPT?LocalNodeKind::Except:op.kind==CSPARK_PG_OP_EXCEPT_ALL?LocalNodeKind::ExceptAll:op.kind==CSPARK_PG_OP_ANTI_JOIN?LocalNodeKind::LeftAntiJoin:op.kind==CSPARK_PG_OP_RIGHT_ANTI_JOIN?LocalNodeKind::RightAntiJoin:op.kind==CSPARK_PG_OP_LEFT_JOIN?LocalNodeKind::LeftJoin:op.kind==CSPARK_PG_OP_RIGHT_JOIN?LocalNodeKind::RightJoin:op.kind==CSPARK_PG_OP_FULL_JOIN?LocalNodeKind::FullJoin:static_cast<LocalNodeKind>(op.kind);std::vector<View> children;for(uint32_t j=0;j<op.children;++j){require(views_.count(op.child_ids[j]),"operator topology");children.push_back(views_.at(op.child_ids[j]));}
            require(!op.has_rows_frame || kind==LocalNodeKind::WindowRows || (kind==LocalNodeKind::WindowAggregate && op.frame_initialization_only==1),"ROWS frame on non-window operator");
            require(!op.post_predicate || is_window_node(kind) || kind==LocalNodeKind::LeftSemiJoin || kind==LocalNodeKind::LeftJoin || kind==LocalNodeKind::RightJoin || kind==LocalNodeKind::FullJoin || kind==LocalNodeKind::LeftAntiJoin || kind==LocalNodeKind::RightAntiJoin,"post predicate on unsupported operator");
            View result;
            if(kind==LocalNodeKind::Input){
                require(op.source>=1 && op.source<=input_.sources && children.empty(),"source operator");const auto &s=plan_.graph->sources[op.source-1].definition.schema;
                LocalPlanNode n;n.input_port=op.source;n.schema=s;std::map<std::string,uint32_t> fields;
                bool widen=false;
                for(uint32_t k=0;k<s.size();++k){const auto visible=widened_integer_type(s[k].type);widen|=visible!=s[k].type;CsparkPgExpr e{};e.kind=CSPARK_PG_COLUMN;e.type=unsigned(visible.kind);e.relation=op.source;e.slot=k+1;fields.emplace(signature(&e),s[k].id);e.precision=visible.precision;e.scale=visible.scale;fields.emplace(signature(&e),s[k].id);}
                auto source=append(std::move(n),fields);
                if(widen){
                    LocalPlanNode projection;projection.kind=LocalNodeKind::Project;projection.children={source.node};projection.schema=s;
                    for(auto &field:projection.schema){field.type=widened_integer_type(field.type);projection.expressions.push_back(cast_expression(column(source,field.id,0),field.type));}
                    source=append(std::move(projection),std::move(fields));
                }
                source=filter(std::move(source),op.predicate);result=op.outputs?project(op,{source}):source;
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
                else if(!op.limit_expression && !op.offset_expression && !op.with_ties){if(op.has_limit)n.limit=op.limit;n.offset=op.offset;}
                result=append(std::move(n),children[0].fields);
                if(kind==LocalNodeKind::Limit && (op.limit_expression || op.offset_expression || op.with_ties)){
                    BoundSlice slice;slice.node=result.node;slice.with_ties=bool(op.with_ties);
                    if(op.limit_expression)slice.limit=expression(op.limit_expression,children);
                    else if(op.has_limit){require(op.limit<=uint64_t(INT64_MAX),"literal LIMIT range");slice.limit=integer_expression(int64_t(op.limit));}
                    if(op.offset_expression)slice.offset=expression(op.offset_expression,children);
                    else if(op.offset){require(op.offset<=uint64_t(INT64_MAX),"literal OFFSET range");slice.offset=integer_expression(int64_t(op.offset));}
                    plan_.graph->slices.push_back(std::move(slice));plan_.format_version=7;
                }
            }else throw std::invalid_argument("unsupported PG operator kind");
            if(op.blocking_input && kind!=LocalNodeKind::Aggregate)plan_.graph->blocking_demands.push_back({result.node,op.blocking_input==2});
            views_.emplace(op.id,std::move(result));
        }
        require(views_.count(input_.result),"operator graph result");graph().outputs={{0,views_.at(input_.result).node,true}};
        if(!plan_.graph->subqueries.empty()){
            // PG may eliminate a consumer (constant false input or dead arm).
            // Drop its private descriptor structurally, keeping original ACL checks.
            std::map<uint32_t,const LocalPlanNode *> nodes;
            for(const auto &n:graph().nodes)nodes.emplace(n.id,&n);
            std::set<uint32_t> reachable,consumed;
            std::map<uint32_t,uint32_t> scope_roots;for(const auto &q:plan_.graph->subqueries)scope_roots.emplace(q.id,q.root);
            std::function<void(uint32_t)> walk=[&](uint32_t id){if(!reachable.insert(id).second)return;auto n=*nodes.at(id);
                visit_bound_expressions(n,[&](Expression &e){std::function<void(const Expression &)> refs=[&](const Expression &v){
                    if(is_bound_marker(v) && v->name!="__cspark_bound_parameter" && v->name!="__cspark_bound_mark_output" && v->name!="__cspark_bound_series_value"){const auto q=uint32_t(v->children[1]->integer);if(consumed.insert(q).second)walk(scope_roots.at(q));}
                    for(const auto &child:v->children)refs(child);
                };refs(e);});
                for(const auto &slice:plan_.graph->slices)if(slice.node==id){
                    std::function<void(const Expression &)> refs=[&](const Expression &v){
                        if(is_bound_marker(v) && v->name!="__cspark_bound_parameter" && v->name!="__cspark_bound_mark_output" && v->name!="__cspark_bound_series_value"){const auto q=uint32_t(v->children[1]->integer);if(consumed.insert(q).second)walk(scope_roots.at(q));}
                        for(const auto &child:v->children)refs(child);
                    };if(slice.limit)refs(*slice.limit);if(slice.offset)refs(*slice.offset);
                }
                for(const auto &filter:plan_.graph->aggregate_filters)if(filter.node==id){
                    std::function<void(const Expression &)> refs=[&](const Expression &v){
                        if(is_bound_marker(v) && v->name!="__cspark_bound_parameter" && v->name!="__cspark_bound_mark_output" && v->name!="__cspark_bound_series_value"){const auto q=uint32_t(v->children[1]->integer);if(consumed.insert(q).second)walk(scope_roots.at(q));}
                        for(const auto &child:v->children)refs(child);
                    };refs(filter.predicate);
                }
                for(const auto &series:plan_.graph->project_sets)if(series.node==id){
                    std::function<void(const Expression &)> refs=[&](const Expression &v){
                        if(is_bound_marker(v) && v->name!="__cspark_bound_parameter" && v->name!="__cspark_bound_mark_output" && v->name!="__cspark_bound_series_value"){const auto q=uint32_t(v->children[1]->integer);if(consumed.insert(q).second)walk(scope_roots.at(q));}
                        for(const auto &child:v->children)refs(child);
                    };refs(series.start);refs(series.end);refs(series.step);
                }
                for(auto child:n.children)walk(child);
            };
            walk(graph().outputs[0].node);
            auto &queries=plan_.graph->subqueries;
            queries.erase(std::remove_if(queries.begin(),queries.end(),[&](const auto &q){return !consumed.count(q.id);}),queries.end());
            for(const auto &q:queries){graph().outputs.push_back({q.id,q.root,false});walk(q.root);}
            auto &nodes_list=graph().nodes;nodes_list.erase(std::remove_if(nodes_list.begin(),nodes_list.end(),[&](const auto &n){return !reachable.count(n.id);}),nodes_list.end());
            auto &shared=plan_.graph->shared_roots;shared.erase(std::remove_if(shared.begin(),shared.end(),[&](auto root){return !reachable.count(root);}),shared.end());
            auto &shared_scopes=plan_.graph->shared_scopes;shared_scopes.erase(std::remove_if(shared_scopes.begin(),shared_scopes.end(),[&](const auto &value){return !reachable.count(value.root);}),shared_scopes.end());
            auto &blocking=plan_.graph->blocking_demands;blocking.erase(std::remove_if(blocking.begin(),blocking.end(),[&](const auto &value){return !reachable.count(value.node);}),blocking.end());
            auto &filters=plan_.graph->aggregate_filters;filters.erase(std::remove_if(filters.begin(),filters.end(),[&](const auto &value){return !reachable.count(value.node);}),filters.end());
            auto &demands=plan_.graph->aggregate_demands;demands.erase(std::remove_if(demands.begin(),demands.end(),[&](const auto &value){return !reachable.count(value.node);}),demands.end());
            auto &passthroughs=plan_.graph->aggregate_passthroughs;passthroughs.erase(std::remove_if(passthroughs.begin(),passthroughs.end(),[&](const auto &value){return !reachable.count(value.node);}),passthroughs.end());
            auto &empty=plan_.graph->empty_aggregates;empty.erase(std::remove_if(empty.begin(),empty.end(),[&](const auto &value){return !reachable.count(value.node);}),empty.end());
            auto &series=plan_.graph->project_sets;series.erase(std::remove_if(series.begin(),series.end(),[&](const auto &value){return !reachable.count(value.node);}),series.end());
            auto &slices=plan_.graph->slices;slices.erase(std::remove_if(slices.begin(),slices.end(),[&](const auto &slice){return !reachable.count(slice.node);}),slices.end());
            auto &uniques=plan_.graph->uniques;uniques.erase(std::remove_if(uniques.begin(),uniques.end(),[&](const auto &u){return !reachable.count(u.node);}),uniques.end());
        }
        // PG may prune an empty UNION branch while retaining its permission
        // entries. Only actual scan inputs belong to the owned computation.
        std::set<uint32_t> used;for(const auto &node:graph().nodes)if(node.kind==LocalNodeKind::Input)used.insert(node.input_port);
        auto &sources=plan_.graph->sources;
        sources.erase(std::remove_if(sources.begin(),sources.end(),[&](const auto &s){return !used.count(s.id);}),sources.end());
        graph().inputs.erase(std::remove_if(graph().inputs.begin(),graph().inputs.end(),[&](const auto &i){return !used.count(i.id);}),graph().inputs.end());
        const auto &owned=*plan_.graph;
        if(!owned.subqueries.empty() || !owned.uniques.empty() || !owned.shared_scopes.empty() || !owned.slices.empty() ||
            !owned.aggregate_demands.empty() || !owned.blocking_demands.empty() || !owned.aggregate_passthroughs.empty() ||
            !owned.project_sets.empty() || !owned.aggregate_filters.empty() || !owned.empty_aggregates.empty())plan_.format_version=7;
        validate_bound_plan(plan_);return plan_;
    }
};
}
} // namespace cspark
extern "C" void *cspark_pg_adapt_graph(const CsparkPgGraph *graph,CsparkPgError *error) {
    try {if(!graph)throw std::invalid_argument("missing PG operator graph");auto plan=cspark::GraphAdapter(*graph).build();auto handle=std::make_unique<cspark::PlanHandle>();handle->wire=cspark::encode_bound_plan(plan);handle->plan=plan;const auto root=plan.graph->operators.outputs.front().node;for(const auto &node:plan.graph->operators.nodes)if(node.id==root)handle->schema=node.schema;return handle.release();}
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
