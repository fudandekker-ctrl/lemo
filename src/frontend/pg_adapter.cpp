#include "cspark/frontend/pg_bridge.h"
#include "cspark/plan/statement.hpp"
#include "cspark/plan/native_aggregate.hpp"
#include "cspark/plan/native_range.hpp"
#include "cspark/plan/native_analysis.hpp"
#include "pg_plan_handle.hpp"
#include <charconv>
#include <algorithm>
#include <cstring>
#include <set>
#include <functional>

namespace cspark {
namespace {
struct PlanHandle {BoundPlan plan;Schema schema;std::string wire;bool analysis_only=false;};
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(message);}
std::string text(const char *s){require(s && std::strlen(s)<=16384,"invalid PG adapter text");return s;}
DataType type(uint32_t kind){require(kind<=unsigned(TypeKind::Last),"unsupported PG adapter type");return kind==1?DataType{TypeKind::Decimal,38,0}:DataType{static_cast<TypeKind>(kind)};}
struct Adapter {
    const CsparkPgQuery &q;
    std::vector<BoundPlan> seeds;
    BoundPlan plan;
    BoundPlanNode aggregate;
    unsigned entries=0;
    bool analysis_only=false;
    std::set<uint32_t> native_nullable;
    std::vector<Schema> native_schemas;
    uint32_t native_block_index=0,native_subquery_rhs=0;
    explicit Adapter(const CsparkPgQuery &query,bool analysis=false):q(query),analysis_only(analysis){
        require((q.sources>=1 || q.native_blocks) && q.sources<=128 && (!q.sources || q.bindings) && q.outputs && q.outputs<=10000 && (q.target || q.native_blocks),"invalid PG query dimensions");
        for(uint32_t i=0;i<q.sources;++i){auto seed=decode_bound_plan(text_wire(q.bindings[i]));require(!seed.relational && !seed.source_name.empty(),"invalid source binding");seeds.push_back(std::move(seed));}
    }
    static std::string text_wire(const char *wire){require(wire && std::strlen(wire)<=512*1024,"invalid binding wire size");return wire;}
    const ColumnField &column(const CsparkPgExpr &e){
        require(e.relation>=1 && e.relation<=seeds.size(),"PG relation slot");const auto &schema=seeds[e.relation-1].source_schema;
        require(e.slot && e.slot<=schema.size(),"PG attribute slot");const auto &field=schema[e.slot-1];
        // PG's numeric OID does not carry precision/scale in this ABI. The C
        // layer verifies the relation typmod against this fixed source first.
        require(field.type.kind==TypeKind::Decimal ? e.type==unsigned(TypeKind::Decimal) : field.type==type(e.type),"PG source type mismatch");return field;
    }
    void visit(const CsparkPgExpr *e,unsigned depth){require(e && depth<64 && ++entries<=100000 && e->children<=10000 && (!e->children || e->args),"PG expression limits");}
    PlanExpression linear(const CsparkPgExpr *e,bool result=false,unsigned depth=0){
        visit(e,depth);PlanExpression out;out.type=type(e->type);
        if(e->kind==CSPARK_PG_AGGREGATE){
            require(result && e->children<=1,"aggregate context/arity");const auto function=text(e->value);
            std::optional<PlanExpression> arg;if(e->children)arg=linear(e->args[0],false,depth+1);
            require(!arg || arg->kind==BoundExprKind::Column,"aggregate requires column");
            BoundAggregateFunction fn;
            if(function=="sum")fn=BoundAggregateFunction::Sum;
            else if(function=="count")fn=BoundAggregateFunction::Count;
            else if(function=="count_star")fn=BoundAggregateFunction::CountStar;
            else if(function=="min")fn=BoundAggregateFunction::Min;
            else if(function=="max")fn=BoundAggregateFunction::Max;
            else throw std::invalid_argument("unsupported PG aggregate");
            require((fn==BoundAggregateFunction::CountStar)==!arg,"aggregate argument count");
            auto adopted=fn==BoundAggregateFunction::Sum?DataType{TypeKind::Decimal,38,0}:
                (fn==BoundAggregateFunction::Count || fn==BoundAggregateFunction::CountStar)?DataType{}:arg->type;
            const auto id=uint32_t(aggregate.aggregates.size()+(q.group?2:1));
            aggregate.aggregates.push_back({fn,{id,"__agg"+std::to_string(id),adopted,fn!=BoundAggregateFunction::Count && fn!=BoundAggregateFunction::CountStar},arg});
            out.kind=BoundExprKind::Column;out.type=adopted;out.field_id=id;return out;
        }
        if(e->kind==CSPARK_PG_NUMERIC_WIDEN){require(e->children==1,"numeric cast arity");return linear(e->args[0],result,depth+1);}
        if(e->kind==CSPARK_PG_COLUMN){
            require(!e->children && e->relation==1,"single source column");const auto &field=column(*e);out.field_id=field.id;out.type=field.type;
            if(result){require(q.group && q.group->kind==CSPARK_PG_COLUMN && q.group->slot==e->slot,"ungrouped result column");out.field_id=1;}
            return out;
        }
        switch(e->kind){
        case CSPARK_PG_INTEGER:out.kind=BoundExprKind::Integer;out.value=text(e->value);break;
        case CSPARK_PG_NULL:out.kind=BoundExprKind::Null;break;
        case CSPARK_PG_BOOLEAN:out.kind=BoundExprKind::Boolean;out.value=text(e->value);break;
        case CSPARK_PG_TEXT:out.kind=BoundExprKind::Text;out.value=text(e->value);break;
        case CSPARK_PG_DATE:out.kind=BoundExprKind::Date;out.value=text(e->value);break;
        case CSPARK_PG_DECIMAL:{
            out.kind=BoundExprKind::Decimal;out.value=text(e->value);const auto dot=out.value.find('.');
            if(dot!=std::string::npos){require(out.value.find_first_not_of('0',dot+1)==std::string::npos,"fractional numeric unsupported");out.value.resize(dot);}break;
        }
        case CSPARK_PG_COMPARE:out.kind=BoundExprKind::Compare;out.value=text(e->value);break;
        case CSPARK_PG_AND:out.kind=BoundExprKind::And;break;
        case CSPARK_PG_OR:out.kind=BoundExprKind::Or;break;
        case CSPARK_PG_IS_NULL:out.kind=BoundExprKind::IsNull;break;
        case CSPARK_PG_IS_NOT_NULL:out.kind=BoundExprKind::IsNotNull;break;
        default:throw std::invalid_argument("unsupported PG expression");
        }
        for(uint32_t i=0;i<e->children;++i)out.children.push_back(linear(e->args[i],result,depth+1));return out;
    }
    Expression relational(const CsparkPgExpr *e,unsigned depth=0){
        visit(e,depth);const auto t=type(e->type);
        if(e->kind==CSPARK_PG_COLUMN){const auto &f=column(*e);return bind_column(e->relation,e->relation==1?"l":"r",seeds[e->relation-1].source_schema,f.name);}
        if(e->kind==CSPARK_PG_INTEGER){auto s=text(e->value);int64_t v=0;auto p=std::from_chars(s.data(),s.data()+s.size(),v);require(p.ec==std::errc{} && p.ptr==s.data()+s.size(),"integer literal");return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,t,false,0,0,{}, {},v,{}});}
        if(e->kind==CSPARK_PG_BOOLEAN || e->kind==CSPARK_PG_TEXT){
            auto value=text(e->value);bool boolean=e->kind==CSPARK_PG_BOOLEAN;
            require(!boolean || value=="t" || value=="f","boolean literal");
            return std::make_shared<const BoundExpression>(BoundExpression{boolean?ExpressionKind::BooleanLiteral:ExpressionKind::TextLiteral,t,false,0,0,{},boolean?"":value,boolean && value=="t",{}});
        }
        if(e->kind==CSPARK_PG_NULL)return null_expression(t);
        if(e->kind==CSPARK_PG_DATE)return date_expression(text(e->value));
        std::vector<Expression> children;for(uint32_t i=0;i<e->children;++i)children.push_back(relational(e->args[i],depth+1));
        if(e->kind==CSPARK_PG_COMPARE){require(children.size()==2,"comparison arity");return comparison_expression(text(e->value),children[0],children[1]);}
        if(e->kind==CSPARK_PG_AND || e->kind==CSPARK_PG_OR)return boolean_expression(e->kind==CSPARK_PG_AND?ExpressionKind::And:ExpressionKind::Or,children);
        if(e->kind==CSPARK_PG_IS_NULL || e->kind==CSPARK_PG_IS_NOT_NULL){require(children.size()==1,"null test arity");return null_test_expression(children[0],e->kind==CSPARK_PG_IS_NOT_NULL);}
        throw std::invalid_argument("unsupported Join expression");
    }
    Expression native_expression(const CsparkPgExpr *e,unsigned depth=0){
        visit(e,depth);
        if(e->kind==CSPARK_PG_SCALAR && e->value && !std::strcmp(e->value,"__cspark_native_series_value")){
            require(q.native_blocks && native_block_index && q.native_block[native_block_index-1].project_set && e->slot==1 && !e->relation && !e->children,"native ProjectSet marker ABI");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),false};value.name=e->value;value.integer=1;return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_SCALAR && e->value &&
            (!std::strcmp(e->value,"__cspark_native_outer_ref") || !std::strcmp(e->value,"__cspark_native_subquery") || !std::strcmp(e->value,"__cspark_native_subquery_column"))) {
            require(q.native_blocks && e->slot && !e->relation,"native scoped subquery ABI identity");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};value.name=e->value;value.integer=e->slot;
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            if(value.name=="__cspark_native_outer_ref") {
                require(e->children==1 && e->args[0] && e->args[0]->kind==CSPARK_PG_COLUMN && e->slot<=64,"native outer reference ABI shape");
                auto owner=native_block_index;for(uint32_t level=0;level<e->slot;++level){require(owner && owner<=q.native_blocks,"native outer reference ABI depth");owner=q.native_block[owner-1].parent;}require(owner && owner<=q.native_blocks,"native outer reference ABI owner");
                const auto &block=q.native_block[owner-1];const auto &column=*e->args[0];require(column.relation && column.relation<=block.inputs && block.input,"native outer reference ABI input");
                const auto &input=block.input[column.relation-1];auto schema=composition_schema(input.schema,input.fields);
                require(column.slot && column.slot<=schema.size() && unsigned(schema[column.slot-1].type.kind)==column.type && column.type==e->type,"native outer reference ABI column");
                auto bound=*bind_column(column.relation,"s"+std::to_string(column.relation),schema,schema[column.slot-1].name);bound.nullable=true;
                value.type=bound.type;value.children={std::make_shared<const BoundExpression>(std::move(bound))};
            } else {
                require(!e->children,"native subquery reference ABI arity");
                if(value.name=="__cspark_native_subquery_column") {
                    require(native_subquery_rhs && native_subquery_rhs<=q.native_blocks,"native quantified column ABI context");const auto &rhs=q.native_block[native_subquery_rhs-1];
                    auto schema=composition_schema(rhs.schema,rhs.outputs);require(e->slot<=schema.size() && unsigned(schema[e->slot-1].type.kind)==e->type,"native quantified column ABI type");value.type=schema[e->slot-1].type;
                }
            }
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_COLUMN && q.native_blocks) {
            require(e->relation && e->relation<=native_schemas.size() && e->slot && e->slot<=native_schemas[e->relation-1].size(),"native scoped column position");
            const auto &schema=native_schemas[e->relation-1];const auto &field=schema[e->slot-1];
            const auto widened=widened_integer_type(field.type);
            if(unsigned(field.type.kind)!=e->type && unsigned(widened.kind)!=e->type)
                throw std::invalid_argument("native scoped column type: source="+type_sql(field.type)+" reference="+type_sql(type(e->type)));
            auto value=*bind_column(e->relation,"s"+std::to_string(e->relation),schema,field.name);value.nullable=true;
            auto result=std::make_shared<const BoundExpression>(std::move(value));
            // PG carries compact/unsigned sources in its existing lossless
            // signed domain; keep the fixed source Schema and cast the value.
            return unsigned(field.type.kind)==e->type?result:cast_expression(std::move(result),widened);
        }
        if(e->kind==CSPARK_PG_COLUMN){const auto &f=column(*e);auto value=bind_column(e->relation,q.native_joins?text(q.aliases[e->relation-1]):e->relation==1?"l":"r",seeds[e->relation-1].source_schema,f.name);
            if(native_nullable.count(e->relation)){auto nullable=*value;nullable.nullable=true;return std::make_shared<const BoundExpression>(std::move(nullable));}
            return value;}
        if(e->kind==CSPARK_PG_WINDOW && q.native_blocks) {
            require(!e->children && e->slot,"native window reference");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            value.name="__cspark_native_window";value.integer=e->slot;
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_NATIVE_AGGREGATE && q.native_blocks) {
            require(!e->children && e->slot,"native aggregate reference");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            value.name="__cspark_native_aggregate";value.integer=e->slot;
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_analysis_numeric")==0){
            require(e->type==1 && e->precision==38 && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==CSPARK_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native analysis numeric ABI signature");
            auto lexeme=text(e->args[0]->value);validate_native_analysis_numeric(lexeme);BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};value.name="__cspark_native_analysis_numeric";
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},lexeme,0,{}}));return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_analysis_expression")==0){
            require(analysis_only && e->children==1 && e->slot,"native analysis observer ABI signature/context");BoundExpression value{ExpressionKind::Scalar,type(e->type),true};if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};value.name="__cspark_native_analysis_expression";value.integer=e->slot;value.children={native_expression(e->args[0],depth+1)};return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_range_numeric")==0){
            require(e->type==1 && e->precision==38 && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==CSPARK_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native RANGE numeric ABI signature");
            BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};value.name="__cspark_native_range_numeric";
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},canonical_native_range_numeric(text(e->args[0]->value)),0,{}}));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_GROUPING && q.native_blocks){
            require(e->children>=1 && e->children<=31 && e->type==unsigned(TypeKind::Integer),"native GROUPING signature");
            BoundExpression value{ExpressionKind::Scalar,{TypeKind::Integer},false};value.name="__cspark_native_grouping";
            for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==CSPARK_PG_NUMERIC_WIDEN){require(e->children==1,"native numeric cast arity");return native_expression(e->args[0],depth+1);}
        BoundExpression value{ExpressionKind::Null,type(e->type),true};
        if(e->type==unsigned(TypeKind::Decimal) && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
        if(e->kind==CSPARK_PG_CAST && value.type.kind==TypeKind::Decimal && e->children==1 &&
            e->args[0]->kind==CSPARK_PG_DECIMAL) {
            // The declared fixed cast is the public numeric boundary. Bind the
            // canonical numeric text directly at that boundary instead of first
            // inferring a narrower/different scale from this Portal's value.
            BoundExpression source{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text(e->args[0]->value),0,{}};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),value.type);
        }
        for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
        switch(e->kind){
        case CSPARK_PG_INTEGER:{value.kind=ExpressionKind::Integer;const auto literal=text(e->value);const auto parsed=std::from_chars(literal.data(),literal.data()+literal.size(),value.integer);require(parsed.ec==std::errc{} && parsed.ptr==literal.data()+literal.size(),"native integer literal");break;}
        case CSPARK_PG_NULL:break;
        case CSPARK_PG_BOOLEAN:value.kind=ExpressionKind::BooleanLiteral;require(text(e->value)=="t" || text(e->value)=="f","native boolean literal");value.integer=text(e->value)=="t";break;
        case CSPARK_PG_DATE:
        case CSPARK_PG_TEXT: {
            const auto literal=text(e->value);
            const auto target=value.type;
            require(e->kind!=CSPARK_PG_DATE || target.kind==TypeKind::Date,"native date literal type");
            require(target.kind==TypeKind::Varchar || target.kind==TypeKind::Date || target.kind==TypeKind::Uuid ||
                target.kind==TypeKind::Blob || target.kind==TypeKind::Timestamp || target.kind==TypeKind::Time ||
                target.kind==TypeKind::TimestampTz,"native text literal type");
            value.kind=ExpressionKind::TextLiteral;value.type={TypeKind::Varchar};value.nullable=false;value.name=literal;
            return cast_expression(std::make_shared<const BoundExpression>(std::move(value)),target);
        }
        case CSPARK_PG_DOUBLE:value.kind=ExpressionKind::DoubleLiteral;value.name=text(e->value);break;
        case CSPARK_PG_DECIMAL: {
            const auto literal=text(e->value);
            if(e->precision) {
                BoundExpression source{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},literal,0,{}};
                return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),value.type);
            }
            if(literal.find('.')!=std::string::npos)return decimal_expression(literal);
            // The admitted unconstrained integral NUMERIC parameter domain is
            // DECIMAL(38,0), including values without a decimal point.
            BoundExpression source{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},literal,0,{}};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),{TypeKind::Decimal,38,0});
        }
        case CSPARK_PG_COMPARE:value.kind=ExpressionKind::Compare;value.name=text(e->value);break;
        case CSPARK_PG_AND:value.kind=ExpressionKind::And;break;
        case CSPARK_PG_OR:value.kind=ExpressionKind::Or;break;
        case CSPARK_PG_IS_NULL:value.kind=ExpressionKind::IsNull;break;
        case CSPARK_PG_IS_NOT_NULL:value.kind=ExpressionKind::IsNotNull;break;
        case CSPARK_PG_CAST:value.kind=ExpressionKind::Cast;break;
        case CSPARK_PG_COALESCE:value.kind=ExpressionKind::Coalesce;break;
        case CSPARK_PG_CASE:value.kind=ExpressionKind::Case;break;
        case CSPARK_PG_AGGREGATE:
        case CSPARK_PG_SCALAR:value.kind=ExpressionKind::Scalar;value.name=text(e->value);break;
        case CSPARK_PG_ARITHMETIC:{const auto op=text(e->value);
            require(op=="+" || op=="-" || op=="*" || op=="/","unsupported native arithmetic operator");
            require(value.children.size()==2 || ((op=="+" || op=="-") && value.children.size()==1),"native arithmetic arity");
            value.kind=op=="+"?ExpressionKind::Add:op=="-"?ExpressionKind::Subtract:
                op=="*"?ExpressionKind::Multiply:ExpressionKind::Divide;
            if(value.children.size()==1){if(op=="+")return value.children[0];
                value.children.insert(value.children.begin(),std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,value.type,false}));}
            break;}
        default:throw std::invalid_argument("unsupported native Query value expression");
        }
        return std::make_shared<const BoundExpression>(std::move(value));
    }
    Schema composition_schema(const CsparkPgField *fields,uint32_t count) {
        require(fields && count && count<=10000,"native scoped Schema dimensions");Schema schema;
        for(uint32_t i=0;i<count;++i){const auto &f=fields[i];auto t=type(f.type);if(f.type==1)t={TypeKind::Decimal,analysis_only && !f.precision?38:f.precision,f.scale};schema.push_back({f.id,text(f.name),t,bool(f.nullable)});}
        validate_schema(schema);return schema;
    }
    NativeQueryGenerator native_generator(const CsparkPgNativeGenerator &g){
        require((g.type==0 || g.type==5) && g.ordinality<=1 && g.start && g.end && g.step,"native generator ABI dimensions");
        return {type(g.type),native_expression(g.start),native_expression(g.end),native_expression(g.step),bool(g.ordinality)};
    }
    BoundPlan composition_build() {
        require(q.native_relations<=1 && q.native_binder_values<=1 && q.native_binder_types<=1 && q.native_with_ties<=1,"native relation/VALUES/Binder marker");
        require(q.native_block && q.native_blocks<=128 && q.native_root==q.native_blocks,"native block dimensions");
        BoundPlan result;result.format_version=3;result.native_query=true;result.native_query_version=q.native_binder_values?21:(q.native_relations || q.native_binder_types)?19:analysis_only?18:9;result.native_analysis_only=analysis_only;result.native_root=q.native_root;result.relational=LogicalPlan{};
        for(uint32_t i=0;i<q.sources;++i){TableDefinition source;source.schema=seeds[i].source_schema;source.snapshot=seeds[i].snapshot;result.relational->relations.push_back({i+1,seeds[i].source_name,"s"+std::to_string(i+1),source});}
        for(uint32_t n=0;n<q.native_blocks;++n){native_block_index=n+1;const auto &b=q.native_block[n];NativeQueryBlock out;require(b.with_ties<=1,"native WITH TIES marker ABI");out.with_ties=b.with_ties;
            require(b.kind<=6 && b.inputs<=32 && b.joins<=63 && b.outputs && b.outputs<=10000 && b.groups<=10000 && b.orders<=10000,"native block ABI limits");
            require((!b.inputs || b.input) && (!b.joins || b.join) && (!b.groups || b.group) && (!b.orders || b.order) && (b.kind || b.target),"native block ABI arrays");
            out.kind=static_cast<NativeQueryKind>(b.kind);if(b.kind>=3)result.native_query_version=std::max(result.native_query_version,12u);out.left=b.left;out.right=b.right;out.aggregation=b.aggregation;out.distinct=b.distinct;out.materialized=b.materialized;out.join_root=b.join_root;
            out.output_schema=composition_schema(b.schema,b.outputs);native_schemas.clear();
            for(uint32_t i=0;i<b.inputs;++i){const auto &input=b.input[i];auto schema=composition_schema(input.schema,input.fields);native_schemas.push_back(schema);NativeQueryInput value{input.source,input.query,text(input.alias),std::move(schema)};
                require(input.kind<=2 && input.rows<=10000 && (!input.rows || input.values) && input.infer_numeric_columns<=10000 && (!input.infer_numeric_columns || input.infer_numeric_column),"native input ABI dimensions");value.kind=static_cast<NativeQueryInputKind>(input.kind);
                if(input.generator){value.generator=native_generator(*input.generator);result.native_query_version=22;}
                require(uint64_t(input.rows)*input.fields<=10000,"native VALUES ABI cell budget");
                if(input.kind || input.rows || input.infer_numeric_columns)result.native_query_version=std::max(result.native_query_version,18u);
                for(uint32_t row=0;row<input.rows;++row){std::vector<Expression> cells;for(uint32_t col=0;col<input.fields;++col)cells.push_back(native_expression(input.values[row*input.fields+col]));value.rows.push_back(std::move(cells));}
                for(uint32_t col=0;col<input.infer_numeric_columns;++col)value.infer_numeric_columns.push_back(input.infer_numeric_column[col]);out.inputs.push_back(std::move(value));}
            if(b.project_set){require(b.project_set->phase<=3,"native ProjectSet phase ABI");out.project_set=NativeQueryProjectSet{native_generator(b.project_set->generator),static_cast<NativeQueryProjectSetPhase>(b.project_set->phase)};result.native_query_version=22;}
            if(b.kind)native_schemas.push_back(out.output_schema);
            for(uint32_t i=0;i<b.joins;++i){const auto &j=b.join[i];out.joins.push_back({j.source,j.left,j.right,static_cast<NativeJoinKind>(j.kind),j.condition?native_expression(j.condition):Expression{}});}
            if(b.filter)out.filter=native_expression(b.filter);if(b.having)out.having=native_expression(b.having);
            for(uint32_t i=0;i<b.groups;++i)out.groups.push_back(native_expression(b.group[i]));
            for(uint32_t i=0;i<b.orders;++i)out.order.push_back({native_expression(b.order[i].expression),bool(b.order[i].descending),bool(b.order[i].nulls_first)});
            if(!b.kind)for(uint32_t i=0;i<b.outputs;++i)out.projections.push_back({text(b.target[i].name),native_expression(b.target[i].expression)});
            if(analysis_only && !b.kind)for(size_t i=0;i<out.projections.size();++i)
                out.output_schema[i].type=out.projections[i].expression->type;
            require(b.windows<=10000 && (!b.windows || b.window),"native window ABI dimensions");
            for(uint32_t i=0;i<b.windows;++i){const auto &w=b.window[i];NativeQueryWindow window;
                require(w.arguments<=100 && w.partitions<=10000 && w.orders<=10000 && (!w.arguments || w.argument) && (!w.partitions || w.partition) && (!w.orders || w.order),"native window ABI arrays");
                window.function=text(w.function);window.type=type(w.type);if(w.type==1)window.type={TypeKind::Decimal,w.precision?w.precision:38,w.scale};
                for(uint32_t j=0;j<w.arguments;++j)window.arguments.push_back(native_expression(w.argument[j]));
                for(uint32_t j=0;j<w.partitions;++j)window.partitions.push_back(native_expression(w.partition[j]));
                for(uint32_t j=0;j<w.orders;++j)window.order.push_back({native_expression(w.order[j].expression),bool(w.order[j].descending),bool(w.order[j].nulls_first)});
                window.start=static_cast<NativeWindowBoundary>(w.start);window.end=static_cast<NativeWindowBoundary>(w.end);window.start_offset=w.start_offset;window.end_offset=w.end_offset;
                window.frame_unit=static_cast<NativeWindowFrameUnit>(w.frame_unit);window.exclusion=static_cast<NativeWindowExclusion>(w.exclusion);
                if(w.filter)window.filter=native_expression(w.filter);
                if(w.start_expression)window.start_expression=native_expression(w.start_expression);
                if(w.end_expression)window.end_expression=native_expression(w.end_expression);
                std::function<LocalCalendarOffset(const CsparkPgCalendarOffset *,unsigned)> calendar=[&](const CsparkPgCalendarOffset *v,unsigned depth){
                    require(v && depth<64 && v->operation<=6 && v->arguments<=2 && (!v->arguments || v->args),"native calendar ABI dimensions");LocalCalendarOffset out{v->months,v->days,v->micros,v->infinity};out.operation=v->operation;if(v->factor)out.factor=native_expression(v->factor);for(uint32_t j=0;j<v->arguments;++j)out.arguments.push_back(calendar(v->args[j],depth+1));return out;
                };
                if(w.start_calendar)window.start_calendar=calendar(w.start_calendar,0);if(w.end_calendar)window.end_calendar=calendar(w.end_calendar,0);
                if(window.start_expression || window.end_expression || window.start_calendar || window.end_calendar)result.native_query_version=std::max(result.native_query_version,17u);
                const bool extended=w.frame_unit || w.exclusion || window.function=="percent_rank" || window.function=="cume_dist";
                result.native_query_version=std::max(result.native_query_version,native_count_compat(window.function,window.arguments.size())?16u:native_extended_window(window.function,bool(window.filter))?15u:extended?11u:10u);
                out.windows.push_back(std::move(window));
            }
            require(b.aggregates<=10000 && (!b.aggregates || b.aggregate),"native aggregate ABI dimensions");
            for(uint32_t i=0;i<b.aggregates;++i){const auto &a=b.aggregate[i];NativeQueryAggregate aggregate;
                require(a.arguments<=100 && (!a.arguments || a.argument),"native aggregate ABI arrays");
                aggregate.function=text(a.function);aggregate.type=type(a.type);
                if(a.type==1)aggregate.type={TypeKind::Decimal,a.precision?a.precision:38,a.scale};
                aggregate.distinct=bool(a.distinct);
                for(uint32_t j=0;j<a.arguments;++j)aggregate.arguments.push_back(native_expression(a.argument[j]));
                if(a.filter)aggregate.filter=native_expression(a.filter);
                const bool compatible=native_count_compat(aggregate.function,aggregate.arguments.size());
                out.aggregates.push_back(std::move(aggregate));result.native_query_version=std::max(result.native_query_version,compatible?16u:13u);
            }
            require(b.grouping_sets<=4096 && (!b.grouping_sets || (b.grouping_set_sizes && b.grouping_set)),"native grouping sets ABI dimensions");
            for(uint32_t i=0;i<b.grouping_sets;++i){require(b.grouping_set_sizes[i]<=b.groups && (!b.grouping_set_sizes[i] || b.grouping_set[i]),"native grouping set ABI array");std::vector<uint32_t> set;for(uint32_t j=0;j<b.grouping_set_sizes[i];++j)set.push_back(b.grouping_set[i][j]);out.grouping_sets.push_back(std::move(set));}
            std::function<bool(const Expression &)> grouping=[&](const Expression &e){if(!e)return false;if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_native_grouping")return true;for(const auto &c:e->children)if(grouping(c))return true;return false;};
            bool has_grouping=!out.grouping_sets.empty() || grouping(out.having);for(const auto &o:out.projections)has_grouping=has_grouping || grouping(o.expression);for(const auto &o:out.order)has_grouping=has_grouping || grouping(o.expression);for(const auto &w:out.windows){for(const auto &a:w.arguments)has_grouping=has_grouping || grouping(a);for(const auto &a:w.partitions)has_grouping=has_grouping || grouping(a);for(const auto &a:w.order)has_grouping=has_grouping || grouping(a.expression);}
            if(has_grouping)result.native_query_version=std::max(result.native_query_version,14u);
            require(b.distinct_on<=10000 && (!b.distinct_on || b.distinct_on_expression),"native DISTINCT ON ABI dimensions");
            for(uint32_t i=0;i<b.distinct_on;++i)out.distinct_on.push_back(native_expression(b.distinct_on_expression[i]));
            if(b.distinct_on)result.native_query_version=std::max(result.native_query_version,19u);
            require(b.parent<=128 && b.subqueries<=10000 && (!b.subqueries || b.subquery),"native subquery ABI dimensions");out.parent=b.parent;
            for(uint32_t i=0;i<b.subqueries;++i){const auto &s=b.subquery[i];require(s.kind<=3,"native subquery ABI kind");native_subquery_rhs=s.query;out.subqueries.push_back({static_cast<NativeQuerySubqueryKind>(s.kind),s.query,s.test?native_expression(s.test):Expression{}});native_subquery_rhs=0;}
            if(b.parent || b.subqueries)result.native_query_version=std::max(result.native_query_version,20u);
            out.has_slice=b.has_slice;if(b.has_limit)out.limit=b.limit;out.offset=b.offset;result.native_blocks.push_back(std::move(out));
        }
        result.relational->output_schema=result.native_blocks.back().output_schema;if(q.native_with_ties)result.native_query_version=23;if(analysis_only)validate_native_analysis({result});else validate_bound_plan(result);return result;
    }
    BoundPlan native_build(){
        if(q.native_blocks)return composition_build();
        require((q.native_joins ? q.sources>=3 && !q.join && q.native_join : (q.sources==1?!q.join:q.sources==2 && q.join)) && !q.group && q.aliases,"native one-source SELECT or two-source Join shape");
        require(q.native_join_kind<=3 && (!q.native_join_kind || q.sources==2),"native Join kind/source shape");
        require(q.native_joins || (!q.native_join_root && !q.native_join),"native Join tree context missing");
        BoundPlan result;result.format_version=3;result.native_query=true;result.native_query_version=q.native_joins?8:q.native_join_kind>=2?7:q.native_join_kind?6:q.native_orders || q.native_has_slice?5:q.sources==1?4:q.aggregation?3:2;
        result.native_join_kind=static_cast<NativeJoinKind>(q.native_join_kind);result.native_aggregation=q.aggregation;LogicalPlan select;
        if(q.native_joins) {
            require(q.native_joins==2*q.sources-1 && q.native_join_root==q.native_joins,"native Join tree dimensions");
            std::vector<std::set<uint32_t>> sources(q.native_joins+1);
            for(uint32_t i=0;i<q.native_joins;++i){const auto &node=q.native_join[i];
                require(node.kind<=3,"native Join tree kind");
                if(node.source){require(node.source<=q.sources && !node.left && !node.right && !node.condition && !node.kind,"native Join leaf");sources[i+1].insert(node.source);}
                else {require(node.left && node.right && node.left<=i && node.right<=i && node.condition,"native Join child");
                    sources[i+1]=sources[node.left];sources[i+1].insert(sources[node.right].begin(),sources[node.right].end());
                    if(node.kind==1 || node.kind==3)native_nullable.insert(sources[node.right].begin(),sources[node.right].end());
                    if(node.kind==2 || node.kind==3)native_nullable.insert(sources[node.left].begin(),sources[node.left].end());}
            }
            for(uint32_t i=0;i<q.native_joins;++i){const auto &node=q.native_join[i];result.native_joins.push_back({node.source,node.left,node.right,static_cast<NativeJoinKind>(node.kind),node.condition?native_expression(node.condition):Expression{}});}
            result.native_join_root=q.native_join_root;
        } else {
            if(q.native_join_kind==1 || q.native_join_kind==3)native_nullable.insert(2);
            if(q.native_join_kind==2 || q.native_join_kind==3)native_nullable.insert(1);
        }
        require(q.native_groups<=10000 && (!q.native_groups || q.native_group),"native group dimensions");
        for(uint32_t i=0;i<q.native_groups;++i)result.native_groups.push_back(native_expression(q.native_group[i]));
        if(q.having)result.native_having=native_expression(q.having);
        require(q.native_orders<=10000 && (!q.native_orders || q.native_order),"native ordering dimensions");
        for(uint32_t i=0;i<q.native_orders;++i)result.native_order.push_back({native_expression(q.native_order[i].expression),bool(q.native_order[i].descending),bool(q.native_order[i].nulls_first)});
        result.native_has_slice=q.native_has_slice;
        require(q.native_has_slice || (!q.native_has_limit && !q.native_offset),"native slice context missing");
        if(q.native_has_limit)result.native_limit=q.native_limit;
        result.native_offset=q.native_offset;
        for(uint32_t i=0;i<q.sources;++i){TableDefinition source;source.schema=seeds[i].source_schema;source.snapshot=seeds[i].snapshot;
            select.relations.push_back({i+1,seeds[i].source_name,text(q.aliases[i]),source});}
        if(q.join)select.join_condition=native_expression(q.join);if(q.filter)select.filter=native_expression(q.filter);
        for(uint32_t i=0;i<q.outputs;++i){auto value=native_expression(q.target[i].expression);const auto name=text(q.target[i].name);
            select.output_schema.push_back({i+1,name,value->type,true});select.projections.push_back({name,value});}
        result.relational=std::move(select);validate_bound_plan(result);return result;
    }
    BoundPlan build(){
        if(q.sources==2){
            require(q.join && !q.having && q.aliases,"Join shape");plan.format_version=3;LogicalPlan logical;
            for(uint32_t i=0;i<2;++i){TableDefinition table;table.schema=seeds[i].source_schema;table.snapshot=seeds[i].snapshot;logical.relations.push_back({i+1,seeds[i].source_name,text(q.aliases[i]),table});}
            logical.join_condition=relational(q.join);if(q.filter)logical.filter=relational(q.filter);if(q.group)logical.group_key=relational(q.group);
            for(uint32_t i=0;i<q.outputs;++i){
                const auto &target=q.target[i];require(target.expression,"missing output");const auto *e=target.expression;BoundProjection output;output.name=text(target.name);
                bool nullable=true;DataType adopted;
                if(e->kind==CSPARK_PG_AGGREGATE){
                    const auto function=text(e->value);require(e->children<=1,"aggregate arity");if(e->children)output.expression=relational(e->args[0]);
                    if(function=="sum"){output.aggregate=AggregateFunction::Sum;require(bool(output.expression),"SUM argument");adopted=sum_type(output.expression->type);}
                    else if(function=="count" || function=="count_star"){output.aggregate=AggregateFunction::Count;adopted={};nullable=false;require((function=="count_star")==!output.expression,"COUNT arity");}
                    else if(function=="min" || function=="max"){output.aggregate=function=="min"?AggregateFunction::Min:AggregateFunction::Max;require(bool(output.expression),"MIN/MAX argument");adopted=output.expression->type;}
                    else throw std::invalid_argument("unsupported Join aggregate");
                }else {output.expression=relational(e);adopted=output.expression->type;nullable=output.expression->nullable;}
                logical.output_schema.push_back({i+1,output.name,adopted,nullable});logical.projections.push_back(std::move(output));
            }
            plan.relational=std::move(logical);validate_bound_plan(plan);return plan;
        }
        require(!q.join,"unexpected Join");plan=seeds[0];plan.nodes.clear();plan.format_version=2;
        BoundPlanNode scan;scan.id=1;scan.kind=BoundNodeKind::Scan;plan.nodes.push_back(scan);
        if(q.filter){BoundPlanNode filter;filter.id=2;filter.input=1;filter.kind=BoundNodeKind::Filter;filter.predicate=linear(q.filter);plan.nodes.push_back(std::move(filter));}
        bool has_aggregate=q.aggregation;for(uint32_t i=0;i<q.outputs;++i){require(q.target[i].expression,"missing output");has_aggregate|=q.target[i].expression->kind==CSPARK_PG_AGGREGATE;}
        plan.format_version=has_aggregate?2:1;
        aggregate.id=plan.nodes.size()+1;aggregate.input=plan.nodes.back().id;aggregate.kind=has_aggregate?BoundNodeKind::AggregateSet:BoundNodeKind::Project;
        if(q.group){require(has_aggregate,"grouping without aggregate");auto e=linear(q.group);require(e.kind==BoundExprKind::Column,"group requires column");const auto &field=column(*q.group);aggregate.group=PlanOutput{{1,"__group_result",field.type,field.nullable},e};}
        for(uint32_t i=0;i<q.outputs;++i){
            const auto &target=q.target[i];auto e=linear(target.expression,has_aggregate);bool nullable=true;
            if(has_aggregate){require(e.kind==BoundExprKind::Column,"aggregate projection requires state/group");nullable=e.field_id==1 && q.group?aggregate.group->field.nullable:aggregate.aggregates.at(e.field_id-(q.group?2:1)).field.nullable;}
            else {require(target.expression->kind==CSPARK_PG_COLUMN,"projection requires column");nullable=column(*target.expression).nullable;}
            aggregate.outputs.push_back({{i+1,text(target.name),e.type,nullable},e});
        }
        if(q.having){require(has_aggregate,"HAVING without aggregate");aggregate.having=linear(q.having,true);}
        plan.nodes.push_back(aggregate);validate_bound_plan(plan);return plan;
    }
};
void error(CsparkPgError *out,const char *state,const char *message) noexcept {
    if(!out)return;std::strncpy(out->sqlstate,state,5);out->sqlstate[5]=0;std::strncpy(out->message,message,4096);out->message[4096]=0;
}
template<class F> void *guard(CsparkPgError *out,F action) noexcept {
    try{return action();}catch(const std::bad_alloc &){error(out,"53200","frontend allocation failed");}
    catch(const std::invalid_argument &e){error(out,"0A000",e.what());}catch(const std::exception &e){error(out,"XX000",e.what());}catch(...){error(out,"XX000","unknown frontend exception");}return nullptr;
}
PlanHandle *handle(BoundPlan plan){
    auto result=std::make_unique<PlanHandle>();result->wire=encode_bound_plan(plan);
    result->schema=statement_query_schema(plan);
    result->plan=std::move(plan);return result.release();
}
}
void *retain_pg_graph_plan(const BoundPlan &plan) {
    auto result=std::make_unique<PlanHandle>();
    auto wire=encode_bound_plan(plan);
    require(wire.size()<=512*1024 && wire.find('\0')==std::string::npos,"invalid binding wire size/NUL");
    result->plan=decode_bound_plan(wire);
    result->schema=statement_query_schema(result->plan);
    result->wire=std::move(wire);
    return result.release();
}
} // namespace cspark
extern "C" {
void *cspark_pg_decode_plan(const char *wire,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    auto statement=cspark::decode_statement(cspark::Adapter::text_wire(wire));
    auto p=std::unique_ptr<cspark::PlanHandle>(cspark::handle(std::move(statement.query)));
    if(statement.insert_target){p->schema.clear();p->wire=wire;}
    return p.release();
});}
void *cspark_pg_insert_plan(const char *query,const char *target,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    cspark::StatementPlan statement{cspark::decode_bound_plan(cspark::Adapter::text_wire(query)),
                                  cspark::decode_bound_plan(cspark::Adapter::text_wire(target))};
    const auto wire=cspark::encode_statement(statement);
    auto p=std::unique_ptr<cspark::PlanHandle>(cspark::handle(std::move(statement.query)));
    p->schema.clear();p->wire=wire;return p.release();
});}
void *cspark_pg_binding(const char *wire,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    auto plan=cspark::decode_bound_plan(cspark::Adapter::text_wire(wire));cspark::require(!plan.relational,"expected source binding");
    auto p=std::unique_ptr<cspark::PlanHandle>(cspark::handle(std::move(plan)));p->schema=p->plan.source_schema;return p.release();
});}
void *cspark_pg_adapt(const CsparkPgQuery *q,CsparkPgError *error){return cspark::guard(error,[&]()->void *{cspark::require(q && q->sources<=2,"ordinary query requires at most two sources");return cspark::handle(cspark::Adapter(*q).build());});}
void *cspark_pg_adapt_native_query(const CsparkPgQuery *q,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    cspark::require(q && (q->sources>=1 || q->native_blocks) && q->sources<=(q->native_blocks?128u:32u) && !q->group,"native Query requires one to 32 sources");
    return cspark::handle(cspark::Adapter(*q).native_build());
});}
void *cspark_pg_adapt_native_analysis(const CsparkPgQuery *q,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    cspark::require(q && q->native_blocks && !q->group,"native analysis requires scoped query");auto result=std::make_unique<cspark::PlanHandle>();result->plan=cspark::Adapter(*q,true).composition_build();result->analysis_only=true;result->wire=cspark::encode_native_analysis({result->plan});return result.release();
});}
void *cspark_pg_native_analysis_result(const char *wire,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    cspark::require(wire && std::strlen(wire)<=512*1024,"native analysis result wire limit");return new cspark::NativeAnalysisResult(cspark::decode_native_analysis_result(wire));
});}
uint32_t cspark_pg_native_analysis_field_count(const void *p){return p?static_cast<const cspark::NativeAnalysisResult *>(p)->fields.size():0;}
uint32_t cspark_pg_native_analysis_expression_count(const void *p){return p?static_cast<const cspark::NativeAnalysisResult *>(p)->expressions.size():0;}
int cspark_pg_native_analysis_field(const void *p,uint32_t index,CsparkPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &fields=static_cast<const cspark::NativeAnalysisResult *>(p)->fields;if(index>=fields.size())return 0;const auto &f=fields[index];*out={};out->id=index+1;out->name=f.name.c_str();out->nullable=1;*kernel_type=f.type.kernel_type.c_str();*has_public_type=bool(f.type.public_type);if(f.type.public_type){out->type=unsigned(f.type.public_type->kind);out->precision=f.type.public_type->precision;out->scale=f.type.public_type->scale;}return 1;
}
int cspark_pg_native_analysis_expression(const void *p,uint32_t index,CsparkPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &types=static_cast<const cspark::NativeAnalysisResult *>(p)->expressions;if(index>=types.size())return 0;const auto &f=types[index];*out={};out->id=f.id;out->name="";out->nullable=1;*kernel_type=f.kernel_type.c_str();*has_public_type=bool(f.public_type);if(f.public_type){out->type=unsigned(f.public_type->kind);out->precision=f.public_type->precision;out->scale=f.public_type->scale;}return 1;
}
void cspark_pg_native_analysis_result_free(void *p){delete static_cast<cspark::NativeAnalysisResult *>(p);}
int cspark_pg_native_signature(const char *cached,const void *bound,CsparkPgError *error){return cspark::guard(error,[&]()->void *{
    cspark::require(bound && cached && !static_cast<const cspark::PlanHandle *>(bound)->analysis_only,"missing native signature or analysis template");
    const auto expected=cspark::decode_bound_plan(cached);
    const auto &actual=static_cast<const cspark::PlanHandle *>(bound)->plan;
    cspark::require(expected.native_query && actual.native_query && expected.native_query_version==actual.native_query_version && expected.native_join_kind==actual.native_join_kind &&
        expected.native_aggregation==actual.native_aggregation && expected.native_groups.size()==actual.native_groups.size() &&
        bool(expected.native_having)==bool(actual.native_having) && expected.relational && actual.relational &&
        expected.relational->relations.size()==actual.relational->relations.size() &&
        bool(expected.relational->join_condition)==bool(actual.relational->join_condition) &&
        expected.native_order.size()==actual.native_order.size() && expected.native_has_slice==actual.native_has_slice,
        "parameter binding changed native source/Join/terminal signature");
    std::function<bool(const cspark::Expression &,const cspark::Expression &)> range_signature;
    range_signature=[&](const cspark::Expression &a,const cspark::Expression &b){
        if(!a || !b)return bool(a)==bool(b);
        // Fixed NUMERIC parameters use a typed NULL in the cached template,
        // and a text-to-DECIMAL literal carrier in this Portal. Both represent
        // one value at the same declared boundary, not a computation change.
        const auto fixed_numeric_value=[](const cspark::Expression &value){
            using E=cspark::ExpressionKind;
            if(value->type.kind!=cspark::TypeKind::Decimal)return false;
            if((value->kind==E::Null || value->kind==E::DecimalLiteral) && value->children.empty())return true;
            if(value->kind!=E::Cast || value->children.size()!=1)return false;
            const auto &child=value->children[0];
            return child && child->children.empty() &&
                ((child->kind==E::TextLiteral && child->type.kind==cspark::TypeKind::Varchar) ||
                 ((child->kind==E::Null || child->kind==E::DecimalLiteral) && child->type==value->type));
        };
        if(a->type==b->type && fixed_numeric_value(a) && fixed_numeric_value(b))return true;
        if(a->type!=b->type || a->children.size()!=b->children.size() || a->relation_id!=b->relation_id || a->column_id!=b->column_id || a->qualifier!=b->qualifier)return false;
        const auto literal=[](cspark::ExpressionKind k){using E=cspark::ExpressionKind;return k==E::Null || k==E::Integer || k==E::BooleanLiteral || k==E::TextLiteral || k==E::DecimalLiteral || k==E::DoubleLiteral;};
        if(literal(a->kind) && literal(b->kind))return a->children.empty() && b->children.empty();
        if(a->kind!=b->kind || a->name!=b->name || a->integer!=b->integer)return false;
        for(size_t j=0;j<a->children.size();++j)if(!range_signature(a->children[j],b->children[j]))return false;return true;
    };
    std::function<bool(const cspark::LocalCalendarOffset &,const cspark::LocalCalendarOffset &)> calendar_signature;
    calendar_signature=[&](const cspark::LocalCalendarOffset &a,const cspark::LocalCalendarOffset &b){
        if((a.operation<=1?0:a.operation)!=(b.operation<=1?0:b.operation) || a.arguments.size()!=b.arguments.size() || bool(a.factor)!=bool(b.factor))return false;
        if(a.factor && !range_signature(*a.factor,*b.factor))return false;
        for(size_t j=0;j<a.arguments.size();++j)if(!calendar_signature(a.arguments[j],b.arguments[j]))return false;return true;
    };
    const auto generator_signature=[&](const cspark::NativeQueryGenerator &a,const cspark::NativeQueryGenerator &b){return a.type==b.type && a.ordinality==b.ordinality && range_signature(a.start,b.start) && range_signature(a.end,b.end) && range_signature(a.step,b.step);};
    cspark::require(expected.native_root==actual.native_root && expected.native_blocks.size()==actual.native_blocks.size(),"parameter binding changed native scoped query count");
    for(size_t i=0;i<expected.native_blocks.size();++i){const auto &a=expected.native_blocks[i],&b=actual.native_blocks[i];
        cspark::require(a.kind==b.kind && a.left==b.left && a.right==b.right && a.materialized==b.materialized && a.distinct==b.distinct && a.aggregation==b.aggregation && a.inputs.size()==b.inputs.size() && a.joins.size()==b.joins.size() && a.join_root==b.join_root && a.output_schema==b.output_schema && a.groups.size()==b.groups.size() && a.grouping_sets==b.grouping_sets && a.order.size()==b.order.size() && a.has_slice==b.has_slice && bool(a.filter)==bool(b.filter) && bool(a.having)==bool(b.having),"parameter binding changed native block signature");
        cspark::require(a.with_ties==b.with_ties,"parameter binding changed native WITH TIES signature");
        cspark::require(bool(a.project_set)==bool(b.project_set) && (!a.project_set || (a.project_set->phase==b.project_set->phase && generator_signature(a.project_set->generator,b.project_set->generator))),"parameter binding changed native ProjectSet signature");
        cspark::require(a.parent==b.parent && a.subqueries.size()==b.subqueries.size(),"parameter binding changed native lexical subquery signature");
        for(size_t j=0;j<a.subqueries.size();++j){const auto &x=a.subqueries[j],&y=b.subqueries[j];cspark::require(x.kind==y.kind && x.query==y.query && range_signature(x.test,y.test),"parameter binding changed native subquery predicate signature");}
        cspark::require(a.distinct_on.size()==b.distinct_on.size(),"parameter binding changed native DISTINCT ON count");
        for(size_t j=0;j<a.distinct_on.size();++j)
            cspark::require(range_signature(a.distinct_on[j],b.distinct_on[j]),"parameter binding changed native DISTINCT ON key signature");
        cspark::require(a.aggregates.size()==b.aggregates.size(),"parameter binding changed native aggregate count");
        for(size_t j=0;j<a.aggregates.size();++j){const auto &x=a.aggregates[j],&y=b.aggregates[j];
            cspark::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() &&
                x.distinct==y.distinct && bool(x.filter)==bool(y.filter),"parameter binding changed native aggregate signature");}
        cspark::require(a.windows.size()==b.windows.size(),"parameter binding changed native window count");
        for(size_t j=0;j<a.windows.size();++j){const auto &x=a.windows[j],&y=b.windows[j];cspark::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() && x.partitions.size()==y.partitions.size() && x.order.size()==y.order.size() && x.start==y.start && x.end==y.end && x.frame_unit==y.frame_unit && x.exclusion==y.exclusion && bool(x.filter)==bool(y.filter),"parameter binding changed native window signature");cspark::require(range_signature(x.start_expression,y.start_expression) && range_signature(x.end_expression,y.end_expression) && bool(x.start_calendar)==bool(y.start_calendar) && bool(x.end_calendar)==bool(y.end_calendar) && (!x.start_calendar || calendar_signature(*x.start_calendar,*y.start_calendar)) && (!x.end_calendar || calendar_signature(*x.end_calendar,*y.end_calendar)),"parameter binding changed native RANGE declaration");for(size_t k=0;k<x.order.size();++k)cspark::require(x.order[k].descending==y.order[k].descending && x.order[k].nulls_first==y.order[k].nulls_first,"parameter binding changed native window order");}
        for(size_t j=0;j<a.inputs.size();++j){const auto &x=a.inputs[j],&y=b.inputs[j];
            cspark::require(x.source==y.source && x.query==y.query && x.alias==y.alias && x.schema==y.schema &&
                x.kind==y.kind && bool(x.generator)==bool(y.generator) && (!x.generator || generator_signature(*x.generator,*y.generator)) && x.rows.size()==y.rows.size() && x.infer_numeric_columns==y.infer_numeric_columns,
                "parameter binding changed native input signature");
            for(size_t row=0;row<x.rows.size();++row){
                cspark::require(x.rows[row].size()==y.rows[row].size(),"parameter binding changed native VALUES row width");
                for(size_t column=0;column<x.rows[row].size();++column)
                    cspark::require(range_signature(x.rows[row][column],y.rows[row][column]),"parameter binding changed native VALUES cell signature");
            }
        }
        for(size_t j=0;j<a.joins.size();++j)cspark::require(a.joins[j].source==b.joins[j].source && a.joins[j].left==b.joins[j].left && a.joins[j].right==b.joins[j].right && a.joins[j].kind==b.joins[j].kind,"parameter binding changed native scoped Join signature");
        for(size_t j=0;j<a.order.size();++j)cspark::require(a.order[j].descending==b.order[j].descending && a.order[j].nulls_first==b.order[j].nulls_first,"parameter binding changed native scoped order signature");
    }
    cspark::require(expected.native_join_root==actual.native_join_root && expected.native_joins.size()==actual.native_joins.size(),"parameter binding changed native Join tree signature");
    for(size_t i=0;i<expected.native_joins.size();++i){const auto &a=expected.native_joins[i],&b=actual.native_joins[i];
        cspark::require(a.source==b.source && a.left==b.left && a.right==b.right && a.kind==b.kind && bool(a.condition)==bool(b.condition),"parameter binding changed native Join tree signature");}
    for(size_t i=0;i<expected.native_order.size();++i)
        cspark::require(expected.native_order[i].descending==actual.native_order[i].descending &&
            expected.native_order[i].nulls_first==actual.native_order[i].nulls_first,
            "parameter binding changed native ordering signature");
    for(size_t i=0;i<expected.relational->relations.size();++i) {
        const auto &a=expected.relational->relations[i],&b=actual.relational->relations[i];
        cspark::require(a.id==b.id && a.table==b.table && a.alias==b.alias && a.definition.schema==b.definition.schema,
            "parameter binding changed native source signature");
    }
    cspark::require(cspark::statement_query_schema(expected)==static_cast<const cspark::PlanHandle *>(bound)->schema,"parameter binding changed native result signature");
    return const_cast<void *>(bound);
})?1:0;}
const char *cspark_pg_plan_wire(const void *p){return p?static_cast<const cspark::PlanHandle *>(p)->wire.c_str():nullptr;}
const char *cspark_pg_source_name(const void *p){return p?static_cast<const cspark::PlanHandle *>(p)->plan.source_name.c_str():nullptr;}
uint32_t cspark_pg_field_count(const void *p){return p && !static_cast<const cspark::PlanHandle *>(p)->analysis_only?static_cast<const cspark::PlanHandle *>(p)->schema.size():0;}
int cspark_pg_field(const void *p,uint32_t index,CsparkPgField *out){
    if(!p || !out || static_cast<const cspark::PlanHandle *>(p)->analysis_only)return 0;const auto &schema=static_cast<const cspark::PlanHandle *>(p)->schema;if(index>=schema.size())return 0;
    const auto &f=schema[index];*out={f.id,unsigned(f.type.kind),f.type.precision,f.type.scale,f.nullable,f.name.c_str()};return 1;
}
void cspark_pg_plan_free(void *p){delete static_cast<cspark::PlanHandle *>(p);}
}
