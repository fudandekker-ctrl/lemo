#include "lemo/frontend/pg_bridge.h"
#include "pg_plan_handle.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_analysis.hpp"
#include <charconv>
#include <algorithm>
#include <cstring>
#include <set>
#include <sstream>
#include <functional>

namespace lemo {
namespace {
void require(bool ok,const char *message){if(!ok)throw std::invalid_argument(message);}
std::string text(const char *s){require(s && std::strlen(s)<=16384,"invalid PG adapter text");return s;}
DataType type(uint32_t kind){require(kind<=unsigned(TypeKind::Last),"unsupported PG adapter type");return kind==1?DataType{TypeKind::Decimal,38,0}:DataType{static_cast<TypeKind>(kind)};}
struct Adapter {
    const LemoPgQuery &q;
    std::vector<SourceBinding> seeds;
    unsigned entries=0;
    bool analysis_only=false;
    std::vector<Schema> native_schemas;
    uint32_t native_block_index=0,native_subquery_rhs=0;
    explicit Adapter(const LemoPgQuery &query,bool analysis=false):q(query),analysis_only(analysis){
        require(q.native_blocks && q.sources<=128 && (!q.sources || q.bindings) && q.native_block,"invalid PG query dimensions");
        for(uint32_t i=0;i<q.sources;++i){auto seed=decode_source_binding(text_wire(q.bindings[i]));seeds.push_back(std::move(seed));}
    }
    static std::string text_wire(const char *wire){require(wire && std::strlen(wire)<=512*1024,"invalid binding wire size");return wire;}
    void visit(const LemoPgExpr *e,unsigned depth){require(e && depth<64 && ++entries<=100000 && e->children<=10000 && (!e->children || e->args),"PG expression limits");}
    Expression native_expression(const LemoPgExpr *e,unsigned depth=0){
        visit(e,depth);
        if(e->kind==LEMO_PG_SCALAR && e->value && !std::strcmp(e->value,"__cspark_native_series_value")){
            require(q.native_blocks && native_block_index && q.native_block[native_block_index-1].project_set && e->slot && e->slot<=1+q.native_block[native_block_index-1].project_set->additional_generators && !e->relation && !e->children,"native ProjectSet marker ABI");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),q.native_block[native_block_index-1].project_set->additional_generators!=0};value.name=e->value;value.integer=e->slot;return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value &&
            (!std::strcmp(e->value,"__cspark_native_outer_ref") || !std::strcmp(e->value,"__cspark_native_subquery") || !std::strcmp(e->value,"__cspark_native_subquery_column"))) {
            require(q.native_blocks && e->slot && !e->relation,"native scoped subquery ABI identity");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};value.name=e->value;value.integer=e->slot;
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            if(value.name=="__cspark_native_outer_ref") {
                require(e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_COLUMN && e->slot<=64,"native outer reference ABI shape");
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
        if(e->kind==LEMO_PG_COLUMN) {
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
        if(e->kind==LEMO_PG_WINDOW) {
            require(!e->children && e->slot,"native window reference");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            value.name="__cspark_native_window";value.integer=e->slot;
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_NATIVE_AGGREGATE) {
            require(!e->children && e->slot,"native aggregate reference");
            BoundExpression value{ExpressionKind::Scalar,type(e->type),true};
            if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
            value.name="__cspark_native_aggregate";value.integer=e->slot;
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_analysis_numeric")==0){
            require(e->type==1 && e->precision==38 && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native analysis numeric ABI signature");
            auto lexeme=text(e->args[0]->value);validate_native_analysis_numeric(lexeme);BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};value.name="__cspark_native_analysis_numeric";
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},lexeme,0,{}}));return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_analysis_expression")==0){
            require(analysis_only && e->children==1 && e->slot,"native analysis observer ABI signature/context");BoundExpression value{ExpressionKind::Scalar,type(e->type),true};if(e->type==1 && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};value.name="__cspark_native_analysis_expression";value.integer=e->slot;value.children={native_expression(e->args[0],depth+1)};return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_SCALAR && e->value && std::strcmp(e->value,"__cspark_native_range_numeric")==0){
            require(e->type==1 && e->precision==38 && !e->scale && e->children==1 && e->args[0] && e->args[0]->kind==LEMO_PG_TEXT && e->args[0]->type==3 && !e->args[0]->children,"native RANGE numeric ABI signature");
            BoundExpression value{ExpressionKind::Scalar,{TypeKind::Decimal,38,0},true};value.name="__cspark_native_range_numeric";
            value.children.push_back(std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},canonical_native_range_numeric(text(e->args[0]->value)),0,{}}));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_GROUPING){
            require(e->children>=1 && e->children<=31 && e->type==unsigned(TypeKind::Integer),"native GROUPING signature");
            BoundExpression value{ExpressionKind::Scalar,{TypeKind::Integer},false};value.name="__cspark_native_grouping";
            for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
            return std::make_shared<const BoundExpression>(std::move(value));
        }
        if(e->kind==LEMO_PG_NUMERIC_WIDEN){require(e->children==1,"native numeric cast arity");return native_expression(e->args[0],depth+1);}
        BoundExpression value{ExpressionKind::Null,type(e->type),true};
        if(e->type==unsigned(TypeKind::Decimal) && e->precision)value.type={TypeKind::Decimal,e->precision,e->scale};
        if(e->kind==LEMO_PG_CAST && value.type.kind==TypeKind::Decimal && e->children==1 &&
            e->args[0]->kind==LEMO_PG_DECIMAL) {
            // The declared fixed cast is the public numeric boundary. Bind the
            // canonical numeric text directly at that boundary instead of first
            // inferring a narrower/different scale from this Portal's value.
            BoundExpression source{ExpressionKind::TextLiteral,{TypeKind::Varchar},false,0,0,{},text(e->args[0]->value),0,{}};
            return cast_expression(std::make_shared<const BoundExpression>(std::move(source)),value.type);
        }
        for(uint32_t i=0;i<e->children;++i)value.children.push_back(native_expression(e->args[i],depth+1));
        switch(e->kind){
        case LEMO_PG_INTEGER:{value.kind=ExpressionKind::Integer;const auto literal=text(e->value);const auto parsed=std::from_chars(literal.data(),literal.data()+literal.size(),value.integer);require(parsed.ec==std::errc{} && parsed.ptr==literal.data()+literal.size(),"native integer literal");break;}
        case LEMO_PG_NULL:break;
        case LEMO_PG_BOOLEAN:value.kind=ExpressionKind::BooleanLiteral;require(text(e->value)=="t" || text(e->value)=="f","native boolean literal");value.integer=text(e->value)=="t";break;
        case LEMO_PG_DATE:
        case LEMO_PG_TEXT: {
            const auto literal=text(e->value);
            const auto target=value.type;
            require(e->kind!=LEMO_PG_DATE || target.kind==TypeKind::Date,"native date literal type");
            require(target.kind==TypeKind::Varchar || target.kind==TypeKind::Date || target.kind==TypeKind::Uuid ||
                target.kind==TypeKind::Blob || target.kind==TypeKind::Timestamp || target.kind==TypeKind::Time ||
                target.kind==TypeKind::TimestampTz,"native text literal type");
            value.kind=ExpressionKind::TextLiteral;value.type={TypeKind::Varchar};value.nullable=false;value.name=literal;
            return cast_expression(std::make_shared<const BoundExpression>(std::move(value)),target);
        }
        case LEMO_PG_DOUBLE:value.kind=ExpressionKind::DoubleLiteral;value.name=text(e->value);break;
        case LEMO_PG_DECIMAL: {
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
        case LEMO_PG_COMPARE:value.kind=ExpressionKind::Compare;value.name=text(e->value);break;
        case LEMO_PG_AND:value.kind=ExpressionKind::And;break;
        case LEMO_PG_OR:value.kind=ExpressionKind::Or;break;
        case LEMO_PG_IS_NULL:value.kind=ExpressionKind::IsNull;break;
        case LEMO_PG_IS_NOT_NULL:value.kind=ExpressionKind::IsNotNull;break;
        case LEMO_PG_CAST:
            value.kind=ExpressionKind::Cast;
            if(e->value) value.name=text(e->value);
            break;
        case LEMO_PG_COALESCE:value.kind=ExpressionKind::Coalesce;break;
        case LEMO_PG_CASE:value.kind=ExpressionKind::Case;break;
        case LEMO_PG_SCALAR:value.kind=ExpressionKind::Scalar;value.name=text(e->value);break;
        case LEMO_PG_ARITHMETIC:{const auto op=text(e->value);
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
    Schema composition_schema(const LemoPgField *fields,uint32_t count,bool allow_empty=false) {
        require((allow_empty || count) && count<=10000 && (!count || fields),"native scoped Schema dimensions");Schema schema;
        for(uint32_t i=0;i<count;++i){const auto &f=fields[i];auto t=type(f.type);if(f.type==1)t={TypeKind::Decimal,analysis_only && !f.precision?38:f.precision,f.scale};schema.push_back({f.id,text(f.name),t,bool(f.nullable)});}
        if(!schema.empty())validate_schema(schema);return schema;
    }
    NativeQueryGenerator native_generator(const LemoPgNativeGenerator &g){
        require((g.type==0 || g.type==5) && g.ordinality<=1 && g.start && g.end && g.step,"native generator ABI dimensions");
        return {type(g.type),native_expression(g.start),native_expression(g.end),native_expression(g.step),bool(g.ordinality)};
    }
    NativeQuery composition_build() {
        require(q.native_binder_values<=1 && q.native_binder_types<=1,"native relation/VALUES/Binder marker");
        require(q.native_block && q.native_blocks<=128 && q.native_root==q.native_blocks,"native block dimensions");
        NativeQuery result;result.native_query_version=q.native_binder_values?21:q.native_binder_types?19:analysis_only?18:9;result.native_analysis_only=analysis_only;result.native_root=q.native_root;result.relational=LogicalPlan{};
        for(uint32_t i=0;i<q.sources;++i){TableDefinition source;source.schema=seeds[i].source_schema;source.snapshot=seeds[i].snapshot;result.relational->relations.push_back({i+1,seeds[i].source_name,"s"+std::to_string(i+1),source});}
        for(uint32_t n=0;n<q.native_blocks;++n){native_block_index=n+1;const auto &b=q.native_block[n];NativeQueryBlock out;require(b.recursive<=1,"native recursive UNION ABI");out.recursive=b.recursive;require(b.with_ties<=1,"native WITH TIES marker ABI");out.with_ties=b.with_ties;
            require(b.kind<=6 && b.inputs<=32 && b.joins<=63 && b.outputs<=10000 && b.groups<=10000 && b.orders<=10000,"native block ABI limits");
            require((!b.inputs || b.input) && (!b.joins || b.join) && (!b.groups || b.group) && (!b.orders || b.order) && (b.kind || !b.outputs || b.target),"native block ABI arrays");
            out.kind=static_cast<NativeQueryKind>(b.kind);if(b.kind>=3)result.native_query_version=std::max(result.native_query_version,12u);out.left=b.left;out.right=b.right;out.aggregation=b.aggregation;out.distinct=b.distinct;out.materialized=b.materialized;out.join_root=b.join_root;
            out.output_schema=composition_schema(b.schema,b.outputs,true);native_schemas.clear();
            for(uint32_t i=0;i<b.inputs;++i){const auto &input=b.input[i];auto schema=composition_schema(input.schema,input.fields,input.query!=0);native_schemas.push_back(schema);NativeQueryInput value{input.source,input.query,text(input.alias),std::move(schema)};
                require(input.kind<=3 && input.rows<=10000 && (!input.rows || input.values) && input.infer_numeric_columns<=10000 && (!input.infer_numeric_columns || input.infer_numeric_column),"native input ABI dimensions");value.kind=static_cast<NativeQueryInputKind>(input.kind);
                require(input.lateral<=1,"native input lateral ABI");value.lateral=input.lateral;value.loop=input.loop;
                if(input.sample){require(input.sample->method==1 && input.sample->percentage,"native BERNOULLI sample ABI");value.sample=NativeQuerySample{native_expression(input.sample->percentage),input.sample->repeatable?native_expression(input.sample->repeatable):Expression{}};}
                if(input.generator){value.generator=native_generator(*input.generator);result.native_query_version=22;}
                require(input.additional_generators<=31 && (!input.additional_generators || input.additional_generator),"input generator array ABI dimensions");for(uint32_t slot=0;slot<input.additional_generators;++slot)value.additional_generators.push_back(native_generator(input.additional_generator[slot]));
                require(uint64_t(input.rows)*input.fields<=10000,"native VALUES ABI cell budget");
                if(input.kind || input.rows || input.infer_numeric_columns)result.native_query_version=std::max(result.native_query_version,18u);
                for(uint32_t row=0;row<input.rows;++row){std::vector<Expression> cells;for(uint32_t col=0;col<input.fields;++col)cells.push_back(native_expression(input.values[row*input.fields+col]));value.rows.push_back(std::move(cells));}
                for(uint32_t col=0;col<input.infer_numeric_columns;++col)value.infer_numeric_columns.push_back(input.infer_numeric_column[col]);out.inputs.push_back(std::move(value));}
            if(b.project_set){require(b.project_set->phase<=3,"native ProjectSet phase ABI");out.project_set=NativeQueryProjectSet{native_generator(b.project_set->generator),static_cast<NativeQueryProjectSetPhase>(b.project_set->phase)};require(b.project_set->additional_generators<=31 && (!b.project_set->additional_generators || b.project_set->additional_generator),"parallel ProjectSet ABI dimensions");for(uint32_t i=0;i<b.project_set->additional_generators;++i)out.project_set->additional_generators.push_back(native_generator(b.project_set->additional_generator[i]));result.native_query_version=22;}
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
                std::function<CalendarOffset(const LemoPgCalendarOffset *,unsigned)> calendar=[&](const LemoPgCalendarOffset *v,unsigned depth){
                    require(v && depth<64 && v->operation<=6 && v->arguments<=2 && (!v->arguments || v->args),"native calendar ABI dimensions");CalendarOffset out{v->months,v->days,v->micros,v->infinity};out.operation=v->operation;if(v->factor)out.factor=native_expression(v->factor);for(uint32_t j=0;j<v->arguments;++j)out.arguments.push_back(calendar(v->args[j],depth+1));return out;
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
            if(b.limit_expression)out.limit_expression=native_expression(b.limit_expression);if(b.offset_expression)out.offset_expression=native_expression(b.offset_expression);
            out.has_slice=b.has_slice;if(b.has_limit)out.limit=b.limit;out.offset=b.offset;result.native_blocks.push_back(std::move(out));
        }
        if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return block.with_ties;}))result.native_query_version=23;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return input.lateral;});}))result.native_query_version=24;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return bool(block.limit_expression) || bool(block.offset_expression);}))result.native_query_version=25;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return block.recursive;}))result.native_query_version=26;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return bool(input.sample);});}))result.native_query_version=27;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return block.project_set && native_generator_has_row_arguments(block.project_set->generator);}))result.native_query_version=28;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return input.lateral && input.kind==NativeQueryInputKind::IntegerSeries;});}))result.native_query_version=29;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return block.project_set && !block.project_set->additional_generators.empty();}))result.native_query_version=30;if(std::any_of(result.native_blocks.begin(),result.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return !input.additional_generators.empty();});}))result.native_query_version=31;if(analysis_only)validate_native_analysis({result});else validate_native_query(result);return result;
    }


};
void error(LemoPgError *out,const char *state,const char *message) noexcept {
    if(!out)return;std::strncpy(out->sqlstate,state,5);out->sqlstate[5]=0;std::strncpy(out->message,message,4096);out->message[4096]=0;
}
template<class F> void *guard(LemoPgError *out,F action) noexcept {
    try{return action();}catch(const std::bad_alloc &){error(out,"53200","frontend allocation failed");}
    catch(const std::invalid_argument &e){error(out,"0A000",e.what());}catch(const std::exception &e){error(out,"XX000",e.what());}catch(...){error(out,"XX000","unknown frontend exception");}return nullptr;
}
PlanHandle *handle(NativeQuery plan){
    auto result=std::make_unique<PlanHandle>();result->wire=encode_native_query(plan);
    result->schema=statement_query_schema(plan);
    result->plan=std::move(plan);return result.release();
}
}
} // namespace lemo
extern "C" {
void *lemo_pg_decode_plan(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    auto statement=lemo::decode_statement(lemo::Adapter::text_wire(wire));
    auto p=std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
    if(statement.insert_target){p->schema.clear();p->wire=wire;}
    return p.release();
});}
void *lemo_pg_delete_plan(const char *query,const char *target,const char *field,int64_t value,int updating,LemoPgError *error) {
    return lemo::guard(error,[&]()->void * {
        lemo::StatementPlan statement{lemo::decode_native_query(lemo::Adapter::text_wire(query)),
            lemo::decode_source_binding(lemo::Adapter::text_wire(target))};
        const auto &schema = statement.insert_target->source_schema;
        const auto column = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.name == field; });
        lemo::require(column != schema.end(), "DELETE field missing");
        statement.cow_delete = lemo::StatementPlan::DeleteEquality{column->id,value};
        statement.cow_update = updating;
        const auto wire = lemo::encode_statement(statement);
        auto plan = std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
        plan->schema.clear();
        plan->wire = wire;
        return plan.release();
    });
}
void *lemo_pg_insert_plan(const char *query,const char *target,const char *partitions,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::StatementPlan statement{lemo::decode_native_query(lemo::Adapter::text_wire(query)),
                                  lemo::decode_source_binding(lemo::Adapter::text_wire(target))};
    if (partitions && std::strncmp(partitions, "LEMO_NATIVE_QUERY", 19) == 0) {
        statement.overwrite_scope = lemo::decode_native_query(partitions);
    } else if (partitions) {
        std::istringstream keys(partitions);
        int64_t key;
        while (keys >> key) statement.overwrite_partitions.push_back(key);
        lemo::require(keys.eof() && !statement.overwrite_partitions.empty(), "invalid overwrite partition list");
    }
    const auto wire=lemo::encode_statement(statement);
    auto p=std::unique_ptr<lemo::PlanHandle>(lemo::handle(std::move(statement.query)));
    p->schema.clear();p->wire=wire;return p.release();
});}
void *lemo_pg_binding(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    auto binding=lemo::decode_source_binding(lemo::Adapter::text_wire(wire));
    auto p=std::make_unique<lemo::PlanHandle>();p->schema=binding.source_schema;
    p->wire=lemo::encode_source_binding(binding);p->binding=std::move(binding);return p.release();
});}
void *lemo_pg_adapt_native_query(const LemoPgQuery *q,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(q && q->native_blocks && q->sources<=128,"native Query requires scoped blocks");
    return lemo::handle(lemo::Adapter(*q).composition_build());
});}
void *lemo_pg_adapt_native_analysis(const LemoPgQuery *q,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(q && q->native_blocks,"native analysis requires scoped query");auto result=std::make_unique<lemo::PlanHandle>();result->plan=lemo::Adapter(*q,true).composition_build();result->wire=lemo::encode_native_analysis({result->plan});return result.release();
});}
void *lemo_pg_native_analysis_result(const char *wire,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(wire && std::strlen(wire)<=512*1024,"native analysis result wire limit");return new lemo::NativeAnalysisResult(lemo::decode_native_analysis_result(wire));
});}
uint32_t lemo_pg_native_analysis_field_count(const void *p){return p?static_cast<const lemo::NativeAnalysisResult *>(p)->fields.size():0;}
uint32_t lemo_pg_native_analysis_expression_count(const void *p){return p?static_cast<const lemo::NativeAnalysisResult *>(p)->expressions.size():0;}
int lemo_pg_native_analysis_field(const void *p,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &fields=static_cast<const lemo::NativeAnalysisResult *>(p)->fields;if(index>=fields.size())return 0;const auto &f=fields[index];*out={};out->id=index+1;out->name=f.name.c_str();out->nullable=1;*kernel_type=f.type.kernel_type.c_str();*has_public_type=bool(f.type.public_type);if(f.type.public_type){out->type=unsigned(f.type.public_type->kind);out->precision=f.type.public_type->precision;out->scale=f.type.public_type->scale;}return 1;
}
int lemo_pg_native_analysis_expression(const void *p,uint32_t index,LemoPgField *out,const char **kernel_type,int *has_public_type){
    if(!p || !out || !kernel_type || !has_public_type)return 0;const auto &types=static_cast<const lemo::NativeAnalysisResult *>(p)->expressions;if(index>=types.size())return 0;const auto &f=types[index];*out={};out->id=f.id;out->name="";out->nullable=1;*kernel_type=f.kernel_type.c_str();*has_public_type=bool(f.public_type);if(f.public_type){out->type=unsigned(f.public_type->kind);out->precision=f.public_type->precision;out->scale=f.public_type->scale;}return 1;
}
void lemo_pg_native_analysis_result_free(void *p){delete static_cast<lemo::NativeAnalysisResult *>(p);}
int lemo_pg_native_signature(const char *cached,const void *bound,LemoPgError *error){return lemo::guard(error,[&]()->void *{
    lemo::require(bound && cached && !static_cast<const lemo::PlanHandle *>(bound)->plan.native_analysis_only,"missing native signature or analysis template");
    const auto expected=lemo::decode_native_query(cached);
    const auto &actual=static_cast<const lemo::PlanHandle *>(bound)->plan;
    lemo::require(expected.native_query_version==actual.native_query_version && expected.relational && actual.relational &&
        expected.relational->relations.size()==actual.relational->relations.size(),
        "parameter binding changed native query/source signature");
    std::function<bool(const lemo::Expression &,const lemo::Expression &)> range_signature;
    range_signature=[&](const lemo::Expression &a,const lemo::Expression &b){
        if(!a || !b)return bool(a)==bool(b);
        // Fixed NUMERIC parameters use a typed NULL in the cached template,
        // and a text-to-DECIMAL literal carrier in this Portal. Both represent
        // one value at the same declared boundary, not a computation change.
        const auto fixed_numeric_value=[](const lemo::Expression &value){
            using E=lemo::ExpressionKind;
            if(value->type.kind!=lemo::TypeKind::Decimal)return false;
            if((value->kind==E::Null || value->kind==E::DecimalLiteral) && value->children.empty())return true;
            if(value->kind!=E::Cast || value->children.size()!=1)return false;
            const auto &child=value->children[0];
            return child && child->children.empty() &&
                ((child->kind==E::TextLiteral && child->type.kind==lemo::TypeKind::Varchar) ||
                 ((child->kind==E::Null || child->kind==E::DecimalLiteral) && child->type==value->type));
        };
        if(a->type==b->type && fixed_numeric_value(a) && fixed_numeric_value(b))return true;
        if(a->type!=b->type || a->children.size()!=b->children.size() || a->relation_id!=b->relation_id || a->column_id!=b->column_id || a->qualifier!=b->qualifier)return false;
        const auto literal=[](lemo::ExpressionKind k){using E=lemo::ExpressionKind;return k==E::Null || k==E::Integer || k==E::BooleanLiteral || k==E::TextLiteral || k==E::DecimalLiteral || k==E::DoubleLiteral;};
        if(literal(a->kind) && literal(b->kind))return a->children.empty() && b->children.empty();
        if(a->kind!=b->kind || a->name!=b->name || a->integer!=b->integer)return false;
        for(size_t j=0;j<a->children.size();++j)if(!range_signature(a->children[j],b->children[j]))return false;return true;
    };
    std::function<bool(const lemo::CalendarOffset &,const lemo::CalendarOffset &)> calendar_signature;
    calendar_signature=[&](const lemo::CalendarOffset &a,const lemo::CalendarOffset &b){
        if((a.operation<=1?0:a.operation)!=(b.operation<=1?0:b.operation) || a.arguments.size()!=b.arguments.size() || bool(a.factor)!=bool(b.factor))return false;
        if(a.factor && !range_signature(*a.factor,*b.factor))return false;
        for(size_t j=0;j<a.arguments.size();++j)if(!calendar_signature(a.arguments[j],b.arguments[j]))return false;return true;
    };
    const auto generator_signature=[&](const lemo::NativeQueryGenerator &a,const lemo::NativeQueryGenerator &b){return a.type==b.type && a.ordinality==b.ordinality && range_signature(a.start,b.start) && range_signature(a.end,b.end) && range_signature(a.step,b.step);};
    lemo::require(expected.native_root==actual.native_root && expected.native_blocks.size()==actual.native_blocks.size(),"parameter binding changed native scoped query count");
    for(size_t i=0;i<expected.native_blocks.size();++i){const auto &a=expected.native_blocks[i],&b=actual.native_blocks[i];
        lemo::require(a.kind==b.kind && a.left==b.left && a.right==b.right && a.materialized==b.materialized && a.distinct==b.distinct && a.aggregation==b.aggregation && a.inputs.size()==b.inputs.size() && a.joins.size()==b.joins.size() && a.join_root==b.join_root && a.output_schema==b.output_schema && a.groups.size()==b.groups.size() && a.grouping_sets==b.grouping_sets && a.order.size()==b.order.size() && a.has_slice==b.has_slice && bool(a.filter)==bool(b.filter) && bool(a.having)==bool(b.having),"parameter binding changed native block signature");
        lemo::require(a.recursive==b.recursive,"parameter binding changed native recursive UNION signature");
        lemo::require(a.with_ties==b.with_ties,"parameter binding changed native WITH TIES signature");
        lemo::require(range_signature(a.limit_expression,b.limit_expression) && range_signature(a.offset_expression,b.offset_expression),"parameter binding changed native slice expression signature");
        lemo::require(bool(a.project_set)==bool(b.project_set) && (!a.project_set || (a.project_set->phase==b.project_set->phase && generator_signature(a.project_set->generator,b.project_set->generator))),"parameter binding changed native ProjectSet signature");
        if(a.project_set){lemo::require(a.project_set->size()==b.project_set->size(),"parameter binding changed parallel ProjectSet width");for(size_t slot=1;slot<a.project_set->size();++slot)lemo::require(generator_signature(a.project_set->at(slot),b.project_set->at(slot)),"parameter binding changed parallel ProjectSet generator");}
        lemo::require(a.parent==b.parent && a.subqueries.size()==b.subqueries.size(),"parameter binding changed native lexical subquery signature");
        for(size_t j=0;j<a.subqueries.size();++j){const auto &x=a.subqueries[j],&y=b.subqueries[j];lemo::require(x.kind==y.kind && x.query==y.query && range_signature(x.test,y.test),"parameter binding changed native subquery predicate signature");}
        lemo::require(a.distinct_on.size()==b.distinct_on.size(),"parameter binding changed native DISTINCT ON count");
        for(size_t j=0;j<a.distinct_on.size();++j)
            lemo::require(range_signature(a.distinct_on[j],b.distinct_on[j]),"parameter binding changed native DISTINCT ON key signature");
        lemo::require(a.aggregates.size()==b.aggregates.size(),"parameter binding changed native aggregate count");
        for(size_t j=0;j<a.aggregates.size();++j){const auto &x=a.aggregates[j],&y=b.aggregates[j];
            lemo::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() &&
                x.distinct==y.distinct && bool(x.filter)==bool(y.filter),"parameter binding changed native aggregate signature");}
        lemo::require(a.windows.size()==b.windows.size(),"parameter binding changed native window count");
        for(size_t j=0;j<a.windows.size();++j){const auto &x=a.windows[j],&y=b.windows[j];lemo::require(x.function==y.function && x.type==y.type && x.arguments.size()==y.arguments.size() && x.partitions.size()==y.partitions.size() && x.order.size()==y.order.size() && x.start==y.start && x.end==y.end && x.frame_unit==y.frame_unit && x.exclusion==y.exclusion && bool(x.filter)==bool(y.filter),"parameter binding changed native window signature");lemo::require(range_signature(x.start_expression,y.start_expression) && range_signature(x.end_expression,y.end_expression) && bool(x.start_calendar)==bool(y.start_calendar) && bool(x.end_calendar)==bool(y.end_calendar) && (!x.start_calendar || calendar_signature(*x.start_calendar,*y.start_calendar)) && (!x.end_calendar || calendar_signature(*x.end_calendar,*y.end_calendar)),"parameter binding changed native RANGE declaration");for(size_t k=0;k<x.order.size();++k)lemo::require(x.order[k].descending==y.order[k].descending && x.order[k].nulls_first==y.order[k].nulls_first,"parameter binding changed native window order");}
        for(size_t j=0;j<a.inputs.size();++j){const auto &x=a.inputs[j],&y=b.inputs[j];
            lemo::require(x.source==y.source && x.query==y.query && x.alias==y.alias && x.schema==y.schema && x.lateral==y.lateral && x.loop==y.loop &&
                x.kind==y.kind && bool(x.generator)==bool(y.generator) && (!x.generator || generator_signature(*x.generator,*y.generator)) && x.rows.size()==y.rows.size() && x.infer_numeric_columns==y.infer_numeric_columns,
                "parameter binding changed native input signature");
            lemo::require(x.additional_generators.size()==y.additional_generators.size(),"parameter binding changed input generator count");
            for(size_t slot=0;slot<x.additional_generators.size();++slot)lemo::require(generator_signature(x.additional_generators[slot],y.additional_generators[slot]),"parameter binding changed input generator signature");
            lemo::require(bool(x.sample)==bool(y.sample) && (!x.sample ||
                (range_signature(x.sample->percentage,y.sample->percentage) && range_signature(x.sample->repeatable,y.sample->repeatable))),
                "parameter binding changed native sampling signature");
            for(size_t row=0;row<x.rows.size();++row){
                lemo::require(x.rows[row].size()==y.rows[row].size(),"parameter binding changed native VALUES row width");
                for(size_t column=0;column<x.rows[row].size();++column)
                    lemo::require(range_signature(x.rows[row][column],y.rows[row][column]),"parameter binding changed native VALUES cell signature");
            }
        }
        for(size_t j=0;j<a.joins.size();++j)lemo::require(a.joins[j].source==b.joins[j].source && a.joins[j].left==b.joins[j].left && a.joins[j].right==b.joins[j].right && a.joins[j].kind==b.joins[j].kind,"parameter binding changed native scoped Join signature");
        for(size_t j=0;j<a.order.size();++j)lemo::require(a.order[j].descending==b.order[j].descending && a.order[j].nulls_first==b.order[j].nulls_first,"parameter binding changed native scoped order signature");
    }
    for(size_t i=0;i<expected.relational->relations.size();++i) {
        const auto &a=expected.relational->relations[i],&b=actual.relational->relations[i];
        lemo::require(a.id==b.id && a.table==b.table && a.alias==b.alias && a.definition.schema==b.definition.schema,
            "parameter binding changed native source signature");
    }
    lemo::require(lemo::statement_query_schema(expected)==static_cast<const lemo::PlanHandle *>(bound)->schema,"parameter binding changed native result signature");
    return const_cast<void *>(bound);
})?1:0;}
const char *lemo_pg_plan_wire(const void *p){return p?static_cast<const lemo::PlanHandle *>(p)->wire.c_str():nullptr;}
const char *lemo_pg_source_name(const void *p){return p && static_cast<const lemo::PlanHandle *>(p)->binding?static_cast<const lemo::PlanHandle *>(p)->binding->source_name.c_str():nullptr;}
const char *lemo_pg_source_table_id(const void *p){
    if(!p)return "";const auto &binding=static_cast<const lemo::PlanHandle *>(p)->binding;
    return binding && binding->snapshot?binding->snapshot->table_id.c_str():"";
}
uint32_t lemo_pg_field_count(const void *p){return p && !static_cast<const lemo::PlanHandle *>(p)->plan.native_analysis_only?static_cast<const lemo::PlanHandle *>(p)->schema.size():0;}
int lemo_pg_field(const void *p,uint32_t index,LemoPgField *out){
    if(!p || !out || static_cast<const lemo::PlanHandle *>(p)->plan.native_analysis_only)return 0;const auto &schema=static_cast<const lemo::PlanHandle *>(p)->schema;if(index>=schema.size())return 0;
    const auto &f=schema[index];*out={f.id,unsigned(f.type.kind),f.type.precision,f.type.scale,f.nullable,f.name.c_str()};return 1;
}
void lemo_pg_plan_free(void *p){delete static_cast<lemo::PlanHandle *>(p);}
}
