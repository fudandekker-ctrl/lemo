#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include <fstream>
#include <iostream>
#include <iomanip>
#include <stdexcept>

namespace {
cspark::BoundPlan native_service(const cspark::BoundPlan &seed,const std::string &shape) {
    using namespace cspark;
    if(shape!="service-group" && shape!="service-global" && shape!="service-join")throw std::invalid_argument("native fixture supports service shapes only");
    TableDefinition source;source.schema=seed.source_schema;source.snapshot=seed.snapshot;
    BoundPlan plan;plan.format_version=3;plan.native_query=true;plan.native_query_version=19;plan.native_root=1;plan.relational=LogicalPlan{};
    plan.relational->relations={{1,seed.source_name,"l",source}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.aggregation=true;
    const auto key=bind_column(1,"s1",source.schema,"user_id"),amount=bind_column(1,"s1",source.schema,"amount");
    if(shape=="service-join") {
        plan.relational->relations.push_back({2,seed.source_name,"r",source});block.inputs.push_back({2,0,"s2",source.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",key,bind_column(2,"s2",source.schema,"user_id"))});block.join_root=3;
    }
    const auto emit=[&](const std::string &name,const Expression &expression,bool nullable) {
        block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),name,expression->type,nullable});
        block.projections.push_back({name,expression});
    };
    const auto aggregate=[&](const std::string &function,DataType type,std::vector<Expression> arguments,bool nullable) {
        block.aggregates.push_back({function,type,std::move(arguments),false,{}});
        BoundExpression reference{ExpressionKind::Scalar,type,nullable};reference.name="__cspark_native_aggregate";reference.integer=block.aggregates.size();
        return std::make_shared<const BoundExpression>(std::move(reference));
    };
    if(shape!="service-global"){block.groups={key};emit("user_id",key,key->nullable);}
    const auto count=aggregate("count_star",{}, {},false);emit("n",count,false);
    if(shape=="service-global") {
        emit("nn",aggregate("count",{}, {amount},false),false);
        block.filter=comparison_expression(">",key,integer_expression(2));
    }
    if(shape!="service-join") {
        const DataType decimal{TypeKind::Decimal,38,0};
        // The descriptor type is nominal; Binder's integer SUM is HUGEINT.
        // Keep a real public boundary even when that nominal hint is DECIMAL.
        const auto sum=aggregate("sum",decimal,{amount},true);
        const auto boundary=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Cast,decimal,true,0,0,{},{},0,{sum}});
        emit("total",boundary,true);
        if(shape=="service-group") {
            emit("lo",aggregate("min",amount->type,{amount},true),true);
            emit("hi",aggregate("max",amount->type,{amount},true),true);
            block.having=comparison_expression(">",count,integer_expression(1));
        }
    }
    plan.relational->output_schema=block.output_schema;plan.native_blocks={block};return plan;
}
}

// Named test shapes only; no SQL parser, optimizer, or alternate table authority.
int main(int argc,char **argv) {
    using namespace cspark;
    try {
        if((argc!=4 && argc!=5) || (argc==5 && std::string(argv[4])!="--native")) throw std::invalid_argument("CASE SOURCE OUTPUT [--native]");
        const std::string shape=argv[1];BoundPlan plan;
        if(argc==5)plan=native_service(read_bound_plan(argv[2]),shape);
        else if(shape=="source") plan=legacy_source_binding("orders",discover_parquet_table({argv[2]}));
        else if(shape=="descriptor") {
            std::ifstream in(argv[2]);std::string name;unsigned pinned=0;SourceSnapshot snapshot;
            in>>std::quoted(name)>>pinned;
            if(pinned!=1) throw std::invalid_argument("fixture requires a fixed source");
            in>>std::quoted(snapshot.table_id)>>snapshot.catalog_revision>>std::quoted(snapshot.metadata_uri)>>snapshot.snapshot_id;
            if(!in) throw std::invalid_argument("invalid snapshot descriptor");
            TableDefinition source({},metadata_schema(in));source.snapshot=snapshot;
            in>>std::ws;if(!in.eof())throw std::invalid_argument("trailing descriptor");
            plan=legacy_source_binding(name,source);
        } else {
            const auto seed=read_bound_plan(argv[2]);
            TableDefinition source({},seed.source_schema);source.snapshot=seed.snapshot;
            plan=legacy_source_binding(seed.source_name,source);plan.format_version=2;
            const auto col=[&](const std::string &name) {
                for(const auto &f:source.schema)if(f.name==name)return PlanExpression{BoundExprKind::Column,f.type,f.id,{}, {}};
                throw std::invalid_argument("missing fixture field: "+name);
            };
            auto &root=plan.nodes.back();root.kind=BoundNodeKind::AggregateSet;root.outputs.clear();
            uint32_t next=100;std::optional<PlanExpression> predicate;
            const auto integer=[](int64_t n){return PlanExpression{BoundExprKind::Integer,{},0,std::to_string(n),{}};};
            const auto cmp=[](std::string op,PlanExpression l,PlanExpression r){return PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,std::move(op),{l,r}};};
            const auto boolean=[](BoundExprKind kind,PlanExpression l,PlanExpression r){return PlanExpression{kind,{TypeKind::Boolean},0,{}, {l,r}};};
            const auto emit=[&](const std::string &name,PlanExpression expression,bool nullable){
                root.outputs.push_back({{static_cast<uint32_t>(root.outputs.size()+1),name,expression.type,nullable},expression});
            };
            const auto group=[&](const std::string &field){
                const auto expression=col(field);bool nullable=true;
                for(const auto &f:source.schema)if(f.name==field)nullable=f.nullable;
                root.group=PlanOutput{{next++,field,expression.type,nullable},expression};
                PlanExpression ref{BoundExprKind::Column,expression.type,root.group->field.id,{}, {}};emit(field,ref,nullable);
            };
            const auto agg=[&](BoundAggregateFunction function,const std::string &field,const std::string &name,bool visible=true){
                std::optional<PlanExpression> argument;if(function!=BoundAggregateFunction::CountStar)argument=col(field);
                const bool count=function==BoundAggregateFunction::Count||function==BoundAggregateFunction::CountStar;
                const auto type=count?DataType{}:function==BoundAggregateFunction::Sum?sum_type(argument->type):argument->type;
                const ColumnField result{next++,name,type,!count};root.aggregates.push_back({function,result,argument});
                const PlanExpression ref{BoundExprKind::Column,type,result.id,{}, {}};if(visible)emit(name,ref,!count);return ref;
            };
            const auto count=[&](const std::string &name="n"){return agg(BoundAggregateFunction::CountStar,"",name);};
            const auto sum=[&](const std::string &f="amount",const std::string &n="total",bool visible=true){return agg(BoundAggregateFunction::Sum,f,n,visible);};
            const auto min=[&](const std::string &f,const std::string &n){return agg(BoundAggregateFunction::Min,f,n);};
            const auto max=[&](const std::string &f,const std::string &n){return agg(BoundAggregateFunction::Max,f,n);};
            if(shape=="global") {
                count();agg(BoundAggregateFunction::Count,"amount","nn");agg(BoundAggregateFunction::Count,"active","nb");agg(BoundAggregateFunction::Count,"day","nd");
                sum();sum("id","ids");min("amount","lo");max("amount","hi");min("label","first");max("label","last");min("day","first_day");max("day","last_day");
            } else if(shape=="grouped"||shape.rfind("bad-",0)==0) { group("id");count();agg(BoundAggregateFunction::Count,"amount","nn");sum();min("amount","lo");max("amount","hi"); }
            else if(shape=="text_group"){group("label");count();sum();}
            else if(shape=="bool_group"){group("active");count();min("id","lo");max("id","hi");}
            else if(shape=="date_group"){group("day");count();sum("id");}
            else if(shape=="having"||shape=="widen") {group("id");auto s=sum();auto n=count();root.having=shape=="having"?boolean(BoundExprKind::And,cmp(">",s,integer(10)),cmp(">",n,integer(0))):cmp("<",n,s);}
            else if(shape=="hidden"){group("id");auto n=agg(BoundAggregateFunction::CountStar,"","__n",false);auto s=sum("amount","__sum",false);root.having=boolean(BoundExprKind::And,cmp(">",n,integer(1)),cmp(">",s,integer(0)));}
            else if(shape=="null_having") {group("id");min("label","first");auto n=agg(BoundAggregateFunction::Count,"amount","nn");auto s=sum("amount","__sum",false);root.having=boolean(BoundExprKind::Or,{BoundExprKind::IsNull,{TypeKind::Boolean},0,{}, {s}},cmp(">",n,integer(0)));}
            else if(shape=="where") {group("active");sum();count();predicate=cmp(">=",col("day"),{BoundExprKind::Date,{TypeKind::Date},0,"2026-01-01",{}});}
            else if(shape=="all_null"){sum();agg(BoundAggregateFunction::Count,"amount","nn");count();min("amount","lo");predicate=cmp("=",col("id"),integer(7));}
            else if(shape=="empty_global"||shape=="empty_group"||shape=="empty_having") {
                if(shape=="empty_group")group("id");auto n=count();sum();if(shape=="empty_global")max("day","last_day");
                if(shape=="empty_having")root.having=cmp(">",n,integer(0));predicate=cmp("<",col("id"),integer(0));
            } else if(shape=="stock-group"){group("stock");auto n=count();sum("stock");root.having=cmp(">",n,integer(0));}
            else if(shape=="value-group"){group("key");auto n=count();agg(BoundAggregateFunction::Count,"value","nn");sum("value");min("value","lo");max("value","hi");root.having=cmp(">",n,integer(0));}
            else if(shape=="stock-sum"||shape=="value-sum"||shape=="value-filter") {
                sum(shape=="stock-sum"?"stock":"value");if(shape=="value-filter")predicate=cmp(">",col("key"),integer(1));
            } else if(shape=="value-rows"||shape=="null-rows"||shape=="value-project") {
                plan.format_version=1;root.kind=BoundNodeKind::Project;
                const std::vector<std::string> names=shape=="value-rows"?std::vector<std::string>{"value","key","note"}:shape=="null-rows"?std::vector<std::string>{"note","key"}:std::vector<std::string>{"value"};
                for(const auto &name:names){bool nullable=true;for(const auto &f:source.schema)if(f.name==name)nullable=f.nullable;emit(name,col(name),nullable);}
                if(shape=="null-rows")predicate=PlanExpression{BoundExprKind::IsNull,{TypeKind::Boolean},0,{}, {col("value")}};
            } else if(shape=="count-all")count();
            else if(shape=="service-group") {group("user_id");auto n=count();sum();min("amount","lo");max("amount","hi");root.having=cmp(">",n,integer(1));}
            else if(shape=="service-global"){count();agg(BoundAggregateFunction::Count,"amount","nn");sum();predicate=cmp(">",col("user_id"),integer(2));}
            else if(shape=="service-join") {
                LogicalPlan q;TableDefinition d({},source.schema);d.snapshot=source.snapshot;q.relations={{1,seed.source_name,"l",d},{2,seed.source_name,"r",d}};
                auto l=bind_column(1,"l",source.schema,"user_id"),r=bind_column(2,"r",source.schema,"user_id");q.join_condition=comparison_expression("=",l,r);q.group_key=l;
                q.projections={{"user_id",l},{"n",{},AggregateFunction::Count}};q.output_schema={{1,"user_id",l->type,l->nullable},{2,"n",{},false}};
                plan=BoundPlan{};plan.format_version=3;plan.relational=std::move(q);
            } else throw std::invalid_argument("unknown aggregate fixture");
            if(shape=="bad-version")plan.format_version=99;
            if(shape=="bad-group")root.group->expression.field_id=999;
            if(shape=="bad-count")root.aggregates[0].field.nullable=true;
            if(shape=="bad-having")root.having=PlanExpression{BoundExprKind::Column,{TypeKind::Integer},999,{}, {}};
            if(predicate){root.id=3;root.input=2;BoundPlanNode filter;filter.id=2;filter.input=1;filter.kind=BoundNodeKind::Filter;filter.predicate=predicate;plan.nodes.insert(plan.nodes.begin()+1,filter);}
        }
        validate_bound_plan(plan);std::ofstream out(argv[3]);out<<encode_bound_plan(plan);if(!out)throw std::runtime_error("cannot write fixture");return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
