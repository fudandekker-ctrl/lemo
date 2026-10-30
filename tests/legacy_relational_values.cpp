#include "cspark/plan/native_scalar.hpp"
#include "cspark/plan/native_aggregate.hpp"
#include "cspark/plan/native_range.hpp"
#include "cspark/plan/native_subquery.hpp"
#include "cspark/plan/native_analysis.hpp"
#include <map>
#include "cspark/plan/bound_plan.hpp"
#include "../src/plan/source_binding_validation.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
#include <algorithm>
#include <functional>
#include <sstream>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("relational bound plan: ")+message);
}
void type(std::ostream &out,DataType type){out<<unsigned(type.kind)<<' '<<type.precision<<' '<<type.scale;}
void schema(std::ostream &out,const Schema &schema) {
    out<<"schema "<<schema.size()<<'\n';
    for(const auto &field:schema){out<<"field "<<field.id<<' '<<std::quoted(field.name)<<' ';type(out,field.type);out<<' '<<field.nullable<<'\n';}
}
void expression(std::ostream &out,const Expression &e) {
    out<<"expression "<<unsigned(e->kind)<<' ';type(out,e->type);
    out<<' '<<e->nullable<<' '<<e->relation_id<<' '<<e->column_id<<' '<<std::quoted(e->qualifier)<<' '<<std::quoted(e->name)<<' '<<e->integer<<' '<<e->children.size()<<'\n';
    for(const auto &child:e->children)expression(out,child);
}
void generator_tree(std::ostream &out,const NativeQueryGenerator &g){
    out<<"generator ";type(out,g.type);out<<' '<<g.ordinality<<'\n';expression(out,g.start);expression(out,g.end);expression(out,g.step);
}
void calendar_tree(std::ostream &out,const LocalCalendarOffset &v) {
    out<<"calendar_tree "<<v.operation<<' '<<v.months<<' '<<v.days<<' '<<v.micros<<' '<<v.infinity<<' '<<v.arguments.size()<<' '<<bool(v.factor)<<'\n';
    if(v.factor)expression(out,*v.factor);for(const auto &child:v.arguments)calendar_tree(out,child);
}
struct Reader {
    std::istringstream in;uint64_t entries=0;
    bool native=false;
    explicit Reader(const std::string &text,bool native_p=false):in(text),native(native_p){}
    std::string token(){std::string s;require(bool(in>>s),"truncated payload");return s;}
    void tag(const char *expected){require(token()==expected,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    uint32_t count(){auto n=number(10000);entries+=n;require(entries<=100000,"entry limit");return n;}
    std::string text(){auto result=wire_text::quoted(in);require(result.size()<=16384,"string limit");return result;}
    DataType type(){DataType result{static_cast<TypeKind>(number(unsigned(TypeKind::Last))),number(38),number(38)};type_sql(result);return result;}
    Schema schema(){
        tag("schema");auto n=count();Schema result;
        for(uint32_t i=0;i<n;++i){tag("field");auto id=number();auto name=text();auto t=type();bool nullable=number(1);result.push_back({id,name,t,nullable});}
        validate_schema(result);return result;
    }
    Expression expression(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"expression limit");tag("expression");
        auto kind=static_cast<ExpressionKind>(number(unsigned(native?ExpressionKind::Last:ExpressionKind::TextLiteral)));auto t=type();bool nullable=number(1);
        auto relation=number(),column=number();auto qualifier=text(),name=text();auto value=token();int64_t integer=0;
        auto parsed=std::from_chars(value.data(),value.data()+value.size(),integer);
        require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"invalid integer literal");
        auto n=count();std::vector<Expression> children;
        for(uint32_t i=0;i<n;++i)children.push_back(expression(depth+1));
        return std::make_shared<const BoundExpression>(BoundExpression{kind,t,nullable,relation,column,qualifier,name,integer,std::move(children)});
    }
    int64_t signed_value(){auto text=token();int64_t value=0;auto p=std::from_chars(text.data(),text.data()+text.size(),value);require(p.ec==std::errc{} && p.ptr==text.data()+text.size(),"invalid signed value");return value;}
    int32_t int32_value(){auto v=signed_value();require(v>=INT32_MIN && v<=INT32_MAX,"calendar int32 overflow");return int32_t(v);}
    LocalCalendarOffset calendar(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"calendar tree limits");tag("calendar_tree");LocalCalendarOffset v;v.operation=number(6);v.months=int32_value();v.days=int32_value();v.micros=signed_value();v.infinity=int32_value();auto n=number(2);if(number(1))v.factor=expression();for(uint32_t i=0;i<n;++i)v.arguments.push_back(calendar(depth+1));return v;
    }
    NativeQueryGenerator generator(){NativeQueryGenerator g;tag("generator");g.type=type();g.ordinality=number(1);g.start=expression();g.end=expression();g.step=expression();return g;}
    int64_t signed_bound(){return wire_text::integer(token(),INT64_MAX);}
};
}
void validate_relational_bound_plan(const BoundPlan &p) {
    require(p.format_version==3 && p.semantic_version==1 && p.relational && p.source_name.empty() && !p.snapshot && p.source_schema.empty() && p.nodes.empty(),"version/legacy field mismatch");
    const bool terminal_native=p.native_query && (p.native_query_version==5 || p.native_query_version==6 || p.native_query_version==7 || p.native_query_version==8);
    const bool left_native=p.native_query && p.native_query_version==6;
    const bool outer_native=p.native_query && p.native_query_version==7;
    require(outer_native ? (p.native_join_kind==NativeJoinKind::Right || p.native_join_kind==NativeJoinKind::Full) : left_native ? p.native_join_kind==NativeJoinKind::Left : p.native_join_kind==NativeJoinKind::Inner,"native Join kind/version mismatch");
    const bool single_native=p.native_query && p.native_query_version==4;
    const bool tree_native=p.native_query && p.native_query_version==8;
    require(tree_native ? p.relational->relations.size()>=3 && p.relational->relations.size()<=32 && !p.relational->join_condition : (left_native || outer_native) ? p.relational->relations.size()==2 && p.relational->join_condition : terminal_native ? ((p.relational->relations.size()==1 && !p.relational->join_condition) ||
        (p.relational->relations.size()==2 && p.relational->join_condition)) : single_native ? p.relational->relations.size()==1 && !p.relational->join_condition :
        p.relational->relations.size()==2 && p.relational->join_condition,
        "native relation count/Join shape mismatch");
    auto validation=*p.relational;
    for(auto &relation:validation.relations) {
        auto &source=relation.definition;
        require(!relation.table.empty() && relation.table.size()<=16384 && relation.table.find('\0')==std::string::npos &&
            relation.alias.size()<=16384 && relation.alias.find('\0')==std::string::npos,"invalid source name/alias");
        require(source.files.empty() && source.object_uris.empty() && !source.empty_source && !source.statistics && source.file_statistics.empty() && source.file_row_groups.empty(),"physical source binding in public plan");
        if(source.snapshot){const auto &s=*source.snapshot;require(!s.table_id.empty() && !s.metadata_uri.empty() && s.catalog_revision>0 && s.snapshot_id>=0 && s.table_id.find('\0')==std::string::npos && s.metadata_uri.find('\0')==std::string::npos,"invalid fixed snapshot");}
        source.empty_source=true; // Validation only: the master must resolve actual ranges.
    }
    if(p.native_query && p.native_query_version>=2) {
        require(!p.graph && !validation.group_key,"native value query shape");
        require(terminal_native || (p.native_order.empty() && !p.native_has_slice && !p.native_limit && !p.native_offset),"terminal fields require native v5");
        require(p.native_query_version!=5 || (!p.native_order.empty() || p.native_has_slice),"native terminal context missing");
        require(p.native_has_slice || (!p.native_limit && !p.native_offset),"native slice context missing");
        require(p.native_offset<=INT64_MAX && (!p.native_limit || *p.native_limit<=INT64_MAX),"native slice bound limit");
        require(p.native_order.size()<=10000,"native order limit");
        require(p.native_query_version>=3 || (!p.native_aggregation && p.native_groups.empty() && !p.native_having),"aggregate fields require native v3");
        require(p.native_aggregation || (p.native_groups.empty() && !p.native_having),"aggregate context missing");
        require(p.native_groups.size()<=10000,"native group limit");
        validate_schema(validation.output_schema);
        require(validation.projections.size()==validation.output_schema.size() && validation.projections.size()<=10000,"native projection count");
        std::set<uint32_t> ids;std::set<std::string> aliases;
        for(const auto &source:validation.relations)require(source.id && source.id<=128 && ids.insert(source.id).second &&
            !source.alias.empty() && aliases.insert(source.alias).second,"native source identity");
        std::set<uint32_t> nullable_sources;
        std::vector<std::set<uint32_t>> tree_sources(p.native_joins.size()+1);
        if(tree_native) {
            require(p.native_joins.size()==2*validation.relations.size()-1 && p.native_join_root==p.native_joins.size(),"native Join tree dimensions");
            std::vector<unsigned> parents(p.native_joins.size()+1);std::set<uint32_t> leaves;
            for(size_t i=0;i<p.native_joins.size();++i) {
                const auto &node=p.native_joins[i];const auto id=i+1;
                require(unsigned(node.kind)<=unsigned(NativeJoinKind::Full),"native Join tree kind");
                if(node.source) {
                    require(ids.count(node.source) && leaves.insert(node.source).second && !node.left && !node.right && !node.condition && node.kind==NativeJoinKind::Inner,"native Join leaf");
                    tree_sources[id].insert(node.source);
                } else {
                    require(node.left && node.right && node.left<id && node.right<id && node.left!=node.right && node.condition,"native Join child/condition");
                    require(++parents[node.left]==1 && ++parents[node.right]==1,"native Join tree shared child");
                    tree_sources[id]=tree_sources[node.left];tree_sources[id].insert(tree_sources[node.right].begin(),tree_sources[node.right].end());
                    if(node.kind==NativeJoinKind::Left || node.kind==NativeJoinKind::Full)nullable_sources.insert(tree_sources[node.right].begin(),tree_sources[node.right].end());
                    if(node.kind==NativeJoinKind::Right || node.kind==NativeJoinKind::Full)nullable_sources.insert(tree_sources[node.left].begin(),tree_sources[node.left].end());
                }
            }
            require(leaves==ids && tree_sources.back()==ids,"native Join tree source coverage");
            for(size_t i=1;i<parents.size();++i)require(parents[i]==(i==p.native_join_root?0u:1u),"native Join tree disconnected node");
        } else {
            require(p.native_joins.empty() && !p.native_join_root,"Join tree requires native v8");
            if(p.native_join_kind==NativeJoinKind::Left || p.native_join_kind==NativeJoinKind::Full)nullable_sources.insert(validation.relations[1].id);
            if(p.native_join_kind==NativeJoinKind::Right || p.native_join_kind==NativeJoinKind::Full)nullable_sources.insert(validation.relations[0].id);
        }
        size_t entries=0;
        std::function<void(const Expression &,unsigned)> check=[&](const Expression &e,unsigned depth) {
            require(e && depth<64 && ++entries<=100000 && e->children.size()<=10000,"native expression limits");type_sql(e->type);
            using E=ExpressionKind;const auto count=e->children.size();
            switch(e->kind) {
            case E::Column: {
                require(!count,"native column arity");
                const auto source=std::find_if(validation.relations.begin(),validation.relations.end(),[&](const auto &s){return s.id==e->relation_id;});
                require(source!=validation.relations.end(),"native column source");
                const auto &field=find_column(source->definition.schema,e->name);
                require(field.id==e->column_id && field.type==e->type,"native column signature");
                require(!nullable_sources.count(e->relation_id) || e->nullable,"native outer column must permit NULL extension");break;
            }
            case E::Integer:case E::Null:case E::TextLiteral:case E::BooleanLiteral:case E::DecimalLiteral:case E::DoubleLiteral:
                require(!count,"native literal arity");break;
            case E::Compare:require(count==2 && (e->name=="=" || e->name=="<>" || e->name=="<" || e->name==">" || e->name=="<=" || e->name==">="),"native comparison");break;
            case E::And:case E::Or:require(count>=2,"native conjunction arity");break;
            case E::IsNull:case E::IsNotNull:case E::Cast:require(count==1,"native unary arity");break;
            case E::Add:case E::Subtract:case E::Multiply:case E::Divide:require(count==2,"native arithmetic arity");break;
            case E::Coalesce:require(count>=1,"native coalesce arity");break;
            case E::Case:require(count>=3 && count%2==1,"native CASE arity");break;
            case E::Scalar:
                if(p.native_query_version>=3 && p.native_aggregation && (e->name=="count_star" || e->name=="count" || e->name=="sum" || e->name=="min" || e->name=="max" || e->name=="avg"))
                    require(count==(e->name=="count_star"?0u:1u),"native aggregate arity");
                else (void)native_scalar_contract(e->name,count);break;
            default:throw std::invalid_argument("unsupported native value expression");
            }
            for(const auto &child:e->children)check(child,depth+1);
        };
        for(size_t i=0;i<p.native_joins.size();++i)if(p.native_joins[i].condition) {
            const auto &condition=p.native_joins[i].condition;check(condition,0);
            require(condition->type.kind==TypeKind::Boolean,"native Join ON type");
            std::function<void(const Expression &)> scope=[&](const Expression &e){
                require(e->kind!=ExpressionKind::Column || tree_sources[i+1].count(e->relation_id),"native Join ON scope");
                require(e->kind!=ExpressionKind::Scalar || (e->name!="count_star" && e->name!="count" && e->name!="sum" && e->name!="min" && e->name!="max" && e->name!="avg"),"native Join ON aggregate");
                for(const auto &child:e->children)scope(child);
            };scope(condition);
        }
        if(validation.join_condition)check(validation.join_condition,0);if(validation.filter)check(validation.filter,0);
        for(const auto &group:p.native_groups)check(group,0);if(p.native_having)check(p.native_having,0);
        for(const auto &order:p.native_order)check(order.expression,0);
        for(size_t i=0;i<validation.projections.size();++i){const auto &output=validation.projections[i];
            require(output.aggregate==AggregateFunction::None && output.name==validation.output_schema[i].name &&
                output.expression && output.expression->type==validation.output_schema[i].type,"native output signature");check(output.expression,0);}
    } else validate_logical_plan(validation);
}
std::string encode_relational_bound_plan(const BoundPlan &p) {
    validate_relational_bound_plan(p);const auto &query=*p.relational;std::ostringstream out;
    const bool native=p.native_query && p.native_query_version>=2;
    out<<(native?(p.native_query_version==8?"CSPARK_NATIVE_VALUES 7":p.native_query_version==7?"CSPARK_NATIVE_VALUES 6":p.native_query_version==6?"CSPARK_NATIVE_VALUES 5":p.native_query_version==5?"CSPARK_NATIVE_VALUES 4":p.native_query_version==4?"CSPARK_NATIVE_VALUES 3":p.native_query_version==3?"CSPARK_NATIVE_VALUES 2":"CSPARK_NATIVE_VALUES 1"):"CSPARK_BOUND_PLAN 3")<<"\nsemantics 1\nrelations "<<query.relations.size()<<'\n';
    for(const auto &relation:query.relations) {
        out<<"relation "<<relation.id<<' '<<std::quoted(relation.table)<<' '<<std::quoted(relation.alias)<<"\nsnapshot "<<bool(relation.definition.snapshot);
        if(relation.definition.snapshot){const auto &s=*relation.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}
        out<<'\n';schema(out,relation.definition.schema);
    }
    out<<"join";
    if(native && p.native_query_version>=4)out<<' '<<bool(query.join_condition);
    out<<'\n';if(native && p.native_query_version>=6)out<<"join_kind "<<unsigned(p.native_join_kind)<<'\n';
    if(query.join_condition)expression(out,query.join_condition);
    if(native && p.native_query_version==8) {
        out<<"join_tree "<<p.native_joins.size()<<' '<<p.native_join_root<<'\n';
        for(const auto &node:p.native_joins){out<<"join_node "<<node.source<<' '<<node.left<<' '<<node.right<<' '<<unsigned(node.kind)<<' '<<bool(node.condition)<<'\n';if(node.condition)expression(out,node.condition);}
    }
    out<<"filter "<<bool(query.filter)<<'\n';if(query.filter)expression(out,query.filter);
    out<<"group "<<bool(query.group_key)<<'\n';if(query.group_key)expression(out,query.group_key);
    if(native && p.native_query_version>=3){out<<"aggregation "<<p.native_aggregation<<"\ngroups "<<p.native_groups.size()<<'\n';
        for(const auto &group:p.native_groups)expression(out,group);out<<"having "<<bool(p.native_having)<<'\n';if(p.native_having)expression(out,p.native_having);}
    if(native && p.native_query_version>=5) {
        out<<"orders "<<p.native_order.size()<<'\n';
        for(const auto &order:p.native_order){out<<"order "<<order.descending<<' '<<order.nulls_first<<'\n';expression(out,order.expression);}
        out<<"slice "<<p.native_has_slice<<' '<<bool(p.native_limit)<<' '<<(p.native_limit?*p.native_limit:0)<<' '<<p.native_offset<<'\n';
    }
    out<<"projections "<<query.projections.size()<<'\n';
    for(const auto &projection:query.projections){out<<"projection "<<std::quoted(projection.name)<<' '<<unsigned(projection.aggregate)<<' '<<bool(projection.expression)<<'\n';if(projection.expression)expression(out,projection.expression);}
    schema(out,query.output_schema);out<<"end\n";auto result=out.str();decode_relational_bound_plan(result);return result;
}
BoundPlan decode_relational_bound_plan(const std::string &text) {
    const bool native=text.rfind("CSPARK_NATIVE_VALUES",0)==0;
    require(!text.empty() && text.size()<=4*1024*1024 && text.find('\0')==std::string::npos,"payload size/NUL");Reader r(text,native);BoundPlan result;result.format_version=3;
    if(native){result.native_query=true;result.native_query_version=2;}
    r.tag(native?"CSPARK_NATIVE_VALUES":"CSPARK_BOUND_PLAN");const auto version=r.number();require(native?(version==1 || version==2 || version==3 || version==4 || version==5 || version==6 || version==7):version==3,"unsupported version");
    if(native)result.native_query_version=version==7?8:version==6?7:version==5?6:version==4?5:version==3?4:version==2?3:2;r.tag("semantics");require(r.number()==1,"unsupported semantics");
    LogicalPlan query;r.tag("relations");auto n=r.number(native && version==7?32:2);require(native && version==7?n>=3:native && version==4?n>=1:native && version==3?n==1:n==2,"source count");
    for(uint32_t i=0;i<n;++i){
        r.tag("relation");auto id=r.number();auto table=r.text(),alias=r.text();TableDefinition source;
        r.tag("snapshot");if(r.number(1)){SourceSnapshot s;s.table_id=r.text();s.catalog_revision=r.signed_bound();s.metadata_uri=r.text();s.snapshot_id=r.signed_bound();source.snapshot=s;}
        source.schema=r.schema();query.relations.push_back({id,table,alias,source});
    }
    r.tag("join");const bool has_join=!native || version<3 || r.number(1);
    if(native && version>=5){r.tag("join_kind");result.native_join_kind=static_cast<NativeJoinKind>(r.number(version>=6?3:1));}
    if(has_join)query.join_condition=r.expression();
    if(native && version==7){r.tag("join_tree");n=r.number(63);result.native_join_root=r.number(63);
        for(uint32_t i=0;i<n;++i){r.tag("join_node");NativeJoinNode node;node.source=r.number(128);node.left=r.number(63);node.right=r.number(63);node.kind=static_cast<NativeJoinKind>(r.number(3));if(r.number(1))node.condition=r.expression();result.native_joins.push_back(std::move(node));}}
    r.tag("filter");if(r.number(1))query.filter=r.expression();
    r.tag("group");if(r.number(1))query.group_key=r.expression();
    if(native && version>=2){r.tag("aggregation");result.native_aggregation=r.number(1);r.tag("groups");n=r.count();for(uint32_t i=0;i<n;++i)result.native_groups.push_back(r.expression());r.tag("having");if(r.number(1))result.native_having=r.expression();}
    if(native && version>=4) {
        r.tag("orders");n=r.count();
        for(uint32_t i=0;i<n;++i){r.tag("order");bool descending=r.number(1),nulls_first=r.number(1);result.native_order.push_back({r.expression(),descending,nulls_first});}
        r.tag("slice");result.native_has_slice=r.number(1);bool bounded=r.number(1);auto limit=r.signed_bound();
        require(bounded || !limit,"unbounded native limit value");if(bounded)result.native_limit=limit;result.native_offset=r.signed_bound();
    }
    r.tag("projections");n=r.count();
    for(uint32_t i=0;i<n;++i){r.tag("projection");auto name=r.text();auto function=static_cast<AggregateFunction>(r.number(unsigned(AggregateFunction::Max)));Expression e;if(r.number(1))e=r.expression();query.projections.push_back({name,e,function});}
    query.output_schema=r.schema();r.tag("end");wire_text::finish(r.in);result.relational=std::move(query);validate_relational_bound_plan(result);return result;
}
} // namespace cspark
