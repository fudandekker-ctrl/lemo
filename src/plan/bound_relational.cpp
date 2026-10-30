#include "cspark/plan/native_scalar.hpp"
#include "cspark/plan/native_aggregate.hpp"
#include "cspark/plan/native_range.hpp"
#include "cspark/plan/native_subquery.hpp"
#include "cspark/plan/native_analysis.hpp"
#include <map>
#include "cspark/plan/bound_plan.hpp"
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
void validate_native_composition(const BoundPlan &p) {
    require(p.native_query && (p.native_query_version>=9 && p.native_query_version<=23) && p.format_version==3 && p.semantic_version==1 && p.relational && !p.graph && p.nodes.empty() && p.source_name.empty() && p.source_schema.empty() && !p.snapshot,"native composition envelope");
    require(!p.native_aggregation && p.native_groups.empty() && !p.native_having && p.native_order.empty() && !p.native_has_slice && !p.native_limit && !p.native_offset && p.native_joins.empty() && !p.native_join_root && p.native_join_kind==NativeJoinKind::Inner,"legacy metadata on composition");
    require(!p.native_analysis_only || p.native_query_version>=18,"native analysis requires v18 through v23");
    require(!p.native_blocks.empty() && p.native_blocks.size()<=128 && p.native_root==p.native_blocks.size(),"native block dimensions");
    require((p.native_query_version>=18 || !p.relational->relations.empty()) && p.relational->relations.size()<=128 && p.relational->projections.empty() && !p.relational->join_condition && !p.relational->filter && !p.relational->group_key,"native global source dimensions");
    require(!p.native_blocks.back().parent,"native root lexical parent");
    std::set<uint32_t> base_ids;
    for(const auto &source:p.relational->relations) {
        require(source.id && source.id<=128 && base_ids.insert(source.id).second && !source.table.empty(),"native global source identity");
        require(source.definition.files.empty() && source.definition.object_uris.empty() && !source.definition.empty_source && !source.definition.statistics && source.definition.file_statistics.empty() && source.definition.file_row_groups.empty(),"physical source on composition");
        (void)source_binding(source.table,source.definition);
    }
    size_t entries=0;bool has_windows=false,extended_windows=false,extended_sets=false,has_aggregates=false,has_grouping=false,new_windows=false,count_compat=false,typed_range=false,has_values=false,has_generators=false;
    std::map<uint32_t,std::pair<size_t,std::string>> observer_ids;
    std::map<std::pair<size_t,std::string>,uint32_t> observer_semantics;
    for(size_t index=0;index<p.native_blocks.size();++index) {
        const auto &b=p.native_blocks[index];const auto id=index+1;
        require((p.native_query_version>=20 || (!b.parent && b.subqueries.empty())) && b.parent<=p.native_blocks.size() && b.parent!=id && b.subqueries.size()<=10000,"native subquery scope/version");
        {std::set<uint32_t> ancestors;auto parent=b.parent;while(parent){require(parent<=p.native_blocks.size() && ancestors.insert(parent).second && parent!=id,"native lexical scope cycle");parent=p.native_blocks.at(parent-1).parent;}}
        for(const auto &subquery:b.subqueries){
            require(unsigned(subquery.kind)<=3 && subquery.query && subquery.query<id && p.native_blocks[subquery.query-1].parent==id,"native subquery identity/scope");
            const bool quantified=subquery.kind==NativeQuerySubqueryKind::Any || subquery.kind==NativeQuerySubqueryKind::All;
            require(quantified==bool(subquery.test) && (!subquery.test || subquery.test->type==DataType{TypeKind::Boolean}),"native subquery predicate signature");
            require(subquery.kind!=NativeQuerySubqueryKind::Scalar || p.native_blocks[subquery.query-1].output_schema.size()==1,"native scalar subquery width");
        }
        std::vector<unsigned> subquery_state(b.subqueries.size());
        std::function<void(size_t,unsigned)> subquery_dependencies=[&](size_t slot,unsigned depth){
            require(slot<b.subqueries.size() && depth<64,"native subquery expansion depth");
            require(subquery_state[slot]!=1,"native recursive subquery descriptor");if(subquery_state[slot]==2)return;subquery_state[slot]=1;
            std::function<void(const Expression &,unsigned)> references=[&](const Expression &value,unsigned tree_depth){
                if(!value)return;require(tree_depth<64,"native subquery predicate depth");
                if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery"){
                    require(value->integer>0 && uint64_t(value->integer)<=b.subqueries.size(),"native subquery predicate identity");subquery_dependencies(size_t(value->integer-1),depth+1);
                }
                for(const auto &child:value->children)references(child,tree_depth+1);
            };
            references(b.subqueries[slot].test,0);subquery_state[slot]=2;
        };
        for(size_t slot=0;slot<b.subqueries.size();++slot)subquery_dependencies(slot,0);
        require(unsigned(b.kind)<=unsigned(NativeQueryKind::ExceptAll),"native block kind");
        const bool extended_set=unsigned(b.kind)>=unsigned(NativeQueryKind::IntersectDistinct);
        extended_sets=extended_sets || extended_set;
        require(!extended_set || p.native_query_version>=12,"native INTERSECT/EXCEPT requires v12");
        require(b.distinct_on.size()<=10000 && (b.distinct_on.empty() || (p.native_query_version>=19 && b.kind==NativeQueryKind::Select && !b.distinct)),"native DISTINCT ON context/version");
        validate_schema(b.output_schema);require(!b.output_schema.empty() && b.output_schema.size()<=10000,"native block width");
        require(b.inputs.size()<=32 && b.joins.size()<=63 && b.groups.size()<=10000 && b.order.size()<=10000,"native block limits");
        require(b.windows.size()<=10000 && (p.native_query_version>=10 || b.windows.empty()),"native windows require v10");has_windows=has_windows || !b.windows.empty();
        require(b.kind==NativeQueryKind::Select || b.windows.empty(),"native set block windows");
        require(b.aggregates.size()<=10000 && (p.native_query_version>=13 || b.aggregates.empty()),"native aggregate descriptors require v13");
        require(b.aggregates.empty() || (b.kind==NativeQueryKind::Select && b.aggregation),"native aggregate descriptor block context");
        has_aggregates=has_aggregates || !b.aggregates.empty();
        require(b.grouping_sets.size()<=4096 && (b.grouping_sets.empty() || (p.native_query_version>=14 && b.kind==NativeQueryKind::Select && b.aggregation)),"native grouping sets context/version");
        has_grouping=has_grouping || !b.grouping_sets.empty();
        for(const auto &set:b.grouping_sets){std::set<uint32_t> keys;require(set.size()<=b.groups.size(),"native grouping set width");for(auto key:set)require(key<b.groups.size() && keys.insert(key).second,"native grouping set key");}
        has_generators=has_generators || bool(b.project_set);
        require(!b.with_ties || (p.native_query_version>=23 && b.has_slice && !b.order.empty()),"native WITH TIES context/version");
        if(b.project_set && b.project_set->phase==NativeQueryProjectSetPhase::AfterOrder)require(!b.distinct,"late ProjectSet cannot precede ordinary DISTINCT");
        require(!b.project_set || (p.native_query_version>=22 && b.kind==NativeQueryKind::Select && !b.project_set->generator.ordinality && unsigned(b.project_set->phase)<=3),"native ProjectSet context/version");
        require(b.has_slice || (!b.limit && !b.offset),"native block slice context");
        require(b.offset<=INT64_MAX && (!b.limit || *b.limit<=INT64_MAX),"native block slice bounds");
        std::vector<Schema> inputs;
        if(b.kind==NativeQueryKind::Select) {
            require(!b.left && !b.right && b.projections.size()==b.output_schema.size(),"native SELECT block shape");
            require(b.aggregation || (b.groups.empty() && !b.having),"native block aggregate context");
            for(const auto &input:b.inputs) {
                require(unsigned(input.kind)<=2,"native input kind");
                const bool series=input.kind==NativeQueryInputKind::IntegerSeries;has_generators=has_generators || series;
                require(series==bool(input.generator) && (!series || (p.native_query_version>=22 && !input.source && !input.query)),"native generator input context/version");
                const bool values=input.kind==NativeQueryInputKind::Values;
                has_values=has_values || values;
                require(!values || (p.native_query_version>=18 && !input.source && !input.query),"native VALUES input version/identity");
                require(values || series || (bool(input.source)!=bool(input.query)),"native input source/query identity");
                require(values || (input.rows.empty() && input.infer_numeric_columns.empty()),"VALUES metadata on existing input");
                require(!input.alias.empty() && input.alias.size()<=16384 && input.alias.find('\0')==std::string::npos,"native input alias");validate_schema(input.schema);
                if(values){
                    require(!input.schema.empty() && !input.rows.empty() && input.rows.size()<=10000 && input.rows.size()*input.schema.size()<=10000,"native VALUES dimensions");
                    for(const auto &row:input.rows)require(row.size()==input.schema.size(),"native VALUES row width");
                    require(p.native_analysis_only || input.infer_numeric_columns.empty(),"unknown VALUES numeric columns require analysis");
                    std::set<uint32_t> inferred;for(auto col:input.infer_numeric_columns)require(col<input.schema.size() && input.schema[col].type==DataType{TypeKind::Decimal,38,0} && inferred.insert(col).second,"native VALUES numeric hint index/type");
                } else if(series){
                    const auto &g=*input.generator;require(input.schema.size()==(g.ordinality?2u:1u) && input.schema[0].type==g.type && !input.schema[0].nullable,"native generator input schema");if(g.ordinality)require(input.schema[1].type==DataType{TypeKind::BigInt} && !input.schema[1].nullable,"native generator ordinality schema");
                } else if(input.source) {
                    auto source=std::find_if(p.relational->relations.begin(),p.relational->relations.end(),[&](const auto &s){return s.id==input.source;});
                    require(source!=p.relational->relations.end() && source->definition.schema==input.schema,"native base input signature");
                } else require(input.query<id && input.schema==p.native_blocks.at(input.query-1).output_schema,"native derived input signature");
                inputs.push_back(input.schema);
            }
        } else {
            require(b.left && b.right && b.left<id && b.right<id && b.inputs.empty() && b.joins.empty() && !b.join_root && b.projections.empty() && !b.filter && !b.having && b.groups.empty() && !b.aggregation && !b.distinct,"native set block shape");
            const auto &l=p.native_blocks[b.left-1].output_schema,&r=p.native_blocks[b.right-1].output_schema;
            require(l.size()==r.size() && l.size()==b.output_schema.size(),"native set width");
            // PG owns common output type selection. DuckDB applies its binding casts.
            inputs.push_back(b.output_schema);
        }
        std::set<uint32_t> nullable;
        std::vector<std::set<uint32_t>> tree(b.joins.size()+1);
        if(!b.inputs.empty()) {
            require(b.joins.size()==2*b.inputs.size()-1 && b.join_root==b.joins.size(),"native scoped Join dimensions");
            std::vector<unsigned> parents(b.joins.size()+1);std::set<uint32_t> leaves;
            for(size_t i=0;i<b.joins.size();++i) {
                const auto &n=b.joins[i];const auto node=i+1;
                require(unsigned(n.kind)<=3,"native scoped Join kind");
                if(n.source) {require(n.source<=b.inputs.size() && leaves.insert(n.source).second && !n.left && !n.right && !n.condition && n.kind==NativeJoinKind::Inner,"native scoped Join leaf");tree[node].insert(n.source);}
                else {require(n.left && n.right && n.left<node && n.right<node && n.left!=n.right && n.condition,"native scoped Join children");require(++parents[n.left]==1 && ++parents[n.right]==1,"native scoped Join shared child");tree[node]=tree[n.left];tree[node].insert(tree[n.right].begin(),tree[n.right].end());if(n.kind==NativeJoinKind::Left || n.kind==NativeJoinKind::Full)nullable.insert(tree[n.right].begin(),tree[n.right].end());if(n.kind==NativeJoinKind::Right || n.kind==NativeJoinKind::Full)nullable.insert(tree[n.left].begin(),tree[n.left].end());}
            }
            require(leaves.size()==b.inputs.size(),"native scoped Join coverage");for(size_t i=1;i<parents.size();++i)require(parents[i]==(i==b.join_root?0u:1u),"native scoped Join disconnected");
        } else require(b.joins.empty() && !b.join_root,"native source-free Join tree");
        bool allow_windows=false,allow_range_numeric=false,in_values=false,allow_series=false;const NativeQuerySubquery *predicate_subquery=nullptr;
        std::function<void(const Expression &,unsigned,bool,const std::set<uint32_t> *)> check;
        check=[&](const Expression &e,unsigned depth,bool aggregate,const std::set<uint32_t> *scope) {
            require(e && depth<64 && ++entries<=100000 && e->children.size()<=10000,"native composition expression limits");type_sql(e->type);
            using E=ExpressionKind;const auto count=e->children.size();
            switch(e->kind) {
            case E::Column: {
                require(!count && e->relation_id && e->relation_id<=inputs.size() && (!scope || scope->count(e->relation_id)),"native composition column scope");
                const auto &s=inputs[e->relation_id-1];auto f=std::find_if(s.begin(),s.end(),[&](const auto &f){return f.id==e->column_id;});
                require(f!=s.end() && f->name==e->name && f->type==e->type && (!nullable.count(e->relation_id) || e->nullable),"native composition column signature");break;
            }
            case E::Integer:case E::Null:case E::TextLiteral:case E::BooleanLiteral:case E::DecimalLiteral:case E::DoubleLiteral:require(!count,"native literal arity");break;
            case E::Compare:require(count==2 && (e->name=="=" || e->name=="<>" || e->name=="<" || e->name==">" || e->name=="<=" || e->name==">="),"native comparison");break;
            case E::And:case E::Or:require(count>=2,"native conjunction arity");break;
            case E::IsNull:case E::IsNotNull:case E::Cast:require(count==1,"native unary arity");break;
            case E::Add:case E::Subtract:case E::Multiply:case E::Divide:require(count==2,"native arithmetic arity");break;
            case E::Coalesce:require(count>=1,"native coalesce arity");break;
            case E::Case:require(count>=3 && count%2==1,"native CASE arity");break;
            case E::Scalar:
                if(e->name=="__cspark_native_series_value"){
                    require(p.native_query_version>=22 && b.project_set && allow_series && !count && e->integer==1 && !e->relation_id && !e->column_id && e->type==b.project_set->generator.type,"native ProjectSet output marker");break;
                }
                if(e->name=="__cspark_native_outer_ref") {
                    require(p.native_query_version>=20 && !in_values && count==1 && e->integer>0 && e->integer<=64 && e->children[0] && e->children[0]->kind==E::Column && e->type==e->children[0]->type && !e->relation_id && !e->column_id,"native outer reference signature");
                    auto owner=uint32_t(id);for(int64_t n=0;n<e->integer;++n){owner=p.native_blocks.at(owner-1).parent;require(owner,"native outer reference depth");}
                    const auto &column=e->children[0];const auto &ancestor=p.native_blocks.at(owner-1);
                    require(column->children.empty() && column->relation_id && column->relation_id<=ancestor.inputs.size(),"native outer reference input");
                    const auto &schema=ancestor.inputs[column->relation_id-1].schema;
                    const auto field=std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id==column->column_id;});
                    require(field!=schema.end() && field->name==column->name && field->type==column->type,"native outer reference column signature");return;
                }
                if(e->name=="__cspark_native_subquery_column") {
                    require(p.native_query_version>=20 && predicate_subquery && !count && e->integer>0 && !e->relation_id && !e->column_id,"native quantified column context");
                    const auto &schema=p.native_blocks[predicate_subquery->query-1].output_schema;
                    require(uint64_t(e->integer)<=schema.size() && schema[e->integer-1].type==e->type,"native quantified column signature");break;
                }
                if(e->name=="__cspark_native_subquery") {
                    require(p.native_query_version>=20 && !count && e->integer>0 && uint64_t(e->integer)<=b.subqueries.size() && !e->relation_id && !e->column_id,"native subquery reference signature");
                    const auto &subquery=b.subqueries[e->integer-1];
                    const auto type=subquery.kind==NativeQuerySubqueryKind::Scalar?p.native_blocks[subquery.query-1].output_schema[0].type:DataType{TypeKind::Boolean};
                    require(e->type==type,"native subquery result signature");break;
                }
                if(e->name=="__cspark_native_analysis_numeric"){
                    require(p.native_query_version>=18 && (p.native_analysis_only || in_values) && e->type==DataType{TypeKind::Decimal,38,0} && count==1 && e->children[0] && e->children[0]->kind==E::TextLiteral && e->children[0]->type==DataType{TypeKind::Varchar} && e->children[0]->children.empty() && !e->relation_id && !e->column_id && e->qualifier.empty() && !e->integer,"native analysis numeric signature/context");
                    validate_native_analysis_numeric(e->children[0]->name);break;
                }
                if(e->name=="__cspark_native_analysis_expression"){
                    require(p.native_analysis_only && p.native_query_version>=18 && count==1 && e->children[0] && e->children[0]->type==e->type && e->integer>0 && uint64_t(e->integer)<=UINT32_MAX && !e->relation_id && !e->column_id && e->qualifier.empty(),"native analysis observer signature/context");
                    size_t semantic_entries=0;std::function<Expression(const Expression &,unsigned)> semantic=[&](const Expression &v,unsigned depth)->Expression{require(v && depth<64 && ++semantic_entries<=100000,"native analysis semantic tree limits");if(v->kind==E::Scalar && v->name=="__cspark_native_analysis_expression" && v->children.size()==1)return semantic(v->children[0],depth+1);auto n=*v;n.children.clear();for(const auto &c:v->children)n.children.push_back(semantic(c,depth+1));return std::make_shared<const BoundExpression>(std::move(n));};
                    std::ostringstream key;expression(key,semantic(e->children[0],0));const auto identity=std::make_pair(index,key.str());auto found=observer_ids.emplace(uint32_t(e->integer),identity);
                    require(found.second || found.first->second==identity,"native analysis observer ID semantic mismatch");
                    auto interned=observer_semantics.emplace(identity,uint32_t(e->integer));require(interned.second || interned.first->second==uint32_t(e->integer),"native analysis expression must use interned observer ID");break;
                }
                if(e->name=="__cspark_native_range_numeric"){
                    require(p.native_query_version>=17 && allow_range_numeric && !e->relation_id && !e->column_id && e->qualifier.empty() && !e->integer && e->type==DataType{TypeKind::Decimal,38,0} && count==1 && e->children[0] && e->children[0]->kind==E::TextLiteral && e->children[0]->type==DataType{TypeKind::Varchar} && e->children[0]->children.empty(),"native RANGE numeric metadata context/signature");
                    require(canonical_native_range_numeric(e->children[0]->name)==e->children[0]->name,"noncanonical RANGE numeric lexeme");break;
                }
                if(e->name=="__cspark_native_grouping") {
                    require(p.native_query_version>=14 && aggregate && count>=1 && count<=31 && e->type==DataType{TypeKind::Integer},"native GROUPING scope/signature");
                    has_grouping=true;aggregate=false;break;
                }
                if(e->name=="__cspark_native_aggregate") {
                    require(p.native_query_version>=13 && aggregate && !count && e->integer>0 &&
                        uint64_t(e->integer)<=b.aggregates.size() && e->type==b.aggregates[e->integer-1].type,
                        "native aggregate reference scope/signature");break;
                }
                if(e->name=="__cspark_native_window") {require(p.native_query_version>=10 && allow_windows && !count && e->integer>0 && uint64_t(e->integer)<=b.windows.size() && e->type==b.windows[e->integer-1].type,"native window reference scope/signature");break;}
                if(e->name=="count_star" || e->name=="count" || e->name=="sum" || e->name=="min" || e->name=="max" || e->name=="avg") {require(aggregate && count==(e->name=="count_star"?0u:1u),"native aggregate context/arity");aggregate=false;}
                else (void)native_scalar_contract(e->name,count);break;
            default:throw std::invalid_argument("unsupported native composition expression");
            }
            const bool saved_windows=allow_windows;
            if(e->kind==E::Scalar && (e->name=="__cspark_native_grouping" || e->name=="count_star" || e->name=="count" || e->name=="sum" || e->name=="min" || e->name=="max" || e->name=="avg"))allow_windows=false;
            for(const auto &child:e->children)check(child,depth+1,aggregate,scope);
            allow_windows=saved_windows;
        };
        const auto generator_check=[&](const NativeQueryGenerator &g){
            require(g.type==DataType{TypeKind::Integer} || g.type==DataType{TypeKind::BigInt},"native integer generator type");
            std::function<void(const Expression &,unsigned)> fixed=[&](const Expression &e,unsigned depth){
                require(e && depth<64,"native generator argument depth");using E=ExpressionKind;
                require(e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt || e->type.kind==TypeKind::Boolean,"native generator argument type");
                switch(e->kind){case E::Integer:case E::Null:case E::BooleanLiteral:case E::Compare:case E::And:case E::Or:case E::IsNull:case E::IsNotNull:case E::Case:case E::Coalesce:break;
                case E::Cast:require(e->children.size()==1 && e->children[0] && (e->type==e->children[0]->type || (e->type.kind==TypeKind::BigInt && (e->children[0]->type.kind==TypeKind::Integer || e->children[0]->type.kind==TypeKind::SmallInt)) || (e->type.kind==TypeKind::Integer && e->children[0]->type.kind==TypeKind::SmallInt)),"native generator lossless cast");break;
                case E::Scalar:require(e->name=="not" || e->name=="greatest" || e->name=="least" || e->name=="null_if" || e->name=="distinct_from","native generator fixed scalar");break;
                default:require(false,"native generator requires fixed arguments");}
                for(const auto &child:e->children)fixed(child,depth+1);
            };
            std::set<uint32_t> no_sources;for(const auto &e:{g.start,g.end,g.step}){require(e && e->type==g.type,"native generator argument signature");fixed(e,0);check(e,0,false,&no_sources);}
        };
        for(const auto &input:b.inputs)if(input.generator)generator_check(*input.generator);
        if(b.project_set)generator_check(b.project_set->generator);
        for(const auto &input:b.inputs)if(input.kind==NativeQueryInputKind::Values){
            std::set<uint32_t> no_sources;in_values=true;for(const auto &row:input.rows)for(const auto &cell:row)check(cell,0,false,&no_sources);in_values=false;
        }
        for(size_t i=0;i<b.joins.size();++i)if(b.joins[i].condition){check(b.joins[i].condition,0,false,&tree[i+1]);require(b.joins[i].condition->type.kind==TypeKind::Boolean,"native Join condition type");}
        if(b.filter){check(b.filter,0,false,nullptr);require(b.filter->type.kind==TypeKind::Boolean,"native filter type");}
        allow_series=b.project_set && b.project_set->phase==NativeQueryProjectSetPhase::BeforeGroup;
        for(const auto &g:b.groups)check(g,0,false,nullptr);
        for(const auto &aggregate:b.aggregates) {
            const bool compatible=native_count_compat(aggregate.function,aggregate.arguments.size());
            if(compatible){require(p.native_query_version>=16,"native count compatibility requires v16");count_compat=true;}
            else native_aggregate_contract(aggregate.function,aggregate.arguments.size(),aggregate.distinct);
            type_sql(aggregate.type);
            if(aggregate.function=="count" || aggregate.function=="count_star" || aggregate.function=="regr_count")
                require(aggregate.type==DataType{TypeKind::BigInt},"native aggregate count return type");
            if(aggregate.function=="bool_and" || aggregate.function=="bool_or")
                require(aggregate.type==DataType{TypeKind::Boolean},"native boolean aggregate return type");
            for(const auto &arg:aggregate.arguments)check(arg,0,false,nullptr);
            if(aggregate.filter){check(aggregate.filter,0,false,nullptr);require(aggregate.filter->type.kind==TypeKind::Boolean,"native aggregate filter type");}
        }
        if(b.having){check(b.having,0,b.aggregation,nullptr);require(b.having->type.kind==TypeKind::Boolean,"native HAVING type");}
        allow_series=b.project_set && unsigned(b.project_set->phase)<=unsigned(NativeQueryProjectSetPhase::BeforeWindow);
        for(const auto &window:b.windows) {
            const bool rank=window.function=="row_number" || window.function=="rank" || window.function=="dense_rank";
            const bool fractional=window.function=="percent_rank" || window.function=="cume_dist";
            const bool frameless=rank || fractional || window.function=="lag" || window.function=="lead" || window.function=="ntile";
            const bool count=window.function=="count" || window.function=="count_star" || window.function=="regr_count";
            require(unsigned(window.frame_unit)<=2 && unsigned(window.exclusion)<=3,"native window frame unit/exclusion");
            const bool extended=window.frame_unit!=NativeWindowFrameUnit::Rows || window.exclusion!=NativeWindowExclusion::NoOthers || fractional;
            extended_windows=extended_windows || extended;
            require(!extended || p.native_query_version>=11,"native extended windows require v11");
            const bool range=window.frame_unit==NativeWindowFrameUnit::Range;
            const bool offsets=bool(window.start_expression) || bool(window.end_expression) || window.start_calendar || window.end_calendar;
            require(!offsets || (p.native_query_version>=17 && (range || p.native_query_version>=19) && !window.start_offset && !window.end_offset),"native typed window version/context");typed_range=typed_range || offsets;
            require(range || (!window.start_calendar && !window.end_calendar),"native calendar offset requires RANGE");
            if(range){
                require(!window.start_offset && !window.end_offset,"native RANGE integer offsets forbidden");
                require(unsigned(bool(window.start_expression))+unsigned(bool(window.start_calendar))==unsigned(window.start==NativeWindowBoundary::Preceding || window.start==NativeWindowBoundary::Following),"native RANGE start metadata");
                require(unsigned(bool(window.end_expression))+unsigned(bool(window.end_calendar))==unsigned(window.end==NativeWindowBoundary::Preceding || window.end==NativeWindowBoundary::Following),"native RANGE end metadata");
                require(!offsets || window.order.size()==1,"native RANGE offsets require one order key");
            }
            std::set<uint32_t> no_sources;
            const auto numeric_offset=[&](const Expression &e){if(!e)return;allow_range_numeric=true;check(e,0,false,&no_sources);allow_range_numeric=false;require(e->type.kind==TypeKind::Decimal || e->type.kind==TypeKind::Double || e->type.kind==TypeKind::Float || e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt,"native RANGE numeric type");};
            numeric_offset(window.start_expression);numeric_offset(window.end_expression);
            std::function<void(const LocalCalendarOffset &,unsigned)> calendar=[&](const LocalCalendarOffset &v,unsigned depth){
                require(depth<64 && ++entries<=100000 && v.operation<=6 && !v.infinity,"native calendar metadata limit/infinity");
                const auto arity=v.operation==2 || v.operation==3?2u:v.operation>=4?1u:0u;
                require(v.arguments.size()==arity && bool(v.factor)==(v.operation==5 || v.operation==6),"native calendar arity/factor");
                require(!v.operation || (!v.months && !v.days && !v.micros),"native calendar nonliteral fields");
                if(v.factor){allow_range_numeric=true;check(*v.factor,0,false,&no_sources);allow_range_numeric=false;require((*v.factor)->type==DataType{TypeKind::Double},"native calendar factor type");}
                for(const auto &child:v.arguments)calendar(child,depth+1);
            };
            if(window.start_calendar)calendar(*window.start_calendar,0);if(window.end_calendar)calendar(*window.end_calendar,0);
            require(window.frame_unit!=NativeWindowFrameUnit::Groups || !window.order.empty(),"native GROUPS requires ordering");
            const bool compatible=native_count_compat(window.function,window.arguments.size());
            if(compatible){require(p.native_query_version>=16,"native count window compatibility requires v16");count_compat=true;}
            else native_window_contract(window.function,window.arguments.size(),bool(window.filter));
            const bool new_window=native_extended_window(window.function,bool(window.filter));new_windows=new_windows || new_window;
            require(!new_window || p.native_query_version>=15,"native extended window requires v15");
            type_sql(window.type);
            require(window.partitions.size()<=10000 && window.order.size()<=10000,"native window dimensions");
            require(unsigned(window.start)<=3 && unsigned(window.end)>=1 && unsigned(window.end)<=4 && unsigned(window.start)<=unsigned(window.end),"native ROWS boundary order");
            require(window.start_offset<=INT64_MAX && window.end_offset<=INT64_MAX,"native ROWS offset bound");
            require((window.start==NativeWindowBoundary::Preceding || window.start==NativeWindowBoundary::Following) || !window.start_offset,"native unused starting offset");
            require((window.end==NativeWindowBoundary::Preceding || window.end==NativeWindowBoundary::Following) || !window.end_offset,"native unused ending offset");
            if(frameless && p.native_query_version<19)require(window.frame_unit==NativeWindowFrameUnit::Rows && window.exclusion==NativeWindowExclusion::NoOthers && window.start==NativeWindowBoundary::UnboundedPreceding && window.end==NativeWindowBoundary::CurrentRow && !window.start_offset && !window.end_offset,"native rank frame normalization");
            if(rank || count)require(window.type==DataType{TypeKind::BigInt},"native ranking/count return type");
            if(fractional)require(window.type==DataType{TypeKind::Double},"native fractional ranking return type");
            if(window.function=="ntile")require(window.type==DataType{TypeKind::Integer},"native NTILE return type");
            if(window.function=="bool_and" || window.function=="bool_or")require(window.type==DataType{TypeKind::Boolean},"native boolean window return type");
            if(window.filter){check(window.filter,0,b.aggregation,nullptr);require(window.filter->type==DataType{TypeKind::Boolean},"native window filter type");}
            for(const auto &arg:window.arguments)check(arg,0,b.aggregation,nullptr);
            for(const auto &key:window.partitions)check(key,0,b.aggregation,nullptr);
            for(const auto &key:window.order)check(key.expression,0,b.aggregation,nullptr);
        }
        allow_windows=true;allow_series=bool(b.project_set);
        for(const auto &subquery:b.subqueries)if(subquery.test){predicate_subquery=&subquery;check(subquery.test,0,b.aggregation,nullptr);predicate_subquery=nullptr;}
        for(size_t i=0;i<b.projections.size();++i){const auto &o=b.projections[i];require(o.aggregate==AggregateFunction::None && o.name==b.output_schema[i].name && o.expression && o.expression->type==b.output_schema[i].type,("native projection signature column="+std::to_string(i+1)+" expression="+(o.expression?type_sql(o.expression->type):"missing")+" output="+type_sql(b.output_schema[i].type)).c_str());check(o.expression,0,b.aggregation,nullptr);}
        allow_series=b.project_set && b.project_set->phase!=NativeQueryProjectSetPhase::AfterOrder;
        for(const auto &o:b.order)check(o.expression,0,b.aggregation,nullptr);
        for(const auto &e:b.distinct_on)check(e,0,b.aggregation,nullptr);
    }
    require(p.native_query_version!=18 || p.native_analysis_only || has_values,"native v18 requires VALUES or analysis context");
    if(p.native_query_version<18)require((p.native_query_version==17)==typed_range,"native composition typed RANGE version mismatch");
    if(p.native_query_version<17)require((p.native_query_version==16)==count_compat,"native composition count version mismatch");
    if(p.native_query_version<16)require((p.native_query_version==15)==new_windows,"native composition extended window version mismatch");
    if(p.native_query_version<15)require((p.native_query_version==14)==has_grouping,"native composition grouping version mismatch");
    if(p.native_query_version<14)require((p.native_query_version==13)==has_aggregates,"native composition aggregate version mismatch");
    if(p.native_query_version<13)require((p.native_query_version==12)==extended_sets,"native composition set version mismatch");
    if(p.native_query_version<12)require((p.native_query_version>=10)==has_windows && (p.native_query_version==11)==extended_windows,"native composition window version mismatch");
    require(p.native_query_version>=23 || (p.native_query_version==22)==has_generators,"native generator version mismatch");
    require((p.native_query_version==23)==std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return block.with_ties;}),"native WITH TIES version mismatch");
    require(p.relational->output_schema==p.native_blocks.back().output_schema,"native root output signature");
}
std::string encode_native_composition(const BoundPlan &p) {
    validate_native_composition(p);std::ostringstream out;out<<"CSPARK_NATIVE_COMPOSITION "<<(p.native_query_version==23?15:p.native_query_version==22?14:p.native_query_version==21?13:p.native_query_version==20?12:p.native_query_version==19?11:p.native_query_version==18?10:p.native_query_version==17?9:p.native_query_version==16?8:p.native_query_version==15?7:p.native_query_version==14?6:p.native_query_version==13?5:p.native_query_version==12?4:p.native_query_version==11?3:p.native_query_version==10?2:1)<<"\nrelations "<<p.relational->relations.size()<<'\n';
    for(const auto &r:p.relational->relations){out<<"relation "<<r.id<<' '<<std::quoted(r.table)<<' '<<std::quoted(r.alias)<<"\nsnapshot "<<bool(r.definition.snapshot);if(r.definition.snapshot){const auto &s=*r.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}out<<'\n';schema(out,r.definition.schema);}
    out<<"blocks "<<p.native_blocks.size()<<' '<<p.native_root<<'\n';
    for(const auto &b:p.native_blocks){
        out<<"block "<<unsigned(b.kind)<<' '<<b.left<<' '<<b.right<<' '<<b.materialized<<' '<<b.aggregation<<' '<<b.distinct<<'\n';schema(out,b.output_schema);
        out<<"inputs "<<b.inputs.size()<<'\n';for(const auto &i:b.inputs){out<<"input "<<i.source<<' '<<i.query<<' '<<std::quoted(i.alias)<<'\n';schema(out,i.schema);
            if(p.native_query_version>=18){out<<"input_kind "<<unsigned(i.kind)<<"\nrows "<<i.rows.size()<<'\n';for(const auto &row:i.rows){out<<"row "<<row.size()<<'\n';for(const auto &e:row)expression(out,e);}out<<"infer_numeric_columns "<<i.infer_numeric_columns.size();for(auto c:i.infer_numeric_columns)out<<' '<<c;out<<'\n';}if(p.native_query_version>=22){out<<"input_generator "<<bool(i.generator)<<'\n';if(i.generator)generator_tree(out,*i.generator);}}
        out<<"joins "<<b.joins.size()<<' '<<b.join_root<<'\n';for(const auto &n:b.joins){out<<"join "<<n.source<<' '<<n.left<<' '<<n.right<<' '<<unsigned(n.kind)<<' '<<bool(n.condition)<<'\n';if(n.condition)expression(out,n.condition);}
        out<<"filter "<<bool(b.filter)<<'\n';if(b.filter)expression(out,b.filter);
        out<<"groups "<<b.groups.size()<<'\n';for(const auto &e:b.groups)expression(out,e);
        out<<"having "<<bool(b.having)<<'\n';if(b.having)expression(out,b.having);
        out<<"orders "<<b.order.size()<<'\n';for(const auto &o:b.order){out<<"order "<<o.descending<<' '<<o.nulls_first<<'\n';expression(out,o.expression);}
        out<<"slice "<<b.has_slice<<' '<<bool(b.limit)<<' '<<b.limit.value_or(0)<<' '<<b.offset<<'\n';
        if(p.native_query_version>=10){
            out<<"windows "<<b.windows.size()<<'\n';
            for(const auto &w:b.windows){out<<"window "<<std::quoted(w.function)<<' ';type(out,w.type);out<<' '<<unsigned(w.start)<<' '<<unsigned(w.end)<<' '<<w.start_offset<<' '<<w.end_offset;if(p.native_query_version>=11)out<<' '<<unsigned(w.frame_unit)<<' '<<unsigned(w.exclusion);out<<'\n';
                out<<"arguments "<<w.arguments.size()<<'\n';for(const auto &e:w.arguments)expression(out,e);
                out<<"partitions "<<w.partitions.size()<<'\n';for(const auto &e:w.partitions)expression(out,e);
                out<<"orders "<<w.order.size()<<'\n';for(const auto &o:w.order){out<<"order "<<o.descending<<' '<<o.nulls_first<<'\n';expression(out,o.expression);}if(p.native_query_version>=15){out<<"filter "<<bool(w.filter)<<'\n';if(w.filter)expression(out,w.filter);}
                if(p.native_query_version>=17){for(const auto &e:{w.start_expression,w.end_expression}){out<<"range_expression "<<bool(e)<<'\n';if(e)expression(out,e);}for(const auto &c:{w.start_calendar,w.end_calendar}){out<<"range_calendar "<<bool(c)<<'\n';if(c)calendar_tree(out,*c);}}}
        }
        if(p.native_query_version>=13){
            out<<"aggregates "<<b.aggregates.size()<<'\n';
            for(const auto &a:b.aggregates){out<<"aggregate "<<std::quoted(a.function)<<' ';type(out,a.type);out<<' '<<a.distinct<<'\n';
                out<<"arguments "<<a.arguments.size()<<'\n';for(const auto &e:a.arguments)expression(out,e);
                out<<"filter "<<bool(a.filter)<<'\n';if(a.filter)expression(out,a.filter);}
        }
        if(p.native_query_version>=14){out<<"grouping_sets "<<b.grouping_sets.size()<<'\n';for(const auto &set:b.grouping_sets){out<<"grouping_set "<<set.size();for(auto key:set)out<<' '<<key;out<<'\n';}}
        if(p.native_query_version>=19){out<<"distinct_on "<<b.distinct_on.size()<<'\n';for(const auto &e:b.distinct_on)expression(out,e);}
        if(p.native_query_version>=20){out<<"subqueries "<<b.parent<<' '<<b.subqueries.size()<<'\n';for(const auto &subquery:b.subqueries){out<<"subquery "<<unsigned(subquery.kind)<<' '<<subquery.query<<' '<<bool(subquery.test)<<'\n';if(subquery.test)expression(out,subquery.test);}}
        if(p.native_query_version>=22){out<<"project_set "<<bool(b.project_set)<<'\n';if(b.project_set){out<<"phase "<<unsigned(b.project_set->phase)<<'\n';generator_tree(out,b.project_set->generator);}}
        if(p.native_query_version>=23)out<<"with_ties "<<b.with_ties<<'\n';
        out<<"projections "<<b.projections.size()<<'\n';for(const auto &o:b.projections){out<<"projection "<<std::quoted(o.name)<<'\n';expression(out,o.expression);}
    }out<<"end\n";auto wire=out.str();require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");return wire;
}
BoundPlan decode_native_composition(const std::string &wire,bool analysis_only) {
    require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");Reader r(wire,true);BoundPlan p;p.native_query=true;p.native_query_version=9;p.format_version=3;p.relational=LogicalPlan{};p.native_analysis_only=analysis_only;
    r.tag("CSPARK_NATIVE_COMPOSITION");const auto version=r.number(15);require(version>=1 && version<=15,"native composition version");p.native_query_version=version==15?23:version==14?22:version==13?21:version==12?20:version==11?19:version==10?18:version==9?17:version==8?16:version==7?15:version==6?14:version==5?13:version==4?12:version==3?11:version==2?10:9;r.tag("relations");auto count=r.number(128);
    for(uint32_t i=0;i<count;++i){r.tag("relation");BoundRelation s;s.id=r.number(128);s.table=r.text();s.alias=r.text();r.tag("snapshot");if(r.number(1)){SourceSnapshot a;a.table_id=r.text();a.catalog_revision=r.signed_bound();a.metadata_uri=r.text();a.snapshot_id=r.signed_bound();s.definition.snapshot=a;}s.definition.schema=r.schema();p.relational->relations.push_back(std::move(s));}
    r.tag("blocks");count=r.number(128);p.native_root=r.number(128);
    for(uint32_t i=0;i<count;++i){NativeQueryBlock b;r.tag("block");b.kind=static_cast<NativeQueryKind>(r.number(version>=4?6:2));b.left=r.number(128);b.right=r.number(128);b.materialized=r.number(1);b.aggregation=r.number(1);b.distinct=r.number(1);b.output_schema=r.schema();r.tag("inputs");auto n=r.number(32);
        for(uint32_t j=0;j<n;++j){NativeQueryInput a;r.tag("input");a.source=r.number(128);a.query=r.number(128);a.alias=r.text();a.schema=r.schema();if(version>=10){r.tag("input_kind");a.kind=static_cast<NativeQueryInputKind>(r.number(version>=14?2:1));r.tag("rows");auto rows=r.number(10000);uint64_t cells=0;for(uint32_t row=0;row<rows;++row){r.tag("row");auto width=r.number(10000);cells+=width;require(cells<=10000,"VALUES cell limit");std::vector<Expression> values;for(uint32_t col=0;col<width;++col)values.push_back(r.expression());a.rows.push_back(std::move(values));}r.tag("infer_numeric_columns");auto cols=r.number(10000);for(uint32_t col=0;col<cols;++col)a.infer_numeric_columns.push_back(r.number(10000));}if(version>=14){r.tag("input_generator");if(r.number(1))a.generator=r.generator();}b.inputs.push_back(std::move(a));}
        r.tag("joins");n=r.number(63);b.join_root=r.number(63);for(uint32_t j=0;j<n;++j){NativeJoinNode a;r.tag("join");a.source=r.number(32);a.left=r.number(63);a.right=r.number(63);a.kind=static_cast<NativeJoinKind>(r.number(3));if(r.number(1))a.condition=r.expression();b.joins.push_back(std::move(a));}
        r.tag("filter");if(r.number(1))b.filter=r.expression();r.tag("groups");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.groups.push_back(r.expression());r.tag("having");if(r.number(1))b.having=r.expression();r.tag("orders");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("order");bool descending=r.number(1),nulls=r.number(1);b.order.push_back({r.expression(),descending,nulls});}r.tag("slice");b.has_slice=r.number(1);bool has_limit=r.number(1);auto limit=r.signed_bound();b.offset=r.signed_bound();if(has_limit)b.limit=limit;else require(!limit,"native unused limit");if(version>=2){r.tag("windows");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryWindow w;r.tag("window");w.function=r.text();w.type=r.type();w.start=static_cast<NativeWindowBoundary>(r.number(4));w.end=static_cast<NativeWindowBoundary>(r.number(4));w.start_offset=r.signed_bound();w.end_offset=r.signed_bound();if(version>=3){w.frame_unit=static_cast<NativeWindowFrameUnit>(r.number(2));w.exclusion=static_cast<NativeWindowExclusion>(r.number(3));}r.tag("arguments");auto m=r.number(version>=8?100:version>=7?3:1);for(uint32_t k=0;k<m;++k)w.arguments.push_back(r.expression());r.tag("partitions");m=r.number(10000);for(uint32_t k=0;k<m;++k)w.partitions.push_back(r.expression());r.tag("orders");m=r.number(10000);for(uint32_t k=0;k<m;++k){r.tag("order");bool descending=r.number(1),nulls=r.number(1);w.order.push_back({r.expression(),descending,nulls});}if(version>=7){r.tag("filter");if(r.number(1))w.filter=r.expression();}if(version>=9){r.tag("range_expression");if(r.number(1))w.start_expression=r.expression();r.tag("range_expression");if(r.number(1))w.end_expression=r.expression();r.tag("range_calendar");if(r.number(1))w.start_calendar=r.calendar();r.tag("range_calendar");if(r.number(1))w.end_calendar=r.calendar();}b.windows.push_back(std::move(w));}}
        if(version>=5){r.tag("aggregates");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryAggregate a;
            r.tag("aggregate");a.function=r.text();a.type=r.type();a.distinct=r.number(1);
            r.tag("arguments");auto m=r.number(version>=8?100:2);for(uint32_t k=0;k<m;++k)a.arguments.push_back(r.expression());
            r.tag("filter");if(r.number(1))a.filter=r.expression();b.aggregates.push_back(std::move(a));}}
        if(version>=6){r.tag("grouping_sets");n=r.number(4096);for(uint32_t j=0;j<n;++j){r.tag("grouping_set");auto m=r.number(10000);std::vector<uint32_t> set;for(uint32_t k=0;k<m;++k)set.push_back(r.number(10000));b.grouping_sets.push_back(std::move(set));}}
        if(version>=11){r.tag("distinct_on");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.distinct_on.push_back(r.expression());}
        if(version>=12){r.tag("subqueries");b.parent=r.number(128);n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQuerySubquery subquery;r.tag("subquery");subquery.kind=static_cast<NativeQuerySubqueryKind>(r.number(3));subquery.query=r.number(128);if(r.number(1))subquery.test=r.expression();b.subqueries.push_back(std::move(subquery));}}
        if(version>=14){r.tag("project_set");if(r.number(1)){NativeQueryProjectSet set;r.tag("phase");set.phase=static_cast<NativeQueryProjectSetPhase>(r.number(3));set.generator=r.generator();b.project_set=std::move(set);}}
        if(version>=15){r.tag("with_ties");b.with_ties=r.number(1);}
        r.tag("projections");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("projection");auto name=r.text();b.projections.push_back({name,r.expression()});}p.native_blocks.push_back(std::move(b));
    }r.tag("end");wire_text::finish(r.in);if(!p.native_blocks.empty())p.relational->output_schema=p.native_blocks.back().output_schema;validate_native_composition(p);return p;
}

} // namespace cspark
