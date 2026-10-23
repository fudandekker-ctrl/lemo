#include "cspark/plan/bound_plan.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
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
struct Reader {
    std::istringstream in;uint64_t entries=0;
    explicit Reader(const std::string &text):in(text){}
    std::string token(){std::string s;require(bool(in>>s),"truncated payload");return s;}
    void tag(const char *expected){require(token()==expected,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    uint32_t count(){auto n=number(10000);entries+=n;require(entries<=100000,"entry limit");return n;}
    std::string text(){auto result=wire_text::quoted(in);require(result.size()<=16384,"string limit");return result;}
    DataType type(){DataType result{static_cast<TypeKind>(number(unsigned(TypeKind::Integer))),number(38),number(38)};type_sql(result);return result;}
    Schema schema(){
        tag("schema");auto n=count();Schema result;
        for(uint32_t i=0;i<n;++i){tag("field");auto id=number();auto name=text();auto t=type();bool nullable=number(1);result.push_back({id,name,t,nullable});}
        validate_schema(result);return result;
    }
    Expression expression(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"expression limit");tag("expression");
        auto kind=static_cast<ExpressionKind>(number(unsigned(ExpressionKind::TextLiteral)));auto t=type();bool nullable=number(1);
        auto relation=number(),column=number();auto qualifier=text(),name=text();auto value=token();int64_t integer=0;
        auto parsed=std::from_chars(value.data(),value.data()+value.size(),integer);
        require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"invalid integer literal");
        auto n=count();std::vector<Expression> children;
        for(uint32_t i=0;i<n;++i)children.push_back(expression(depth+1));
        return std::make_shared<const BoundExpression>(BoundExpression{kind,t,nullable,relation,column,qualifier,name,integer,std::move(children)});
    }
    int64_t signed_bound(){return wire_text::integer(token(),INT64_MAX);}
};
}
void validate_relational_bound_plan(const BoundPlan &p) {
    require(p.format_version==3 && p.semantic_version==1 && p.relational && p.source_name.empty() && !p.snapshot && p.source_schema.empty() && p.nodes.empty(),"version/legacy field mismatch");
    require(p.relational->relations.size()==2 && p.relational->join_condition,"v3 requires two relational sources and Join");
    auto validation=*p.relational;
    for(auto &relation:validation.relations) {
        auto &source=relation.definition;
        require(!relation.table.empty() && relation.table.size()<=16384 && relation.table.find('\0')==std::string::npos &&
            relation.alias.size()<=16384 && relation.alias.find('\0')==std::string::npos,"invalid source name/alias");
        require(source.files.empty() && source.object_uris.empty() && !source.empty_source && !source.statistics && source.file_statistics.empty() && source.file_row_groups.empty(),"physical source binding in public plan");
        if(source.snapshot){const auto &s=*source.snapshot;require(!s.table_id.empty() && !s.metadata_uri.empty() && s.catalog_revision>0 && s.snapshot_id>=0 && s.table_id.find('\0')==std::string::npos && s.metadata_uri.find('\0')==std::string::npos,"invalid fixed snapshot");}
        source.empty_source=true; // Validation only: the master must resolve actual ranges.
    }
    validate_logical_plan(validation);
}
std::string encode_relational_bound_plan(const BoundPlan &p) {
    validate_relational_bound_plan(p);const auto &query=*p.relational;std::ostringstream out;
    out<<"CSPARK_BOUND_PLAN 3\nsemantics 1\nrelations "<<query.relations.size()<<'\n';
    for(const auto &relation:query.relations) {
        out<<"relation "<<relation.id<<' '<<std::quoted(relation.table)<<' '<<std::quoted(relation.alias)<<"\nsnapshot "<<bool(relation.definition.snapshot);
        if(relation.definition.snapshot){const auto &s=*relation.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}
        out<<'\n';schema(out,relation.definition.schema);
    }
    out<<"join\n";expression(out,query.join_condition);
    out<<"filter "<<bool(query.filter)<<'\n';if(query.filter)expression(out,query.filter);
    out<<"group "<<bool(query.group_key)<<'\n';if(query.group_key)expression(out,query.group_key);
    out<<"projections "<<query.projections.size()<<'\n';
    for(const auto &projection:query.projections){out<<"projection "<<std::quoted(projection.name)<<' '<<unsigned(projection.aggregate)<<' '<<bool(projection.expression)<<'\n';if(projection.expression)expression(out,projection.expression);}
    schema(out,query.output_schema);out<<"end\n";auto result=out.str();decode_relational_bound_plan(result);return result;
}
BoundPlan decode_relational_bound_plan(const std::string &text) {
    require(!text.empty() && text.size()<=4*1024*1024 && text.find('\0')==std::string::npos,"payload size/NUL");Reader r(text);BoundPlan result;result.format_version=3;
    r.tag("CSPARK_BOUND_PLAN");require(r.number()==3,"unsupported version");r.tag("semantics");require(r.number()==1,"unsupported semantics");
    LogicalPlan query;r.tag("relations");auto n=r.number(2);require(n==2,"source count");
    for(uint32_t i=0;i<n;++i){
        r.tag("relation");auto id=r.number();auto table=r.text(),alias=r.text();TableDefinition source;
        r.tag("snapshot");if(r.number(1)){SourceSnapshot s;s.table_id=r.text();s.catalog_revision=r.signed_bound();s.metadata_uri=r.text();s.snapshot_id=r.signed_bound();source.snapshot=s;}
        source.schema=r.schema();query.relations.push_back({id,table,alias,source});
    }
    r.tag("join");query.join_condition=r.expression();r.tag("filter");if(r.number(1))query.filter=r.expression();
    r.tag("group");if(r.number(1))query.group_key=r.expression();r.tag("projections");n=r.count();
    for(uint32_t i=0;i<n;++i){r.tag("projection");auto name=r.text();auto function=static_cast<AggregateFunction>(r.number(unsigned(AggregateFunction::Max)));Expression e;if(r.number(1))e=r.expression();query.projections.push_back({name,e,function});}
    query.output_schema=r.schema();r.tag("end");wire_text::finish(r.in);result.relational=std::move(query);validate_relational_bound_plan(result);return result;
}
} // namespace cspark
