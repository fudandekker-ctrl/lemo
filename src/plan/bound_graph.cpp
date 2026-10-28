#include "cspark/plan/bound_plan.hpp"
#include "source_binding_validation.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
#include <algorithm>
#include <sstream>

namespace cspark {
namespace {
void require(bool ok,const char *message) {if(!ok)throw std::invalid_argument(std::string("operator graph: ")+message);}
struct Reader {
    std::istringstream in;
    explicit Reader(const std::string &wire):in(wire){}
    std::string word(){std::string s;require(bool(in>>s),"truncated wire");return s;}
    void tag(const char *s){require(word()==s,"unexpected tag");}
    uint64_t number(uint64_t max=UINT32_MAX){return wire_text::integer(word(),max);}
    std::string text(){return wire_text::quoted(in);}
};
}
const std::vector<BoundRelation> *bound_relations(const BoundPlan &p) {
    if(p.graph)return &p.graph->sources;
    return p.relational?&p.relational->relations:nullptr;
}
std::vector<BoundRelation> *bound_relations(BoundPlan &p) {
    if(p.graph)return &p.graph->sources;
    return p.relational?&p.relational->relations:nullptr;
}
void validate_graph_bound_plan(const BoundPlan &p) {
    require((p.format_version==4 || p.format_version==5 || p.format_version==6) && p.semantic_version==1 && p.graph && !p.relational && p.source_name.empty() &&
        p.source_schema.empty() && !p.snapshot && p.nodes.empty(),"version/legacy fields");
    const auto &g=*p.graph;validate_local_plan(g.operators);
    require((!g.sources.empty() || g.operators.version>=35) && g.sources.size()<=128 && g.sources.size()==g.operators.inputs.size() &&
        g.operators.outputs.size()==1+g.subqueries.size(),"source/output count");
    require(p.format_version>=5 || g.shared_roots.empty(),"shared roots require v5");
    require(g.shared_roots.size()<=10000,"shared root count");
    std::set<uint32_t> roots;
    for(auto id:g.shared_roots) {
        require(roots.insert(id).second,"duplicate shared root");
        require(std::any_of(g.operators.nodes.begin(),g.operators.nodes.end(),
            [&](const auto &node){return node.id==id;}),"unknown shared root");
    }
    validate_bound_subqueries(p);
    std::set<uint32_t> ids;
    for(const auto &r:g.sources) {
        require(r.id>0 && ids.insert(r.id).second && !r.table.empty() && r.table.size()<=256 && r.alias.size()<=256,"source identity");
        const auto &s=r.definition;
        require(s.files.empty() && s.object_uris.empty() && !s.statistics && !s.empty_source &&
            s.file_statistics.empty() && s.file_row_groups.empty(),"physical source in public graph");
        bound_validation_detail::validate_source_descriptor(r.table,s.schema,s.snapshot);
        auto port=std::find_if(g.operators.inputs.begin(),g.operators.inputs.end(),[&](const auto &i){return i.id==r.id;});
        require(port!=g.operators.inputs.end() && port->schema==s.schema,"source port/schema mismatch");
    }
}
std::string encode_graph_bound_plan(const BoundPlan &p) {
    validate_graph_bound_plan(p);std::ostringstream out;
    out<<"CSPARK_BOUND_PLAN "<<p.format_version<<"\nsemantics 1\nrelations "<<p.graph->sources.size()<<'\n';
    for(const auto &r:p.graph->sources) {
        out<<"relation "<<r.id<<' '<<std::quoted(r.table)<<' '<<std::quoted(r.alias)<<"\nsnapshot "<<bool(r.definition.snapshot);
        if(r.definition.snapshot){const auto &s=*r.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}
        out<<"\nschema "<<r.definition.schema.size()<<'\n';
        for(const auto &f:r.definition.schema)out<<"field "<<f.id<<' '<<std::quoted(f.name)<<' '<<unsigned(f.type.kind)<<' '<<f.type.precision<<' '<<f.type.scale<<' '<<f.nullable<<'\n';
    }
    if(p.format_version>=5) {out<<"shared_roots "<<p.graph->shared_roots.size();for(auto id:p.graph->shared_roots)out<<' '<<id;out<<'\n';}
    if(p.format_version==6) {
        out<<"subqueries "<<p.graph->subqueries.size()<<'\n';
        for(const auto &q:p.graph->subqueries){out<<"subquery "<<q.id<<' '<<q.root<<' '<<q.parameters.size();for(auto t:q.parameters)out<<' '<<unsigned(t.kind)<<' '<<t.precision<<' '<<t.scale;out<<'\n';}
    }
    out<<"operators "<<std::quoted(encode_local_plan(p.graph->operators))<<"\nend\n";return out.str();
}
BoundPlan decode_graph_bound_plan(const std::string &wire) {
    require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"wire size/NUL");
    Reader r(wire);r.tag("CSPARK_BOUND_PLAN");auto version=r.number();require(version==4 || version==5 || version==6,"version");r.tag("semantics");require(r.number()==1,"semantics");
    BoundPlan p;p.format_version=version;p.graph=BoundOperatorGraph{};r.tag("relations");auto count=r.number(128);
    for(uint32_t i=0;i<count;++i) {
        r.tag("relation");BoundRelation source;source.id=r.number();source.table=r.text();source.alias=r.text();r.tag("snapshot");
        if(r.number(1)){SourceSnapshot s;s.table_id=r.text();s.catalog_revision=r.number(INT64_MAX);s.metadata_uri=r.text();s.snapshot_id=r.number(INT64_MAX);source.definition.snapshot=s;}
        r.tag("schema");auto fields=r.number(10000);source.definition.schema.clear();
        for(uint32_t j=0;j<fields;++j){r.tag("field");ColumnField f;f.id=r.number();f.name=r.text();f.type={static_cast<TypeKind>(r.number(unsigned(TypeKind::Last))),uint32_t(r.number(38)),uint32_t(r.number(38))};f.nullable=r.number(1);source.definition.schema.push_back(f);}
        p.graph->sources.push_back(std::move(source));
    }
    if(version>=5){r.tag("shared_roots");auto roots=r.number(10000);for(uint32_t i=0;i<roots;++i)p.graph->shared_roots.push_back(r.number());}
    if(version==6){r.tag("subqueries");auto count=r.number(128);for(uint32_t i=0;i<count;++i){r.tag("subquery");BoundScalarSubquery q;q.id=r.number(10000);q.root=r.number();auto n=r.number(32);for(uint32_t j=0;j<n;++j)q.parameters.push_back({static_cast<TypeKind>(r.number(unsigned(TypeKind::Last))),uint32_t(r.number(38)),uint32_t(r.number(38))});p.graph->subqueries.push_back(std::move(q));}}
    r.tag("operators");p.graph->operators=decode_local_plan(r.text());r.tag("end");wire_text::finish(r.in);validate_graph_bound_plan(p);return p;
}
} // namespace cspark
