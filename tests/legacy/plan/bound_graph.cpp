#include "cspark/plan/bound_plan.hpp"
#include "../../../src/plan/source_binding_validation.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
#include <map>
#include <functional>
#include <algorithm>
#include <sstream>

namespace cspark {
namespace {
void require(bool ok,const char *message) {if(!ok)throw std::invalid_argument(std::string("operator graph: ")+message);}
struct Reader {
    std::istringstream in;
    uint64_t entries=0;
    explicit Reader(const std::string &wire):in(wire){}
    std::string word(){std::string s;require(bool(in>>s),"truncated wire");return s;}
    void tag(const char *s){require(word()==s,"unexpected tag");}
    uint64_t number(uint64_t max=UINT32_MAX){return wire_text::integer(word(),max);}
    uint32_t count(){auto n=number(10000);entries+=n;require(entries<=100000,"entry budget");return uint32_t(n);}
    std::string text(){return wire_text::quoted(in);}
};
DataType read_type(Reader &r) {
    DataType type{static_cast<TypeKind>(r.number(unsigned(TypeKind::Last))),uint32_t(r.number(38)),uint32_t(r.number(38))};
    type_sql(type);return type;
}
void validate_field(const ColumnField &field) {
    validate_schema({field});require(field.name.size()<=16384,"compile field name budget");
}
ColumnField read_field(Reader &r) {
    ColumnField field;field.id=r.number();field.name=r.text();field.type=read_type(r);field.nullable=r.number(1);
    validate_field(field);return field;
}
void write_field(std::ostream &out,const ColumnField &field) {
    out<<field.id<<' '<<std::quoted(field.name)<<' '<<unsigned(field.type.kind)<<' '<<field.type.precision<<' '<<field.type.scale<<' '<<field.nullable;
}
Expression column(const ColumnField &field) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,0,field.id,{},field.name,0,{}});
}
// The copy is a type/shape witness, never an executable choice or mutated owned
// graph. Raw operators retain metadata until master's mandatory lowering.
LocalPlan graph_witness(const BoundPlan &p) {
    const auto &g=*p.graph;
    require(!g.operators.nodes.empty() && g.operators.nodes.size()<=10000 && g.operators.inputs.size()<=10000 && !g.operators.outputs.empty() && g.operators.outputs.size()<=10000,"compile graph dimensions");
    auto witness=g.operators;
    const uint64_t metadata=g.shared_scopes.size()+g.slices.size()+g.aggregate_demands.size()+g.aggregate_passthroughs.size()+g.project_sets.size()+g.aggregate_filters.size()+g.empty_aggregates.size()+g.blocking_demands.size();
    require(metadata<=10000,"compile metadata budget");
    require(p.format_version==7 || metadata==0,"compile metadata requires v7");
    if(p.format_version!=7)return witness;
    std::map<uint32_t,size_t> positions;uint64_t next_node=1;
    for(size_t i=0;i<witness.nodes.size();++i){
        require(positions.emplace(witness.nodes[i].id,i).second,"duplicate node");
        next_node=std::max(next_node,uint64_t(witness.nodes[i].id)+1);
    }
    auto at=[&](uint32_t id)->LocalPlanNode&{require(positions.count(id),"compile metadata owner/input missing");return witness.nodes[positions.at(id)];};
    auto unary_input=[&](const LocalPlanNode &node)->const Schema&{require(node.children.size()==1,"compile metadata unary owner");return at(node.children[0]).schema;};
    std::set<uint32_t> scoped_roots,subqueries;
    for(const auto &q:g.subqueries)subqueries.insert(q.id);
    for(const auto &scope:g.shared_scopes){
        require(scope.scope && subqueries.count(scope.scope) && scoped_roots.insert(scope.root).second &&
            std::find(g.shared_roots.begin(),g.shared_roots.end(),scope.root)!=g.shared_roots.end(),"shared scope owner/identity");
    }
    std::set<uint32_t> slices;
    for(const auto &slice:g.slices){
        auto &owner=at(slice.node);const auto &input=unary_input(owner);
        require(slices.insert(slice.node).second && owner.kind==LocalNodeKind::Limit,"slice owner/identity");
        require(slice.limit || slice.offset || slice.with_ties,"empty slice metadata");
        require(!owner.limit && !owner.offset,"slice has duplicate fixed bounds");
        for(const auto *bound:{&slice.limit,&slice.offset})if(*bound){
            validate_local_expression(**bound,{&input});const auto type=(**bound)->type;
            require(type==DataType{TypeKind::BigInt} || type==DataType{TypeKind::Integer} || type==DataType{TypeKind::SmallInt},"slice bound type");
        }
    }
    uint64_t transition_budget=0;
    std::set<uint32_t> blocking;
    for(const auto &demand:g.blocking_demands){
        const auto &owner=at(demand.node);
        require(blocking.insert(demand.node).second && (owner.kind==LocalNodeKind::Aggregate || owner.kind==LocalNodeKind::GroupingSets || owner.kind==LocalNodeKind::Sort || owner.kind==LocalNodeKind::PartitionSort || owner.kind==LocalNodeKind::Project),"blocking demand owner/identity");
    }
    std::set<uint32_t> demands;
    for(const auto &demand:g.aggregate_demands){
        const auto &owner=at(demand.node);
        require(demands.insert(demand.node).second && (owner.kind==LocalNodeKind::Aggregate || owner.kind==LocalNodeKind::GroupingSets) && demand.transitions.size()==owner.aggregates.size() && demand.transitions.size()<=10000,"aggregate demand owner/dimensions");
        transition_budget+=demand.transitions.size();require(transition_budget<=100000,"aggregate transition entry budget");
        for(auto transition:demand.transitions)require(transition<=10000,"aggregate transition identity budget");
    }
    std::set<std::pair<uint32_t,uint32_t>> passthroughs;
    std::map<uint32_t,bool> passthrough_modes;
    for(const auto &value:g.aggregate_passthroughs){
        auto &owner=at(value.node);const auto &input=unary_input(owner);
        require(owner.kind==LocalNodeKind::Aggregate && passthroughs.emplace(value.node,value.field.id).second,"aggregate passthrough owner/identity");
        const auto mode=passthrough_modes.emplace(value.node,value.global);
        require(mode.second || mode.first->second==value.global,"aggregate passthrough mode disagreement");
        validate_field(value.field);validate_local_expression(value.expression,{&input});
        require(owner.expressions.size()<owner.schema.size() && owner.schema[owner.expressions.size()]==value.field && value.field.type==value.expression->type && (value.field.nullable || !value.expression->nullable),"aggregate passthrough field contract");
        owner.expressions.push_back(value.expression);
    }
    std::set<std::pair<uint32_t,uint32_t>> filters;
    for(const auto &filter:g.aggregate_filters){
        const auto &owner=at(filter.node);const auto &input=unary_input(owner);
        require((owner.kind==LocalNodeKind::Aggregate || owner.kind==LocalNodeKind::GroupingSets) && filter.index<owner.aggregates.size() && filters.emplace(filter.node,filter.index).second,"aggregate FILTER owner/identity");
        validate_local_expression(filter.predicate,{&input});require(filter.predicate->type==DataType{TypeKind::Boolean},"aggregate FILTER predicate type");
    }
    std::set<uint32_t> empty;
    for(const auto &value:g.empty_aggregates){
        auto &owner=at(value.node);
        require(empty.insert(value.node).second && owner.kind==LocalNodeKind::Aggregate && owner.aggregates.empty() && owner.expressions.empty() && owner.schema==Schema{value.field} && value.field.type==DataType{} && !value.field.nullable,"empty aggregate cardinality contract");
        owner.aggregates.push_back({LocalAggregateKind::CountStar,{}});
    }
    std::set<uint32_t> projects;
    for(const auto &set:g.project_sets){
        const auto &owner=at(set.node);const auto &input=unary_input(owner);
        require(projects.insert(set.node).second && owner.kind==LocalNodeKind::Project && !owner.predicate && witness.version>=63,"ProjectSet owner/identity");
        validate_field(set.output_field);
        require(!set.output_field.nullable && (set.output_field.type==DataType{TypeKind::Integer} || set.output_field.type==DataType{TypeKind::BigInt}),"ProjectSet output type");
        require(std::none_of(input.begin(),input.end(),[&](const auto &field){return field.id==set.output_field.id;}),"ProjectSet field collision");
        for(const auto &expression:{set.start,set.end,set.step}){
            validate_local_expression(expression,{&input});require(expression->type==set.output_field.type,"ProjectSet argument type");
        }
        size_t markers=0;
        std::function<void(const Expression &,unsigned)> visit=[&](const Expression &e,unsigned depth){
            require(e && depth<64,"ProjectSet expression dimensions");
            if(e->kind==ExpressionKind::Scalar && e->name=="__cspark_bound_series_value"){
                require(e->children.size()==2 && e->children[0] && e->children[1] && e->children[0]->kind==ExpressionKind::Null && e->children[0]->type==set.output_field.type && e->children[1]->kind==ExpressionKind::Integer && e->children[1]->integer==set.output_field.id && e->type==set.output_field.type && !e->nullable,"ProjectSet marker binding");++markers;
            }
            for(const auto &child:e->children)visit(child,depth+1);
        };
        for(const auto &e:owner.expressions)visit(e,0);
        require(markers==1,"ProjectSet generator marker count");
    }
    const auto raw_count=witness.nodes.size();
    for(size_t i=0;i<raw_count;++i){
        auto &node=witness.nodes[i];
        if(node.kind==LocalNodeKind::IntegerSeries){
            require(node.expressions.size()==3 && !node.schema.empty(),"raw IntegerSeries dimensions");
            for(auto &e:node.expressions){
                validate_local_expression(e,{});require(e->type==node.schema[0].type,"raw IntegerSeries bound type");
                // Do not evaluate fallible constants, negative/NULL bounds or
                // zero step during structural validation.
                e=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer,e->type,false,0,0,{},"",0,{}});
            }
        }
        if(node.kind!=LocalNodeKind::WindowAggregate || !node.aggregates.empty() || !node.window_offsets.empty() || !node.window_values.empty() || node.window_rankings.empty())continue;
        const auto &input=unary_input(node);
        require(node.schema.size()==input.size()+node.window_rankings.size() && std::equal(input.begin(),input.end(),node.schema.begin()),"raw ranking output dimensions");
        require(!node.input_port && !node.limit && !node.offset && node.grouping_sets.empty() && node.grouping_functions.empty() && !node.mark_true_only,"raw ranking unrelated metadata");
        for(size_t rank=0;rank<node.window_rankings.size();++rank){
            const auto &field=node.schema[input.size()+rank];
            require(is_ranking_node(node.window_rankings[rank]) && field.type==ranking_type(node.window_rankings[rank]) && !field.nullable,"raw ranking field contract");
        }
        require(!node.frame_initialization_only || (witness.version>=65 && bool(node.rows_frame)!=bool(node.range_frame)),"raw ranking frame initialization contract");
        auto window=node;require(next_node<=UINT32_MAX,"ranking witness node budget");window.id=uint32_t(next_node++);
        uint64_t field_id=1;for(const auto &field:node.schema)field_id=std::max(field_id,uint64_t(field.id)+1);
        require(field_id<=UINT32_MAX,"ranking witness field budget");
        auto field_name="__ranking_shape_count_"+std::to_string(field_id);
        while(std::any_of(node.schema.begin(),node.schema.end(),[&](const auto &field){return field.name==field_name;}))field_name+="_";
        window.schema.insert(window.schema.begin()+input.size(),{uint32_t(field_id),field_name,{},false});
        window.aggregates.push_back({LocalAggregateKind::CountStar,{}});window.frame_initialization_only=false;
        if(window.rows_frame)window.kind=LocalNodeKind::WindowRows;
        else if(window.range_frame)window.kind=LocalNodeKind::WindowRange;
        LocalPlanNode project;project.id=node.id;project.kind=LocalNodeKind::Project;project.children={window.id};project.schema=node.schema;
        for(const auto &field:node.schema)project.expressions.push_back(column(field));
        node=std::move(project);witness.nodes.push_back(std::move(window));
    }
    return witness;
}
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
    require((p.format_version==4 || p.format_version==5 || p.format_version==6 || p.format_version==7) && p.semantic_version==1 && p.graph && !p.relational && p.source_name.empty() &&
        p.source_schema.empty() && !p.snapshot && p.nodes.empty(),"version/legacy fields");
    const auto &g=*p.graph;validate_local_plan(graph_witness(p));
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
    require(g.uniques.empty() || p.format_version==7,"Unique semantics require v7");
    require(g.uniques.size()<=10000,"Unique budget");
    std::set<uint32_t> unique_nodes;
    for(const auto &u:g.uniques){
        require(unique_nodes.insert(u.node).second && !u.keys.empty() && u.keys.size()<=10000 && u.order.size()<=10000,"Unique identity/dimensions");
        auto n=std::find_if(g.operators.nodes.begin(),g.operators.nodes.end(),[&](const auto &n){return n.id==u.node;});
        require(n!=g.operators.nodes.end() && n->kind==LocalNodeKind::Project && n->children.size()==1 && !n->predicate,"Unique owner");
        auto input=std::find_if(g.operators.nodes.begin(),g.operators.nodes.end(),[&](const auto &v){return v.id==n->children[0];});
        require(input!=g.operators.nodes.end(),"Unique input");
        auto field=[&](uint32_t id){return std::any_of(input->schema.begin(),input->schema.end(),[&](const auto &f){return f.id==id;});};
        for(auto id:u.keys)require(field(id),"Unique key field");
        for(const auto &key:u.order)require(field(key.field),"Unique order field");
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
    if(p.format_version>=6) {
        out<<"subqueries "<<p.graph->subqueries.size()<<'\n';
        for(const auto &q:p.graph->subqueries){out<<"subquery "<<q.id<<' '<<q.root; if(p.format_version==7)out<<' '<<unsigned(q.kind);out<<' '<<q.parameters.size();for(auto t:q.parameters)out<<' '<<unsigned(t.kind)<<' '<<t.precision<<' '<<t.scale;out<<'\n';}
    }
    if(p.format_version==7){
        out<<"uniques "<<p.graph->uniques.size()<<'\n';
        for(const auto &u:p.graph->uniques){out<<"unique "<<u.node<<' '<<u.keys.size();for(auto id:u.keys)out<<' '<<id;
            out<<' '<<u.order.size();for(const auto &k:u.order)out<<' '<<k.field<<' '<<k.descending<<' '<<k.nulls_first;out<<'\n';}
        const auto &g=*p.graph;
        out<<"shared_scopes "<<g.shared_scopes.size()<<'\n';
        for(const auto &v:g.shared_scopes)out<<"shared_scope "<<v.root<<' '<<v.scope<<'\n';
        out<<"slices "<<g.slices.size()<<'\n';
        for(const auto &v:g.slices){out<<"slice "<<v.node<<' '<<v.with_ties<<' '<<bool(v.limit)<<' '<<bool(v.offset);
            if(v.limit)out<<' '<<std::quoted(encode_plan_expression(*v.limit));
            if(v.offset)out<<' '<<std::quoted(encode_plan_expression(*v.offset));out<<'\n';}
        out<<"aggregate_demands "<<g.aggregate_demands.size()<<'\n';
        for(const auto &v:g.aggregate_demands){out<<"aggregate_demand "<<v.node<<' '<<v.transitions.size();for(auto t:v.transitions)out<<' '<<t;out<<'\n';}
        out<<"aggregate_passthroughs "<<g.aggregate_passthroughs.size()<<'\n';
        for(const auto &v:g.aggregate_passthroughs){out<<"aggregate_passthrough "<<v.node<<' '<<v.global<<' ';write_field(out,v.field);out<<' '<<std::quoted(encode_plan_expression(v.expression))<<'\n';}
        out<<"project_sets "<<g.project_sets.size()<<'\n';
        for(const auto &v:g.project_sets){out<<"project_set "<<v.node<<' ';write_field(out,v.output_field);
            for(const auto &e:{v.start,v.end,v.step})out<<' '<<std::quoted(encode_plan_expression(e));out<<'\n';}
        out<<"aggregate_filters "<<g.aggregate_filters.size()<<'\n';
        for(const auto &v:g.aggregate_filters)out<<"aggregate_filter "<<v.node<<' '<<v.index<<' '<<std::quoted(encode_plan_expression(v.predicate))<<'\n';
        out<<"blocking_demands "<<g.blocking_demands.size()<<'\n';
        for(const auto &v:g.blocking_demands)out<<"blocking_demand "<<v.node<<' '<<v.complete<<'\n';
        out<<"empty_aggregates "<<g.empty_aggregates.size()<<'\n';
        for(const auto &v:g.empty_aggregates){out<<"empty_aggregate "<<v.node<<' ';write_field(out,v.field);out<<'\n';}
    }
    out<<"operators "<<std::quoted(p.format_version==7?encode_compile_local_plan(p.graph->operators):encode_local_plan(p.graph->operators))<<"\nend\n";auto wire=out.str();require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"wire size/NUL");return wire;
}
BoundPlan decode_graph_bound_plan(const std::string &wire) {
    require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"wire size/NUL");
    Reader r(wire);r.tag("CSPARK_BOUND_PLAN");auto version=r.number();require(version==4 || version==5 || version==6 || version==7,"version");r.tag("semantics");require(r.number()==1,"semantics");
    BoundPlan p;p.format_version=version;p.graph=BoundOperatorGraph{};r.tag("relations");auto count=r.number(128);
    for(uint32_t i=0;i<count;++i) {
        r.tag("relation");BoundRelation source;source.id=r.number();source.table=r.text();source.alias=r.text();r.tag("snapshot");
        if(r.number(1)){SourceSnapshot s;s.table_id=r.text();s.catalog_revision=r.number(INT64_MAX);s.metadata_uri=r.text();s.snapshot_id=r.number(INT64_MAX);source.definition.snapshot=s;}
        r.tag("schema");auto fields=r.number(10000);source.definition.schema.clear();
        for(uint32_t j=0;j<fields;++j){r.tag("field");ColumnField f;f.id=r.number();f.name=r.text();f.type={static_cast<TypeKind>(r.number(unsigned(TypeKind::Last))),uint32_t(r.number(38)),uint32_t(r.number(38))};f.nullable=r.number(1);source.definition.schema.push_back(f);}
        p.graph->sources.push_back(std::move(source));
    }
    if(version>=5){r.tag("shared_roots");auto roots=r.number(10000);for(uint32_t i=0;i<roots;++i)p.graph->shared_roots.push_back(r.number());}
    if(version>=6){r.tag("subqueries");auto count=r.number(128);for(uint32_t i=0;i<count;++i){r.tag("subquery");BoundScalarSubquery q;q.id=r.number(10000);q.root=r.number();if(version==7)q.kind=static_cast<BoundSubqueryKind>(r.number(4));auto n=r.number(32);for(uint32_t j=0;j<n;++j)q.parameters.push_back({static_cast<TypeKind>(r.number(unsigned(TypeKind::Last))),uint32_t(r.number(38)),uint32_t(r.number(38))});p.graph->subqueries.push_back(std::move(q));}}
    if(version==7){r.tag("uniques");auto count=r.number(10000);for(uint32_t i=0;i<count;++i){
        r.tag("unique");BoundUnique u;u.node=r.number();auto keys=r.number(10000);for(uint32_t j=0;j<keys;++j)u.keys.push_back(r.number());
        auto orders=r.number(10000);for(uint32_t j=0;j<orders;++j)u.order.push_back({uint32_t(r.number()),bool(r.number(1)),bool(r.number(1))});p.graph->uniques.push_back(std::move(u));}}
    if(version==7){
        auto &g=*p.graph;
        r.tag("shared_scopes");auto scopes=r.count();
        for(uint32_t i=0;i<scopes;++i){r.tag("shared_scope");BoundSharedScope v;v.root=r.number();v.scope=r.number(10000);g.shared_scopes.push_back(v);}
        r.tag("slices");auto slices=r.count();
        for(uint32_t i=0;i<slices;++i){r.tag("slice");BoundSlice v;v.node=r.number();v.with_ties=r.number(1);const auto limit=r.number(1),offset=r.number(1);
            if(limit)v.limit=decode_plan_expression(r.text());if(offset)v.offset=decode_plan_expression(r.text());g.slices.push_back(std::move(v));}
        r.tag("aggregate_demands");auto demands=r.count();
        for(uint32_t i=0;i<demands;++i){r.tag("aggregate_demand");BoundAggregateDemand v;v.node=r.number();auto transitions=r.count();
            for(uint32_t j=0;j<transitions;++j)v.transitions.push_back(r.number(10000));g.aggregate_demands.push_back(std::move(v));}
        r.tag("aggregate_passthroughs");auto passthroughs=r.count();
        for(uint32_t i=0;i<passthroughs;++i){r.tag("aggregate_passthrough");BoundAggregatePassthrough v;v.node=r.number();v.global=r.number(1);v.field=read_field(r);v.expression=decode_plan_expression(r.text());g.aggregate_passthroughs.push_back(std::move(v));}
        r.tag("project_sets");auto sets=r.count();
        for(uint32_t i=0;i<sets;++i){r.tag("project_set");BoundProjectSet v;v.node=r.number();v.output_field=read_field(r);v.start=decode_plan_expression(r.text());v.end=decode_plan_expression(r.text());v.step=decode_plan_expression(r.text());g.project_sets.push_back(std::move(v));}
        r.tag("aggregate_filters");auto filters=r.count();
        for(uint32_t i=0;i<filters;++i){r.tag("aggregate_filter");BoundAggregateFilter v;v.node=r.number();v.index=r.number(10000);v.predicate=decode_plan_expression(r.text());g.aggregate_filters.push_back(std::move(v));}
        r.tag("blocking_demands");auto blocking=r.count();
        for(uint32_t i=0;i<blocking;++i){r.tag("blocking_demand");BoundBlockingDemand v;v.node=r.number();v.complete=r.number(1);g.blocking_demands.push_back(v);}
        r.tag("empty_aggregates");auto empty=r.count();
        for(uint32_t i=0;i<empty;++i){r.tag("empty_aggregate");BoundAggregateCardinality v;v.node=r.number();v.field=read_field(r);g.empty_aggregates.push_back(std::move(v));}
    }
    r.tag("operators");p.graph->operators=version==7?decode_compile_local_plan(r.text()):decode_local_plan(r.text());r.tag("end");wire_text::finish(r.in);validate_graph_bound_plan(p);return p;
}
} // namespace cspark
