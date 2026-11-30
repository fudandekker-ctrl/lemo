#include "lemo/plan/native_scalar.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/plan/native_analysis.hpp"
#include <map>
#include <tuple>
#include "lemo/plan/native_query.hpp"
#include "source_binding_validation.hpp"
#include "lemo/common/wire_text.hpp"
#include <set>
#include <algorithm>
#include <functional>
#include <sstream>

namespace lemo {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("native query values: ")+message);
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
void calendar_tree(std::ostream &out,const CalendarOffset &v) {
    out<<"calendar_tree "<<v.operation<<' '<<v.months<<' '<<v.days<<' '<<v.micros<<' '<<v.infinity<<' '<<v.arguments.size()<<' '<<bool(v.factor)<<'\n';
    if(v.factor)expression(out,*v.factor);for(const auto &child:v.arguments)calendar_tree(out,child);
}
struct Reader {
    std::istringstream in;uint64_t entries=0;
    explicit Reader(const std::string &text):in(text){}
    std::string token(){std::string s;require(bool(in>>s),"truncated payload");return s;}
    void tag(const char *expected){require(token()==expected,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    uint32_t count(){auto n=number(10000);entries+=n;require(entries<=100000,"entry limit");return n;}
    std::string text(){auto result=wire_text::quoted(in);require(result.size()<=16384,"string limit");return result;}
    DataType type(){DataType result{static_cast<TypeKind>(number(unsigned(TypeKind::Last))),number(38),number(38)};type_sql(result);return result;}
    Schema schema(){
        tag("schema");auto n=count();Schema result;
        for(uint32_t i=0;i<n;++i){tag("field");auto id=number();auto name=text();auto t=type();bool nullable=number(1);result.push_back({id,name,t,nullable});}
        if(!result.empty())validate_schema(result);return result;
    }
    Expression expression(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"expression limit");tag("expression");
        auto kind=static_cast<ExpressionKind>(number(unsigned(ExpressionKind::Last)));auto t=type();bool nullable=number(1);
        auto relation=number(),column=number();auto qualifier=text(),name=text();auto value=token();int64_t integer=0;
        auto parsed=std::from_chars(value.data(),value.data()+value.size(),integer);
        require(parsed.ec==std::errc{} && parsed.ptr==value.data()+value.size(),"invalid integer literal");
        auto n=count();std::vector<Expression> children;
        for(uint32_t i=0;i<n;++i)children.push_back(expression(depth+1));
        return std::make_shared<const BoundExpression>(BoundExpression{kind,t,nullable,relation,column,qualifier,name,integer,std::move(children)});
    }
    int64_t signed_value(){auto text=token();int64_t value=0;auto p=std::from_chars(text.data(),text.data()+text.size(),value);require(p.ec==std::errc{} && p.ptr==text.data()+text.size(),"invalid signed value");return value;}
    int32_t int32_value(){auto v=signed_value();require(v>=INT32_MIN && v<=INT32_MAX,"calendar int32 overflow");return int32_t(v);}
    CalendarOffset calendar(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"calendar tree limits");tag("calendar_tree");CalendarOffset v;v.operation=number(6);v.months=int32_value();v.days=int32_value();v.micros=signed_value();v.infinity=int32_value();auto n=number(2);if(number(1))v.factor=expression();for(uint32_t i=0;i<n;++i)v.arguments.push_back(calendar(depth+1));return v;
    }
    NativeQueryGenerator generator(){NativeQueryGenerator g;tag("generator");g.type=type();g.ordinality=number(1);g.start=expression();g.end=expression();g.step=expression();return g;}
    int64_t signed_bound(){return wire_text::integer(token(),INT64_MAX);}
};
// Inspect descriptor roots without evaluating or entering another block. This
// includes control expressions, which can themselves contain scalar subqueries.
void block_expressions(const NativeQueryBlock &block,const std::function<void(const Expression &)> &visit) {
    const auto generator=[&](const NativeQueryGenerator &g){visit(g.start);visit(g.end);visit(g.step);};
    std::function<void(const CalendarOffset &)> calendar=[&](const CalendarOffset &offset){if(offset.factor)visit(*offset.factor);for(const auto &child:offset.arguments)calendar(child);};
    for(const auto &input:block.inputs){for(const auto &row:input.rows)for(const auto &cell:row)visit(cell);if(input.generator)for(size_t i=0;i<input.series_size();++i)generator(input.series_at(i));if(input.sample){visit(input.sample->percentage);visit(input.sample->repeatable);}}
    for(const auto &join:block.joins)visit(join.condition);
    visit(block.filter);visit(block.having);visit(block.limit_expression);visit(block.offset_expression);
    for(const auto &group:block.groups)visit(group);for(const auto &key:block.distinct_on)visit(key);
    for(const auto &projection:block.projections)visit(projection.expression);for(const auto &order:block.order)visit(order.expression);
    for(const auto &subquery:block.subqueries)visit(subquery.test);
    for(const auto &aggregate:block.aggregates){for(const auto &arg:aggregate.arguments)visit(arg);visit(aggregate.filter);}
    for(const auto &window:block.windows){for(const auto &arg:window.arguments)visit(arg);for(const auto &key:window.partitions)visit(key);for(const auto &order:window.order)visit(order.expression);visit(window.filter);visit(window.start_expression);visit(window.end_expression);if(window.start_calendar)calendar(*window.start_calendar);if(window.end_calendar)calendar(*window.end_calendar);}
    if(block.project_set)for(size_t i=0;i<block.project_set->size();++i)generator(block.project_set->at(i));
}
void validate_slice_subqueries(const NativeQuery &query) {
    std::set<uint32_t> checked;
    for(const auto &owner:query.native_blocks) {
        std::function<void(const Expression &)> count;
        count=[&](const Expression &expression) {
            if(!expression)return;
            if(expression->kind==ExpressionKind::Scalar && expression->name=="__cspark_native_subquery") {
                const auto root=owner.subqueries.at(size_t(expression->integer-1)).query;
                if(!checked.insert(root).second)return;
                std::set<uint32_t> owned;
                std::function<void(uint32_t)> collect=[&](uint32_t id) {
                    if(!owned.insert(id).second)return;
                    const auto &block=query.native_blocks.at(id-1);
                    for(const auto &input:block.inputs)if(input.query)collect(input.query);
                    if(block.left)collect(block.left);if(block.right)collect(block.right);
                    for(const auto &subquery:block.subqueries)collect(subquery.query);
                };
                collect(root);
                for(auto id:owned) {
                    std::function<void(const Expression &)> inspect=[&](const Expression &value) {
                        if(!value)return;
                        if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_outer_ref") {
                            auto target=id;for(int64_t depth=0;depth<value->integer;++depth)target=query.native_blocks.at(target-1).parent;
                            require(owned.count(target),"native slice subquery cannot capture an external field");
                        }
                        for(const auto &child:value->children)inspect(child);
                    };
                    block_expressions(query.native_blocks.at(id-1),inspect);
                }
            }
            for(const auto &child:expression->children)count(child);
        };
        count(owner.limit_expression);count(owner.offset_expression);
    }
}
// RecursiveReference is a symbol, never a dependency edge. Validate its
// domain against the finite graph and retain PG's single-reference/position
// constraints without relaxing ordinary postorder query dependencies.
void validate_recursive_scopes(const NativeQuery &query) {
    std::set<std::pair<uint32_t,size_t>> authorized;
    std::set<std::tuple<uint32_t,uint32_t,bool>> visited;
    size_t entries=0;
    std::function<void(uint32_t,uint32_t,bool,unsigned)> visit;
    visit=[&](uint32_t id,uint32_t active,bool allow,unsigned depth) {
        require(depth<128 && ++entries<=100000,"native recursive scope budget");
        if(!visited.emplace(id,active,allow).second)return;
        const auto &block=query.native_blocks.at(id-1);
        if(block.recursive) {
            // A nested loop is a different symbolic domain; it cannot bind an
            // outer loop's working table or admit its own symbol in the anchor.
            visit(block.left,id,false,depth+1);visit(block.right,id,true,depth+1);return;
        }
        const bool row_scope=allow && !block.aggregation;
        std::vector<bool> permitted(block.inputs.size(),row_scope);
        std::function<void(uint32_t,bool)> join;
        join=[&](uint32_t node,bool eligible) {
            const auto &value=block.joins.at(node-1);
            if(value.source){permitted.at(value.source-1)=eligible;return;}
            join(value.left,eligible && value.kind!=NativeJoinKind::Right && value.kind!=NativeJoinKind::Full);
            join(value.right,eligible && value.kind!=NativeJoinKind::Left && value.kind!=NativeJoinKind::Full);
        };
        if(block.join_root)join(block.join_root,row_scope);
        for(size_t position=0;position<block.inputs.size();++position) {
            const auto &input=block.inputs[position];
            if(input.kind==NativeQueryInputKind::RecursiveReference) {
                require(input.loop && input.loop<=query.native_blocks.size() && active==input.loop && permitted[position],"native recursive reference escapes its owner or legal position");
                const auto &owner=query.native_blocks[input.loop-1];
                require(owner.recursive && input.schema.size()==owner.output_schema.size(),"native recursive reference owner/width");
                for(size_t column=0;column<input.schema.size();++column)
                    require(input.schema[column].type==owner.output_schema[column].type && input.schema[column].nullable,"native recursive reference schema");
                authorized.emplace(id,position);
            } else if(input.query)visit(input.query,active,permitted[position],depth+1);
        }
        if(block.left) {
            const bool left=row_scope && block.kind!=NativeQueryKind::IntersectAll && block.kind!=NativeQueryKind::ExceptAll;
            const bool right=left && block.kind!=NativeQueryKind::ExceptDistinct;
            visit(block.left,active,left,depth+1);visit(block.right,active,right,depth+1);
        }
        for(const auto &subquery:block.subqueries)visit(subquery.query,active,false,depth+1);
    };
    for(size_t position=0;position<query.native_blocks.size();++position)if(query.native_blocks[position].recursive) {
        const auto &owner=query.native_blocks[position];const auto loop=uint32_t(position+1);
        std::map<uint32_t,unsigned> counts;
        std::function<unsigned(uint32_t)> references=[&](uint32_t id)->unsigned {
            const auto cached=counts.find(id);if(cached!=counts.end())return cached->second;
            const auto &block=query.native_blocks.at(id-1);unsigned count=0;
            const auto add=[&](unsigned value){count=std::min(2u,count+value);};
            for(const auto &input:block.inputs){if(input.loop==loop)add(1);if(input.query)add(references(input.query));}
            if(block.left)add(references(block.left));if(block.right)add(references(block.right));
            for(const auto &subquery:block.subqueries)add(references(subquery.query));
            counts.emplace(id,count);return count;
        };
        require(references(owner.left)==0 && references(owner.right)==1,"native recursive UNION requires one term reference and none in its anchor");
        visit(loop,0,true,0);
    }
    visit(query.native_root,0,true,0);
    for(size_t block=0;block<query.native_blocks.size();++block)
        for(size_t input=0;input<query.native_blocks[block].inputs.size();++input)
            if(query.native_blocks[block].inputs[input].kind==NativeQueryInputKind::RecursiveReference)
                require(authorized.count({uint32_t(block+1),input}),"native recursive reference has no owner domain");
}
// v24 carries the permission to capture a current-owner FROM prefix. Lexical
// parent IDs alone do not grant access to siblings, self, or future inputs.
void validate_lateral_scopes(const NativeQuery &query) {
    for(size_t owner_index=0;owner_index<query.native_blocks.size();++owner_index) {
        const auto &owner=query.native_blocks[owner_index];
        std::vector<std::set<uint32_t>> sources(owner.joins.size()+1);
        for(size_t i=0;i<owner.joins.size();++i) {
            const auto &join=owner.joins[i];
            if(join.source)sources[i+1].insert(join.source);
            else {sources[i+1]=sources[join.left];sources[i+1].insert(sources[join.right].begin(),sources[join.right].end());}
        }
        std::map<uint32_t,std::set<uint32_t>> prefixes;
        std::function<void(uint32_t,std::set<uint32_t>)> assign;
        assign=[&](uint32_t index,std::set<uint32_t> prefix) {
            const auto &join=owner.joins.at(index-1);
            if(join.source) {prefixes[join.source]=std::move(prefix);return;}
            assign(join.left,prefix);
            if(join.kind==NativeJoinKind::Inner || join.kind==NativeJoinKind::Left)
                prefix.insert(sources[join.left].begin(),sources[join.left].end());
            assign(join.right,std::move(prefix));
        };
        if(owner.join_root)assign(owner.join_root,{});
        // Shared child graphs are scanned once per lexical owner, rather
        // than expanded again for every occurrence of a derived input.
        std::map<uint32_t,std::set<uint32_t>> captures;
        std::set<uint32_t> visited;
        std::function<void(uint32_t)> visit;
        visit=[&](uint32_t id) {
            if(!visited.insert(id).second)return;
            const auto &block=query.native_blocks.at(id-1);
            auto &dependencies=captures[id];
            const auto descend=[&](uint32_t child) {
                visit(child);const auto &captured=captures.at(child);
                dependencies.insert(captured.begin(),captured.end());
            };
            std::function<void(const Expression &)> inspect;
            inspect=[&](const Expression &expression) {
                if(!expression)return;
                if(expression->kind==ExpressionKind::Scalar && expression->name=="__cspark_native_outer_ref") {
                    auto ancestor=id;
                    for(int64_t depth=0;depth<expression->integer;++depth)ancestor=query.native_blocks.at(ancestor-1).parent;
                    if(ancestor==owner_index+1)dependencies.insert(expression->children[0]->relation_id);
                }
                for(const auto &child:expression->children)inspect(child);
            };
            const auto generator=[&](const NativeQueryGenerator &g){inspect(g.start);inspect(g.end);inspect(g.step);};
            std::function<void(const CalendarOffset &)> calendar=[&](const CalendarOffset &offset) {
                if(offset.factor)inspect(*offset.factor);for(const auto &child:offset.arguments)calendar(child);
            };
            for(const auto &source:block.inputs) {
                if(source.query)descend(source.query);
                for(const auto &row:source.rows)for(const auto &cell:row)inspect(cell);
                if(source.generator)for(size_t i=0;i<source.series_size();++i)generator(source.series_at(i));
            }
            if(block.left)descend(block.left);if(block.right)descend(block.right);
            for(const auto &subquery:block.subqueries){inspect(subquery.test);descend(subquery.query);}
            for(const auto &join:block.joins)inspect(join.condition);
            inspect(block.filter);inspect(block.having);inspect(block.limit_expression);inspect(block.offset_expression);
            for(const auto &group:block.groups)inspect(group);
            for(const auto &key:block.distinct_on)inspect(key);
            for(const auto &projection:block.projections)inspect(projection.expression);
            for(const auto &order:block.order)inspect(order.expression);
            for(const auto &aggregate:block.aggregates){for(const auto &arg:aggregate.arguments)inspect(arg);inspect(aggregate.filter);}
            for(const auto &window:block.windows) {
                for(const auto &arg:window.arguments)inspect(arg);for(const auto &key:window.partitions)inspect(key);
                for(const auto &order:window.order)inspect(order.expression);inspect(window.filter);
                inspect(window.start_expression);inspect(window.end_expression);
                if(window.start_calendar)calendar(*window.start_calendar);if(window.end_calendar)calendar(*window.end_calendar);
            }
            if(block.project_set)for(size_t i=0;i<block.project_set->size();++i)generator(block.project_set->at(i));
        };
        for(size_t position=0;position<owner.inputs.size();++position) {
            const auto &input=owner.inputs[position];
            if(input.lateral && input.kind==NativeQueryInputKind::IntegerSeries) {
                std::function<void(const Expression &)> check_prefix=[&](const Expression &value) {
                    if(value->kind==ExpressionKind::Column)require(prefixes[uint32_t(position+1)].count(value->relation_id),
                        "native ordinal LATERAL reference escapes its legal left prefix");
                    for(const auto &child:value->children)check_prefix(child);
                };
                for(size_t i=0;i<input.series_size();++i){const auto &g=input.series_at(i);for(const auto &argument:{g.start,g.end,g.step})check_prefix(argument);}
            }
            if(!input.query)continue;
            visit(input.query);
            for(auto source:captures.at(input.query))require(input.lateral && prefixes[uint32_t(position+1)].count(source),
                "native LATERAL reference escapes its legal left prefix");
        }
    }
}
}
bool native_generator_has_row_arguments(const NativeQueryGenerator &generator) {
    size_t entries=0;
    std::function<bool(const Expression &,unsigned)> visit=[&](const Expression &value,unsigned depth) {
        require(value && depth<64 && ++entries<=100000,"native generator version selection limits");
        if(value->kind==ExpressionKind::Column || (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_outer_ref"))return true;
        for(const auto &child:value->children)if(visit(child,depth+1))return true;
        return false;
    };
    return visit(generator.start,0) || visit(generator.end,0) || visit(generator.step,0);
}
void validate_native_composition(const NativeQuery &p) {
    require((p.native_query_version>=9 && p.native_query_version<=31) && p.relational,"native composition envelope");
    require(!p.native_analysis_only || p.native_query_version>=18,"native analysis requires v18 through v31");
    require(!p.native_blocks.empty() && p.native_blocks.size()<=128 && p.native_root==p.native_blocks.size(),"native block dimensions");
    require((p.native_query_version>=18 || !p.relational->relations.empty()) && p.relational->relations.size()<=128,"native global source dimensions");
    require(!p.native_blocks.back().parent,"native root lexical parent");
    std::set<uint32_t> base_ids;
    for(const auto &source:p.relational->relations) {
        require(source.id && source.id<=128 && base_ids.insert(source.id).second && !source.table.empty(),"native global source identity");
        require(source.definition.files.empty() && source.definition.object_uris.empty() && !source.definition.empty_source && !source.definition.statistics && source.definition.file_statistics.empty() && source.definition.file_row_groups.empty(),"physical source on composition");
        bound_validation_detail::validate_source_descriptor(source.table, source.definition.schema, source.definition.snapshot);
    }
    size_t entries=0;bool has_windows=false,extended_windows=false,extended_sets=false,has_aggregates=false,has_grouping=false,new_windows=false,count_compat=false,typed_range=false,has_values=false,has_generators=false,has_slice_expressions=false;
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
        if(!b.output_schema.empty())validate_schema(b.output_schema);require(b.output_schema.size()<=10000,"native block width");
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
        require(!b.project_set || (p.native_query_version>=22 && b.kind==NativeQueryKind::Select && !b.project_set->generator.ordinality && b.project_set->size()<=32 && (b.project_set->additional_generators.empty() || p.native_query_version>=30) && unsigned(b.project_set->phase)<=3),"native ProjectSet context/version");
        require(!b.recursive || (p.native_query_version>=26 &&
            (b.kind==NativeQueryKind::UnionAll || b.kind==NativeQueryKind::UnionDistinct) &&
            !b.has_slice && b.order.empty() && !b.output_schema.empty()),"native recursive UNION owner shape/version");
        const bool expression_slice=bool(b.limit_expression) || bool(b.offset_expression);
        has_slice_expressions=has_slice_expressions || expression_slice;
        require(!expression_slice || (p.native_query_version>=25 && !b.with_ties),"native expression slice requires v25 without WITH TIES");
        require((!b.limit_expression || !b.limit) && (!b.offset_expression || !b.offset),"native slice has two count authorities");
        require(b.has_slice || (!b.limit && !b.offset && !expression_slice),"native block slice context");
        require(b.offset<=INT64_MAX && (!b.limit || *b.limit<=INT64_MAX),"native block slice bounds");
        std::vector<Schema> inputs;
        if(b.kind==NativeQueryKind::Select) {
            require(!b.left && !b.right && b.projections.size()==b.output_schema.size(),"native SELECT block shape");
            require(b.aggregation || (b.groups.empty() && !b.having),"native block aggregate context");
            for(const auto &input:b.inputs) {
                require(unsigned(input.kind)<=3,"native input kind");
                require(!input.sample || (p.native_query_version>=27 && input.source && !input.query && input.kind==NativeQueryInputKind::Existing && !input.lateral && input.sample->percentage),"native BERNOULLI base input/version");
                const bool recursive=input.kind==NativeQueryInputKind::RecursiveReference;
                require(recursive==bool(input.loop) && (!recursive || (p.native_query_version>=26 && !input.source && !input.query && !input.lateral)),"native recursive input identity/version");
                const bool ordinal_lateral=input.lateral && input.kind==NativeQueryInputKind::IntegerSeries;
                require(!ordinal_lateral || (p.native_query_version>=29 && input.generator && input.generator->ordinality && !input.source && !input.query),
                    "native ordinal LATERAL requires v29 and its generator");
                require(!input.lateral || ordinal_lateral || (p.native_query_version>=24 && input.query && input.query<id && !input.source &&
                    input.kind==NativeQueryInputKind::Existing && p.native_blocks.at(input.query-1).parent==id &&
                    !p.native_blocks.at(input.query-1).materialized),
                    "native lateral input requires an admitted derived query or ordinal generator");
                const bool series=input.kind==NativeQueryInputKind::IntegerSeries;has_generators=has_generators || series;
                require(input.additional_generators.empty() || (p.native_query_version>=31 && series && input.generator && input.generator->ordinality && input.series_size()<=32),"native parallel ordinal input context/version");
                for(const auto &extra:input.additional_generators)require(!extra.ordinality,"native extra input generator cannot own an ordinal");
                require(series==bool(input.generator) && (!series || (p.native_query_version>=22 && !input.source && !input.query)),"native generator input context/version");
                const bool values=input.kind==NativeQueryInputKind::Values;
                has_values=has_values || values;
                require(!values || (p.native_query_version>=18 && !input.source && !input.query),"native VALUES input version/identity");
                require(values || series || recursive || (bool(input.source)!=bool(input.query)),"native input source/query identity");
                require(values || (input.rows.empty() && input.infer_numeric_columns.empty()),"VALUES metadata on existing input");
                require(!input.alias.empty() && input.alias.size()<=16384 && input.alias.find('\0')==std::string::npos,"native input alias");if(!input.query || !input.schema.empty())validate_schema(input.schema);
                if(values){
                    require(!input.schema.empty() && !input.rows.empty() && input.rows.size()<=10000 && input.rows.size()*input.schema.size()<=10000,"native VALUES dimensions");
                    for(const auto &row:input.rows)require(row.size()==input.schema.size(),"native VALUES row width");
                    require(p.native_analysis_only || input.infer_numeric_columns.empty(),"unknown VALUES numeric columns require analysis");
                    std::set<uint32_t> inferred;for(auto col:input.infer_numeric_columns)require(col<input.schema.size() && input.schema[col].type==DataType{TypeKind::Decimal,38,0} && inferred.insert(col).second,"native VALUES numeric hint index/type");
                } else if(series){
                    const auto &g=*input.generator;const auto count=input.series_size();
                    require(input.schema.size()==count+size_t(g.ordinality),"native generator input schema width");
                    for(size_t i=0;i<count;++i)require(input.schema[i].type==input.series_at(i).type && input.schema[i].nullable==(count>1),"native generator value type/NULL padding schema");
                    if(g.ordinality)require(input.schema[count].type==DataType{TypeKind::BigInt} && !input.schema[count].nullable,"native generator ordinality schema");
                } else if(recursive) {
                    require(!input.schema.empty(),"native recursive input width");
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
            // PG declares the frontend schema; native LP binding independently
            // derives the computational common type from actual branch outputs.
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
        bool allow_windows=false,allow_range_numeric=false,in_values=false,allow_series=false,in_slice=false;const NativeQuerySubquery *predicate_subquery=nullptr;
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
                    require(p.native_query_version>=22 && b.project_set && allow_series && !count && e->integer>0 && uint64_t(e->integer)<=b.project_set->size() && !e->relation_id && !e->column_id && e->type==b.project_set->at(size_t(e->integer-1)).type,"native ProjectSet output marker");break;
                }
                if(e->name=="__cspark_native_outer_ref") {
                    // A v24 derived query may contain correlated VALUES rows.
                    // These keep lexical parent/depth and still pass the full
                    // derived-input prefix authorization below.
                    require(!in_slice && p.native_query_version>=20 && (!in_values || p.native_query_version>=24) && count==1 && e->integer>0 && e->integer<=64 && e->children[0] && e->children[0]->kind==E::Column && e->type==e->children[0]->type && !e->relation_id && !e->column_id,"native outer reference signature");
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
                    require(!in_slice || (subquery.kind==NativeQuerySubqueryKind::Scalar && b.kind==NativeQueryKind::Select),"native slice requires a SELECT scalar subquery");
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
        const auto generator_check=[&](const NativeQueryGenerator &g,bool project_set,bool lateral=false){
            const bool row_arguments=(project_set && p.native_query_version>=28) || (lateral && p.native_query_version>=29);
            require(g.type==DataType{TypeKind::Integer} || g.type==DataType{TypeKind::BigInt},"native integer generator type");
            std::function<void(const Expression &,unsigned)> fixed=[&](const Expression &e,unsigned depth){
                require(e && depth<64,"native generator argument depth");using E=ExpressionKind;
                require(e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt || e->type.kind==TypeKind::Boolean,"native generator argument type");
                switch(e->kind){case E::Column:require(row_arguments,"native generator requires fixed arguments");break;
                case E::Integer:case E::Null:case E::BooleanLiteral:case E::Compare:case E::And:case E::Or:case E::IsNull:case E::IsNotNull:case E::Case:case E::Coalesce:break;
                case E::Cast:require(e->children.size()==1 && e->children[0] && (e->type==e->children[0]->type || (e->type.kind==TypeKind::BigInt && (e->children[0]->type.kind==TypeKind::Integer || e->children[0]->type.kind==TypeKind::SmallInt)) || (e->type.kind==TypeKind::Integer && e->children[0]->type.kind==TypeKind::SmallInt)),"native generator lossless cast");break;
                case E::Scalar:if(e->name=="__cspark_native_outer_ref"){require(row_arguments && project_set,"native ordinal generator does not admit ancestor captures");break;}require(e->name=="not" || e->name=="greatest" || e->name=="least" || e->name=="null_if" || e->name=="distinct_from","native generator fixed scalar");break;
                default:require(false,"native generator requires fixed arguments");}
                for(const auto &child:e->children)fixed(child,depth+1);
            };
            std::set<uint32_t> no_sources;for(const auto &e:{g.start,g.end,g.step}){require(e && e->type==g.type,"native generator argument signature");fixed(e,0);check(e,0,false,row_arguments?nullptr:&no_sources);}
        };
        for(const auto &input:b.inputs)if(input.generator)for(size_t i=0;i<input.series_size();++i)generator_check(input.series_at(i),false,input.lateral);
        if(b.project_set)for(size_t i=0;i<b.project_set->size();++i){require(!b.project_set->at(i).ordinality,"native target SRF cannot expose ordinality");generator_check(b.project_set->at(i),true);}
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
            const auto numeric_offset=[&](const Expression &e){if(!e)return;allow_range_numeric=true;check(e,0,false,range?&no_sources:nullptr);allow_range_numeric=false;require(e->type.kind==TypeKind::Decimal || e->type.kind==TypeKind::Double || e->type.kind==TypeKind::Float || e->type.kind==TypeKind::SmallInt || e->type.kind==TypeKind::Integer || e->type.kind==TypeKind::BigInt,"native RANGE numeric type");};
            numeric_offset(window.start_expression);numeric_offset(window.end_expression);
            std::function<void(const CalendarOffset &,unsigned)> calendar=[&](const CalendarOffset &v,unsigned depth){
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
        // Count expressions bind outside the owner's row/aggregate/window scope.
        // RHS scalar subqueries retain their own lexical graph and are checked
        // for correlation again against their actual LP/native Binder output.
        allow_series=false;allow_windows=false;in_slice=true;
        std::set<uint32_t> count_sources;
        for(const auto &count:{b.limit_expression,b.offset_expression})if(count) {
            require(count->type==DataType{TypeKind::BigInt},"native slice expression requires BIGINT");
            check(count,0,false,&count_sources);
        }
        for(const auto &input:b.inputs)if(input.sample) {
            for(const auto &control:{input.sample->percentage,input.sample->repeatable})if(control) {
                check(control,0,false,&count_sources);
                std::function<void(const Expression &)> independent=[&](const Expression &value) {
                    require(value->kind!=ExpressionKind::Column &&
                        !(value->kind==ExpressionKind::Scalar && value->name.rfind("__cspark_",0)==0 && value->name!="__cspark_native_analysis_numeric"),
                        "native sampling control cannot reference rows, subqueries or internal markers");
                    for(const auto &child:value->children)independent(child);
                };
                independent(control);
            }
        }
        in_slice=false;
        allow_windows=true;allow_series=bool(b.project_set);
        for(const auto &subquery:b.subqueries)if(subquery.test){predicate_subquery=&subquery;check(subquery.test,0,b.aggregation,nullptr);predicate_subquery=nullptr;}
        for(size_t i=0;i<b.projections.size();++i){const auto &o=b.projections[i];require(o.name==b.output_schema[i].name && o.expression && o.expression->type==b.output_schema[i].type,("native projection signature column="+std::to_string(i+1)+" expression="+(o.expression?type_sql(o.expression->type):"missing")+" output="+type_sql(b.output_schema[i].type)).c_str());check(o.expression,0,b.aggregation,nullptr);}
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
    require(p.native_query_version>=24 || (p.native_query_version==23)==std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return block.with_ties;}),"native WITH TIES version mismatch");
    const bool has_lateral=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block) {
        return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return input.lateral;});
    });
    require(p.native_query_version>=25 || (p.native_query_version==24)==has_lateral,"native lateral version mismatch");
    require(p.native_query_version>=26 || (p.native_query_version==25)==has_slice_expressions,"native expression slice version mismatch");
    const bool recursive=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return block.recursive;});
    require(p.native_query_version>=27 || (p.native_query_version==26)==recursive,"native recursive version mismatch");
    const bool sampled=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return bool(input.sample);});});
    require(p.native_query_version>=28 || (p.native_query_version==27)==sampled,"native sampling version mismatch");
    const bool row_project_set=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return block.project_set && native_generator_has_row_arguments(block.project_set->generator);});
    require(p.native_query_version>=29 || (p.native_query_version==28)==row_project_set,"native row ProjectSet version mismatch");
    const bool ordinal_lateral=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return input.lateral && input.kind==NativeQueryInputKind::IntegerSeries;});});
    require(p.native_query_version>=30 || (p.native_query_version==29)==ordinal_lateral,"native ordinal LATERAL version mismatch");
    const bool parallel=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return block.project_set && !block.project_set->additional_generators.empty();});
    require(p.native_query_version>=31 || (p.native_query_version==30)==parallel,"native parallel ProjectSet version mismatch");
    const bool parallel_ordinal=std::any_of(p.native_blocks.begin(),p.native_blocks.end(),[](const auto &block){return std::any_of(block.inputs.begin(),block.inputs.end(),[](const auto &input){return !input.additional_generators.empty();});});
    require((p.native_query_version==31)==parallel_ordinal,"native combined ordinal version mismatch");
    if(p.native_query_version>=26)validate_recursive_scopes(p);
    if(p.native_query_version>=25)validate_slice_subqueries(p);
    if(p.native_query_version>=24)validate_lateral_scopes(p);
}
std::string encode_native_composition(const NativeQuery &p) {
    validate_native_composition(p);std::ostringstream out;out<<"LEMO_NATIVE_COMPOSITION "<<(p.native_query_version - 8)<<"\nrelations "<<p.relational->relations.size()<<'\n';
    for(const auto &r:p.relational->relations){out<<"relation "<<r.id<<' '<<std::quoted(r.table)<<' '<<std::quoted(r.alias)<<"\nsnapshot "<<bool(r.definition.snapshot);if(r.definition.snapshot){const auto &s=*r.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}out<<'\n';schema(out,r.definition.schema);}
    out<<"blocks "<<p.native_blocks.size()<<' '<<p.native_root<<'\n';
    for(const auto &b:p.native_blocks){
        out<<"block "<<unsigned(b.kind)<<' '<<b.left<<' '<<b.right<<' '<<b.materialized<<' '<<b.aggregation<<' '<<b.distinct<<'\n';schema(out,b.output_schema);
        out<<"inputs "<<b.inputs.size()<<'\n';for(const auto &i:b.inputs){out<<"input "<<i.source<<' '<<i.query<<' '<<std::quoted(i.alias)<<'\n';schema(out,i.schema);
            if(p.native_query_version>=18){out<<"input_kind "<<unsigned(i.kind)<<"\nrows "<<i.rows.size()<<'\n';for(const auto &row:i.rows){out<<"row "<<row.size()<<'\n';for(const auto &e:row)expression(out,e);}out<<"infer_numeric_columns "<<i.infer_numeric_columns.size();for(auto c:i.infer_numeric_columns)out<<' '<<c;out<<'\n';}if(p.native_query_version>=22){out<<"input_generator "<<bool(i.generator)<<'\n';if(i.generator)generator_tree(out,*i.generator);}if(p.native_query_version>=24)out<<"input_lateral "<<i.lateral<<'\n';if(p.native_query_version>=26)out<<"input_loop "<<i.loop<<'\n';if(p.native_query_version>=27){out<<"input_sample "<<bool(i.sample)<<'\n';if(i.sample){out<<"sample_method 1\n";expression(out,i.sample->percentage);out<<"sample_repeatable "<<bool(i.sample->repeatable)<<'\n';if(i.sample->repeatable)expression(out,i.sample->repeatable);}}if(p.native_query_version>=31){out<<"input_additional_generators "<<i.additional_generators.size()<<'\n';for(const auto &g:i.additional_generators)generator_tree(out,g);}}
        out<<"joins "<<b.joins.size()<<' '<<b.join_root<<'\n';for(const auto &n:b.joins){out<<"join "<<n.source<<' '<<n.left<<' '<<n.right<<' '<<unsigned(n.kind)<<' '<<bool(n.condition)<<'\n';if(n.condition)expression(out,n.condition);}
        out<<"filter "<<bool(b.filter)<<'\n';if(b.filter)expression(out,b.filter);
        out<<"groups "<<b.groups.size()<<'\n';for(const auto &e:b.groups)expression(out,e);
        out<<"having "<<bool(b.having)<<'\n';if(b.having)expression(out,b.having);
        out<<"orders "<<b.order.size()<<'\n';for(const auto &o:b.order){out<<"order "<<o.descending<<' '<<o.nulls_first<<'\n';expression(out,o.expression);}
        out<<"slice "<<b.has_slice<<' '<<bool(b.limit)<<' '<<b.limit.value_or(0)<<' '<<b.offset<<'\n';
        if(p.native_query_version>=25)for(const auto &count:{b.limit_expression,b.offset_expression}) {
            out<<"slice_expression "<<bool(count)<<'\n';if(count)expression(out,count);
        }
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
        if(p.native_query_version>=30){out<<"additional_generators "<<(b.project_set?b.project_set->additional_generators.size():0)<<'\n';if(b.project_set)for(const auto &g:b.project_set->additional_generators)generator_tree(out,g);}
        if(p.native_query_version>=23)out<<"with_ties "<<b.with_ties<<'\n';
        if(p.native_query_version>=26)out<<"recursive "<<b.recursive<<'\n';
        out<<"projections "<<b.projections.size()<<'\n';for(const auto &o:b.projections){out<<"projection "<<std::quoted(o.name)<<'\n';expression(out,o.expression);}
    }out<<"end\n";auto wire=out.str();require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");return wire;
}
NativeQuery decode_native_composition(const std::string &wire,bool analysis_only) {
    require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");Reader r(wire);NativeQuery p;p.native_query_version=9;p.relational=LogicalPlan{};p.native_analysis_only=analysis_only;
    r.tag("LEMO_NATIVE_COMPOSITION");const auto version=r.number(23);require(version>=1 && version<=23,"native composition version");p.native_query_version=version + 8;r.tag("relations");auto count=r.number(128);
    for(uint32_t i=0;i<count;++i){r.tag("relation");BoundRelation s;s.id=r.number(128);s.table=r.text();s.alias=r.text();r.tag("snapshot");if(r.number(1)){SourceSnapshot a;a.table_id=r.text();a.catalog_revision=r.signed_bound();a.metadata_uri=r.text();a.snapshot_id=r.signed_bound();s.definition.snapshot=a;}s.definition.schema=r.schema();p.relational->relations.push_back(std::move(s));}
    r.tag("blocks");count=r.number(128);p.native_root=r.number(128);
    for(uint32_t i=0;i<count;++i){NativeQueryBlock b;r.tag("block");b.kind=static_cast<NativeQueryKind>(r.number(version>=4?6:2));b.left=r.number(128);b.right=r.number(128);b.materialized=r.number(1);b.aggregation=r.number(1);b.distinct=r.number(1);b.output_schema=r.schema();r.tag("inputs");auto n=r.number(32);
        for(uint32_t j=0;j<n;++j){NativeQueryInput a;r.tag("input");a.source=r.number(128);a.query=r.number(128);a.alias=r.text();a.schema=r.schema();if(version>=10){r.tag("input_kind");a.kind=static_cast<NativeQueryInputKind>(r.number(version>=18?3:version>=14?2:1));r.tag("rows");auto rows=r.number(10000);uint64_t cells=0;for(uint32_t row=0;row<rows;++row){r.tag("row");auto width=r.number(10000);cells+=width;require(cells<=10000,"VALUES cell limit");std::vector<Expression> values;for(uint32_t col=0;col<width;++col)values.push_back(r.expression());a.rows.push_back(std::move(values));}r.tag("infer_numeric_columns");auto cols=r.number(10000);for(uint32_t col=0;col<cols;++col)a.infer_numeric_columns.push_back(r.number(10000));}if(version>=14){r.tag("input_generator");if(r.number(1))a.generator=r.generator();}if(version>=16){r.tag("input_lateral");a.lateral=r.number(1);}if(version>=18){r.tag("input_loop");a.loop=r.number(128);}if(version>=19){r.tag("input_sample");if(r.number(1)){r.tag("sample_method");require(r.number(1)==1,"native sampling method");NativeQuerySample sample;sample.percentage=r.expression();r.tag("sample_repeatable");if(r.number(1))sample.repeatable=r.expression();a.sample=std::move(sample);}}if(version>=23){r.tag("input_additional_generators");auto count=r.number(31);for(uint32_t slot=0;slot<count;++slot)a.additional_generators.push_back(r.generator());}b.inputs.push_back(std::move(a));}
        r.tag("joins");n=r.number(63);b.join_root=r.number(63);for(uint32_t j=0;j<n;++j){NativeJoinNode a;r.tag("join");a.source=r.number(32);a.left=r.number(63);a.right=r.number(63);a.kind=static_cast<NativeJoinKind>(r.number(3));if(r.number(1))a.condition=r.expression();b.joins.push_back(std::move(a));}
        r.tag("filter");if(r.number(1))b.filter=r.expression();r.tag("groups");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.groups.push_back(r.expression());r.tag("having");if(r.number(1))b.having=r.expression();r.tag("orders");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("order");bool descending=r.number(1),nulls=r.number(1);b.order.push_back({r.expression(),descending,nulls});}r.tag("slice");b.has_slice=r.number(1);bool has_limit=r.number(1);auto limit=r.signed_bound();b.offset=r.signed_bound();if(has_limit)b.limit=limit;else require(!limit,"native unused limit");
        if(version>=17){r.tag("slice_expression");if(r.number(1))b.limit_expression=r.expression();r.tag("slice_expression");if(r.number(1))b.offset_expression=r.expression();}
        if(version>=2){r.tag("windows");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryWindow w;r.tag("window");w.function=r.text();w.type=r.type();w.start=static_cast<NativeWindowBoundary>(r.number(4));w.end=static_cast<NativeWindowBoundary>(r.number(4));w.start_offset=r.signed_bound();w.end_offset=r.signed_bound();if(version>=3){w.frame_unit=static_cast<NativeWindowFrameUnit>(r.number(2));w.exclusion=static_cast<NativeWindowExclusion>(r.number(3));}r.tag("arguments");auto m=r.number(version>=8?100:version>=7?3:1);for(uint32_t k=0;k<m;++k)w.arguments.push_back(r.expression());r.tag("partitions");m=r.number(10000);for(uint32_t k=0;k<m;++k)w.partitions.push_back(r.expression());r.tag("orders");m=r.number(10000);for(uint32_t k=0;k<m;++k){r.tag("order");bool descending=r.number(1),nulls=r.number(1);w.order.push_back({r.expression(),descending,nulls});}if(version>=7){r.tag("filter");if(r.number(1))w.filter=r.expression();}if(version>=9){r.tag("range_expression");if(r.number(1))w.start_expression=r.expression();r.tag("range_expression");if(r.number(1))w.end_expression=r.expression();r.tag("range_calendar");if(r.number(1))w.start_calendar=r.calendar();r.tag("range_calendar");if(r.number(1))w.end_calendar=r.calendar();}b.windows.push_back(std::move(w));}}
        if(version>=5){r.tag("aggregates");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryAggregate a;
            r.tag("aggregate");a.function=r.text();a.type=r.type();a.distinct=r.number(1);
            r.tag("arguments");auto m=r.number(version>=8?100:2);for(uint32_t k=0;k<m;++k)a.arguments.push_back(r.expression());
            r.tag("filter");if(r.number(1))a.filter=r.expression();b.aggregates.push_back(std::move(a));}}
        if(version>=6){r.tag("grouping_sets");n=r.number(4096);for(uint32_t j=0;j<n;++j){r.tag("grouping_set");auto m=r.number(10000);std::vector<uint32_t> set;for(uint32_t k=0;k<m;++k)set.push_back(r.number(10000));b.grouping_sets.push_back(std::move(set));}}
        if(version>=11){r.tag("distinct_on");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.distinct_on.push_back(r.expression());}
        if(version>=12){r.tag("subqueries");b.parent=r.number(128);n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQuerySubquery subquery;r.tag("subquery");subquery.kind=static_cast<NativeQuerySubqueryKind>(r.number(3));subquery.query=r.number(128);if(r.number(1))subquery.test=r.expression();b.subqueries.push_back(std::move(subquery));}}
        if(version>=14){r.tag("project_set");if(r.number(1)){NativeQueryProjectSet set;r.tag("phase");set.phase=static_cast<NativeQueryProjectSetPhase>(r.number(3));set.generator=r.generator();b.project_set=std::move(set);}}
        if(version>=22){r.tag("additional_generators");auto extra=r.number(31);require(!extra || bool(b.project_set),"parallel generators without ProjectSet");for(uint32_t i=0;i<extra;++i)b.project_set->additional_generators.push_back(r.generator());}
        if(version>=15){r.tag("with_ties");b.with_ties=r.number(1);}
        if(version>=18){r.tag("recursive");b.recursive=r.number(1);}
        r.tag("projections");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("projection");auto name=r.text();b.projections.push_back({name,r.expression()});}p.native_blocks.push_back(std::move(b));
    }r.tag("end");wire_text::finish(r.in);validate_native_composition(p);return p;
}

} // namespace lemo
