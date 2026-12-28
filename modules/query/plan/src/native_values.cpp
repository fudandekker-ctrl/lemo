#include "lemo/plan/native_scalar.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/plan/native_analysis.hpp"
#include <map>
#include <tuple>
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/native_block_expressions.hpp"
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
void type(std::ostream &out,LogicalType type){out<<unsigned(type.kind)<<' '<<type.precision<<' '<<type.scale;}
// PG analysis and execution share computation descriptors. A concrete PG
// typmod, when available, remains part of the descriptor's identity.
struct Writer {
    bool pg;
    void result(std::ostream &out, LogicalType t) const {
        if (!pg) return type(out, t);
        out << "infer " << unsigned(t.kind);
        if (t.kind == LogicalTypeId::Decimal) {
            if (t == pg_numeric_family) out << " none";
            else out << ' ' << t.precision << ' ' << t.scale;
        }
    }
    void schema(std::ostream &out, const LogicalSchema &fields) const {
        out << "schema " << fields.size() << '\n';
        for (const auto &field : fields) {
            out << "field " << field.id << ' ' << std::quoted(field.name) << ' ';
            if (pg && field.type == pg_numeric_family) result(out, field.type);
            else type(out, field.type);
            out << ' ' << field.nullable << '\n';
        }
    }
    void expression(std::ostream &out, const Expression &e) const {
        out << "expression " << unsigned(e->kind) << ' ';
        if (pg && (computation_result(e->kind) || e->type == pg_numeric_family)) result(out, e->type);
        else type(out, e->type);
        out << ' ' << e->nullable << ' ' << e->relation_id << ' ' << e->column_id << ' '
            << std::quoted(e->qualifier) << ' ' << std::quoted(e->name) << ' ' << e->integer << ' ' << e->children.size() << '\n';
        for (const auto &child : e->children) expression(out, child);
    }
    void generator_tree(std::ostream &out, const NativeQueryGenerator &g) const {
        out << "generator ";
        type(out, g.type);
        out << ' ' << g.ordinality << '\n';
        expression(out, g.start);
        expression(out, g.end);
        expression(out, g.step);
    }
    void calendar_tree(std::ostream &out, const CalendarOffset &v) const {
        out << "calendar_tree " << v.operation << ' ' << v.months << ' ' << v.days << ' ' << v.micros << ' '
            << v.infinity << ' ' << v.arguments.size() << ' ' << bool(v.factor) << '\n';
        if (v.factor) expression(out, *v.factor);
        for (const auto &child : v.arguments) calendar_tree(out, child);
    }
};
struct Reader {
    std::istringstream in;uint64_t entries=0;
    explicit Reader(const std::string &text):in(text){}
    std::string token(){std::string s;require(bool(in>>s),"truncated payload");return s;}
    void tag(const char *expected){require(token()==expected,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    uint32_t count(){auto n=number(10000);entries+=n;require(entries<=100000,"entry limit");return n;}
    std::string text(){auto result=wire_text::quoted(in);require(result.size()<=16384,"string limit");return result;}
    LogicalType type(){LogicalType result{static_cast<LogicalTypeId>(number(unsigned(LogicalTypeId::Last))),number(38),number(38)};type_sql(result);return result;}
    bool pg = false;
    bool pg_analysis = false;
    LogicalType result() {
        if (!pg) return type();
        tag("infer");
        const auto kind = static_cast<LogicalTypeId>(number(unsigned(LogicalTypeId::Last)));
        LogicalType t{kind};
        if (kind == LogicalTypeId::Decimal) {
            const auto width = token();
            if (width == "none") return pg_numeric_family;
            t.precision = wire_text::integer(width, 38);
            t.scale = number(38);
        }
        validate_table_scalar(t);
        return t;
    }
    LogicalType reference(bool allow_family) {
        if (!pg_analysis || !allow_family || (in >> std::ws).peek() != 'i') return type();
        auto t = result();
        require(t == pg_numeric_family, "invalid analysis field family");
        return t;
    }
    LogicalSchema schema(bool allow_family = false){
        tag("schema");auto n=count();LogicalSchema result;
        for(uint32_t i=0;i<n;++i){tag("field");auto id=number();auto name=text();auto t=reference(allow_family);bool nullable=number(1);result.push_back({id,name,t,nullable});}
        if (!result.empty()) {
            if (pg_analysis && allow_family) validate_analysis_fields(result);
            else validate_schema(result);
        }
        return result;
    }
    Expression expression(unsigned depth=0){
        require(depth<64 && ++entries<=100000,"expression limit");tag("expression");
        auto kind=static_cast<ExpressionKind>(number(unsigned(ExpressionKind::Last)));
        auto t = computation_result(kind) ? result() : reference(kind == ExpressionKind::Column);
        bool nullable=number(1);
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
} // namespace
// Inspect descriptor roots without evaluating or entering another block. This
// includes control expressions, which can themselves contain scalar subqueries.
void visit_native_block_expressions(const NativeQueryBlock &block,const std::function<void(const Expression &)> &visit) {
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
    if(block.project_set)for(size_t i=0;i<block.series_size();++i)generator(block.series_at(i));
}
namespace {
void validate_slice_subqueries(const NativeQuery &query) {
    std::set<uint32_t> checked;
    for(const auto &owner:query.native_blocks) {
        std::function<void(const Expression &)> count;
        count=[&](const Expression &expression) {
            if(!expression)return;
            if(expression->kind==ExpressionKind::Scalar && expression->name=="__lemo_native_subquery") {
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
                        if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_outer_ref") {
                            auto target=id;for(int64_t depth=0;depth<value->integer;++depth)target=query.native_blocks.at(target-1).parent;
                            require(owned.count(target),"native slice subquery cannot capture an external field");
                        }
                        for(const auto &child:value->children)inspect(child);
                    };
                    visit_native_block_expressions(query.native_blocks.at(id-1),inspect);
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
                if(expression->kind==ExpressionKind::Scalar && expression->name=="__lemo_native_outer_ref") {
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
            if(block.project_set)for(size_t i=0;i<block.series_size();++i)generator(block.series_at(i));
        };
        for(size_t position=0;position<owner.inputs.size();++position) {
            const auto &input=owner.inputs[position];
            if(input.lateral && input.kind==NativeQueryInputKind::IntegerSeries) {
                std::function<void(const Expression &)> check_prefix=[&](const Expression &value) {
                    // Its child column belongs to the lexical ancestor, not this FROM prefix.
                    // The normal outer-reference validator and ancestor walk authorize it.
                    if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_outer_ref")return;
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
        require(value && depth<64 && ++entries<=100000,"native generator argument traversal limits");
        if(value->kind==ExpressionKind::Column || (value->kind==ExpressionKind::Scalar && (value->name=="__lemo_native_outer_ref" || value->name=="__lemo_native_series_value")))return true;
        for(const auto &child:value->children)if(visit(child,depth+1))return true;
        return false;
    };
    return visit(generator.start,0) || visit(generator.end,0) || visit(generator.step,0);
}
void validate_native_composition(const NativeQuery &p) {
    (void)p.resolve_policy();
    const bool pg = p.dialect == NativeQueryDialect::Postgres174V1;
    const bool pg_analysis = pg_analysis_template(p);
    const auto validate_result = [&](LogicalType type) {
        if (!pg || type != pg_numeric_family) validate_table_scalar(type);
    };
    const auto describe_type = [pg](LogicalType type) {
        return pg && type == pg_numeric_family ? "NUMERIC" : type_sql(type);
    };
    const auto arithmetic_arity = [pg](const Expression &e) {
        return e->children.size() == 2 ||
               (pg && e->kind == ExpressionKind::Subtract && e->children.size() == 1);
    };
    const auto validate_fields = [&](const LogicalSchema &fields) {
        if (pg_analysis) validate_analysis_fields(fields);
        else validate_schema(fields);
    };
    require(bool(p.relational),"native composition envelope");
    require(!p.native_blocks.empty() && p.native_blocks.size()<=128 && p.native_root==p.native_blocks.size(),"native block dimensions");
    require(p.relational->relations.size()<=128,"native global source dimensions");
    require(!p.native_blocks.back().parent,"native root lexical parent");
    std::set<uint32_t> base_ids;
    for(const auto &source:p.relational->relations) {
        require(source.id && source.id<=128 && base_ids.insert(source.id).second && !source.table.empty(),"native global source identity");
        require(source.definition.files.empty() && source.definition.object_uris.empty() && !source.definition.empty_source && !source.definition.statistics &&
            !source.definition.selected_file_rows && source.definition.file_statistics.empty() && source.definition.file_row_groups.empty(),"physical source on composition");
        bound_validation_detail::validate_source_descriptor(source.table, source.definition.schema, source.definition.snapshot);
    }
    size_t entries=0;
    std::map<uint32_t,std::pair<size_t,std::string>> observer_ids;
    std::map<std::pair<size_t,std::string>,uint32_t> observer_semantics;
    for(size_t index=0;index<p.native_blocks.size();++index) {
        const auto &b=p.native_blocks[index];const auto id=index+1;
        require(b.parent<=p.native_blocks.size() && b.parent!=id && b.subqueries.size()<=10000,"native subquery scope");
        {std::set<uint32_t> ancestors;auto parent=b.parent;while(parent){require(parent<=p.native_blocks.size() && ancestors.insert(parent).second && parent!=id,"native lexical scope cycle");parent=p.native_blocks.at(parent-1).parent;}}
        for(const auto &subquery:b.subqueries){
            require(unsigned(subquery.kind)<=3 && subquery.query && subquery.query<id && p.native_blocks[subquery.query-1].parent==id,"native subquery identity/scope");
            const bool quantified=subquery.kind==NativeQuerySubqueryKind::Any || subquery.kind==NativeQuerySubqueryKind::All;
            require(quantified==bool(subquery.test) && (!subquery.test || subquery.test->type==LogicalType{LogicalTypeId::Boolean}),"native subquery predicate signature");
            require(subquery.kind!=NativeQuerySubqueryKind::Scalar || p.native_blocks[subquery.query-1].output_schema.size()==1,"native scalar subquery width");
        }
        std::vector<unsigned> subquery_state(b.subqueries.size());
        std::function<void(size_t,unsigned)> subquery_dependencies=[&](size_t slot,unsigned depth){
            require(slot<b.subqueries.size() && depth<64,"native subquery expansion depth");
            require(subquery_state[slot]!=1,"native recursive subquery descriptor");if(subquery_state[slot]==2)return;subquery_state[slot]=1;
            std::function<void(const Expression &,unsigned)> references=[&](const Expression &value,unsigned tree_depth){
                if(!value)return;require(tree_depth<64,"native subquery predicate depth");
                if(value->kind==ExpressionKind::Scalar && value->name=="__lemo_native_subquery"){
                    require(value->integer>0 && uint64_t(value->integer)<=b.subqueries.size(),"native subquery predicate identity");subquery_dependencies(size_t(value->integer-1),depth+1);
                }
                for(const auto &child:value->children)references(child,tree_depth+1);
            };
            references(b.subqueries[slot].test,0);subquery_state[slot]=2;
        };
        for(size_t slot=0;slot<b.subqueries.size();++slot)subquery_dependencies(slot,0);
        require(unsigned(b.kind)<=unsigned(NativeQueryKind::ExceptAll),"native block kind");

        require(b.distinct_on.size()<=10000 && (b.distinct_on.empty() || (b.kind==NativeQueryKind::Select && !b.distinct)),"native DISTINCT ON context");
        if(!b.output_schema.empty())validate_fields(b.output_schema);require(b.output_schema.size()<=10000,"native block width");
        require(b.inputs.size()<=32 && b.joins.size()<=63 && b.groups.size()<=10000 && b.order.size()<=10000,"native block limits");
        require(b.windows.size()<=10000,"native window dimensions");
        require(b.kind==NativeQueryKind::Select || b.windows.empty(),"native set block windows");
        require(b.aggregates.size()<=10000,"native aggregate descriptor dimensions");
        require(b.aggregates.empty() || (b.kind==NativeQueryKind::Select && b.aggregation),"native aggregate descriptor block context");

        require(b.grouping_sets.size()<=4096 && (b.grouping_sets.empty() || (b.kind==NativeQueryKind::Select && b.aggregation)),"native grouping sets context");

        for(const auto &set:b.grouping_sets){std::set<uint32_t> keys;require(set.size()<=b.groups.size(),"native grouping set width");for(auto key:set)require(key<b.groups.size() && keys.insert(key).second,"native grouping set key");}

        require(!b.with_ties || (b.has_slice && !b.order.empty()),"native WITH TIES context");
        if(b.has_project_set_phase(NativeQueryProjectSetPhase::AfterOrder))require(!b.distinct,"late ProjectSet cannot precede ordinary DISTINCT");
        require(!(b.materialized && b.ordinary_cte), "conflicting native CTE classifications");
        require(!b.ordinary_cte || b.parent, "ordinary native CTE requires a lexical owner");
        require(b.additional_project_sets.empty() || b.project_set,"additional ProjectSets without first layer");
        require(b.project_set_size()<=32 && b.series_size()<=32,"native ProjectSet layer/function budget");
        unsigned last_phase=0;
        for(size_t layer=0;layer<b.project_set_size();++layer){const auto &set=b.project_set_at(layer);
            require(b.kind==NativeQueryKind::Select && !set.generator.ordinality && set.size()<=32 && unsigned(set.phase)<=3 && unsigned(set.phase)>=last_phase,"native ProjectSet context/order");last_phase=unsigned(set.phase);
        }
        require(!b.recursive || ((b.kind==NativeQueryKind::UnionAll || b.kind==NativeQueryKind::UnionDistinct) && !b.has_slice && b.order.empty() && !b.output_schema.empty()),"native recursive UNION owner shape");
        const bool expression_slice=bool(b.limit_expression) || bool(b.offset_expression);

        require(!expression_slice || (!b.with_ties),"native expression slice does not support WITH TIES");
        require((!b.limit_expression || !b.limit) && (!b.offset_expression || !b.offset),"native slice has two count authorities");
        require(b.has_slice || (!b.limit && !b.offset && !expression_slice),"native block slice context");
        require(b.offset<=INT64_MAX && (!b.limit || *b.limit<=INT64_MAX),"native block slice bounds");
        std::vector<LogicalSchema> inputs;
        if(b.kind==NativeQueryKind::Select) {
            require(!b.left && !b.right && b.projections.size()==b.output_schema.size(),"native SELECT block shape");
            require(b.aggregation || (b.groups.empty() && !b.having),"native block aggregate context");
            for(const auto &input:b.inputs) {
                require(unsigned(input.kind)<=3,"native input kind");
                require(!input.sample || (input.source && !input.query && input.kind==NativeQueryInputKind::Existing && !input.lateral && input.sample->percentage),"native BERNOULLI base input");
                const bool recursive=input.kind==NativeQueryInputKind::RecursiveReference;
                require(recursive==bool(input.loop) && (!recursive || (!input.source && !input.query && !input.lateral)),"native recursive input identity");
                const bool ordinal_lateral=input.lateral && input.kind==NativeQueryInputKind::IntegerSeries;
                require(!ordinal_lateral || (input.generator && input.generator->ordinality && !input.source && !input.query),
                    "native ordinal LATERAL requires its generator");
                require(!input.lateral || ordinal_lateral || (input.query && input.query<id && !input.source && input.kind==NativeQueryInputKind::Existing && p.native_blocks.at(input.query-1).parent==id && !p.native_blocks.at(input.query-1).is_cte_definition()),
                    "native lateral input requires an admitted derived query or ordinal generator");
                const bool series=input.kind==NativeQueryInputKind::IntegerSeries;
                require(input.additional_generators.empty() || (series && input.generator && input.generator->ordinality && input.series_size()<=32),"native parallel ordinal input context");
                for(const auto &extra:input.additional_generators)require(!extra.ordinality,"native extra input generator cannot own an ordinal");
                require(series==bool(input.generator) && (!series || (!input.source && !input.query)),"native generator input context");
                const bool values=input.kind==NativeQueryInputKind::Values;

                require(!values || (!input.source && !input.query),"native VALUES input identity");
                require(values || series || recursive || (bool(input.source)!=bool(input.query)),"native input source/query identity");
                require(values || (input.rows.empty() && input.infer_numeric_columns.empty()),"VALUES metadata on existing input");
                require(!input.alias.empty() && input.alias.size()<=16384 && input.alias.find('\0')==std::string::npos,"native input alias");if (!input.query || !input.schema.empty()) {
                    if (input.source) validate_schema(input.schema);
                    else validate_fields(input.schema);
                }
                if(values){
                    require(!input.schema.empty() && !input.rows.empty() && input.rows.size()<=10000 && input.rows.size()*input.schema.size()<=10000,"native VALUES dimensions");
                    for(const auto &row:input.rows)require(row.size()==input.schema.size(),"native VALUES row width");
                    require(p.native_analysis_only || input.infer_numeric_columns.empty(),"unknown VALUES numeric columns require analysis");
                    std::set<uint32_t> inferred;
                    const auto numeric = pg_analysis ? pg_numeric_family : LogicalType{LogicalTypeId::Decimal, 38, 0};
                    for (auto col : input.infer_numeric_columns)
                        require(col < input.schema.size() && input.schema[col].type == numeric &&
                                inferred.insert(col).second, "native VALUES numeric hint index/type");
                    if (pg_analysis) {
                        for (size_t col = 0; col < input.schema.size(); ++col)
                            require(input.schema[col].type != pg_numeric_family || inferred.count(col),
                                    "unmarked VALUES numeric family");
                    }
                } else if(series){
                    const auto &g=*input.generator;const auto count=input.series_size();
                    require(input.schema.size()==count+size_t(g.ordinality),"native generator input schema width");
                    for(size_t i=0;i<count;++i)require(input.schema[i].type==input.series_at(i).type && input.schema[i].nullable==(count>1),"native generator value type/NULL padding schema");
                    if(g.ordinality)require(input.schema[count].type==LogicalType{LogicalTypeId::BigInt} && !input.schema[count].nullable,"native generator ordinality schema");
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
        bool allow_windows=false,allow_range_numeric=false,in_values=false,allow_series=false,in_slice=false;size_t series_limit=0;unsigned series_phase=0;const NativeQuerySubquery *predicate_subquery=nullptr;
        std::function<void(const Expression &,unsigned,bool,const std::set<uint32_t> *)> check;
        check=[&](const Expression &e,unsigned depth,bool aggregate,const std::set<uint32_t> *scope) {
            require(e && depth<64 && ++entries<=100000 && e->children.size()<=10000,"native composition expression limits");
            using E=ExpressionKind;const auto count=e->children.size();
            const bool numeric_result = e->kind == E::Add || e->kind == E::Subtract || e->kind == E::Multiply ||
                e->kind == E::Divide || e->kind == E::Scalar || e->kind == E::Case || e->kind == E::Coalesce;
            if (numeric_result || (pg_analysis && e->kind == E::Column)) validate_result(e->type);
            else validate_table_scalar(e->type);
            switch(e->kind) {
            case E::Column: {
                require(!count && e->relation_id && e->relation_id<=inputs.size() && (!scope || scope->count(e->relation_id)),"native composition column scope");
                const auto &s=inputs[e->relation_id-1];auto f=std::find_if(s.begin(),s.end(),[&](const auto &f){return f.id==e->column_id;});
                require(f!=s.end() && f->name==e->name && f->type==e->type && (!nullable.count(e->relation_id) || e->nullable),"native composition column signature");break;
            }
            case E::Integer:
                require(!pg || e->type.kind == LogicalTypeId::SmallInt || e->type.kind == LogicalTypeId::Integer ||
                        e->type.kind == LogicalTypeId::BigInt, "native PG integer literal type");
                [[fallthrough]];
            case E::Null:case E::TextLiteral:case E::BooleanLiteral:case E::DecimalLiteral:case E::DoubleLiteral:require(!count,"native literal arity");break;
            case E::Compare:require(count==2 && (e->name=="=" || e->name=="<>" || e->name=="<" || e->name==">" || e->name=="<=" || e->name==">="),"native comparison");break;
            case E::And:case E::Or:require(count>=2,"native conjunction arity");break;
            case E::IsNull:case E::IsNotNull:case E::Cast:require(count==1,"native unary arity");break;
            case E::Add: case E::Subtract: case E::Multiply: case E::Divide:
                require(arithmetic_arity(e), "native arithmetic arity");
                break;
            case E::Coalesce:require(count>=1,"native coalesce arity");break;
            case E::Case:require(count>=3 && count%2==1,"native CASE arity");break;
            case E::Scalar:
                if(e->name=="__lemo_native_series_value"){
                    require(b.project_set && allow_series && !count && e->integer>0 && uint64_t(e->integer)<=series_limit && unsigned(b.series_phase(size_t(e->integer-1)))<=series_phase && !e->relation_id && !e->column_id && e->type==b.series_at(size_t(e->integer-1)).type,"native ProjectSet output marker");break;
                }
                if(e->name=="__lemo_native_outer_ref") {
                    // A v24 derived query may contain correlated VALUES rows.
                    // These keep lexical parent/depth and still pass the full
                    // derived-input prefix authorization below.
                    require(!in_slice && count==1 && e->integer>0 && e->integer<=64 && e->children[0] && e->children[0]->kind==E::Column && e->type==e->children[0]->type && !e->relation_id && !e->column_id,"native outer reference signature");
                    auto owner=uint32_t(id);for(int64_t n=0;n<e->integer;++n){owner=p.native_blocks.at(owner-1).parent;require(owner,"native outer reference depth");}
                    const auto &column=e->children[0];const auto &ancestor=p.native_blocks.at(owner-1);
                    require(column->children.empty() && column->relation_id && column->relation_id<=ancestor.inputs.size(),"native outer reference input");
                    const auto &schema=ancestor.inputs[column->relation_id-1].schema;
                    const auto field=std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id==column->column_id;});
                    require(field!=schema.end() && field->name==column->name && field->type==column->type,"native outer reference column signature");return;
                }
                if(e->name=="__lemo_native_subquery_column") {
                    require(predicate_subquery && !count && e->integer>0 && !e->relation_id && !e->column_id,"native quantified column context");
                    const auto &schema=p.native_blocks[predicate_subquery->query-1].output_schema;
                    require(uint64_t(e->integer)<=schema.size() && schema[e->integer-1].type==e->type,"native quantified column signature");break;
                }
                if(e->name=="__lemo_native_subquery") {
                    require(!count && e->integer>0 && uint64_t(e->integer)<=b.subqueries.size() && !e->relation_id && !e->column_id,"native subquery reference signature");
                    const auto &subquery=b.subqueries[e->integer-1];
                    require(!in_slice || (subquery.kind==NativeQuerySubqueryKind::Scalar && b.kind==NativeQueryKind::Select),"native slice requires a SELECT scalar subquery");
                    const auto type=subquery.kind==NativeQuerySubqueryKind::Scalar?p.native_blocks[subquery.query-1].output_schema[0].type:LogicalType{LogicalTypeId::Boolean};
                    require(e->type==type,"native subquery result signature");break;
                }
                if(e->name=="__lemo_native_analysis_numeric"){
                    require((p.native_analysis_only || in_values) && e->type==(pg ? pg_numeric_family : LogicalType{LogicalTypeId::Decimal,38,0}) && count==1 && e->children[0] && e->children[0]->kind==E::TextLiteral && e->children[0]->type==LogicalType{LogicalTypeId::Varchar} && e->children[0]->children.empty() && !e->relation_id && !e->column_id && e->qualifier.empty() && !e->integer,"native analysis numeric signature/context");
                    validate_native_analysis_numeric(e->children[0]->name);break;
                }
                if(e->name=="__lemo_native_analysis_expression"){
                    require(p.native_analysis_only && count==1 && e->children[0] && e->children[0]->type==e->type && e->integer>0 && uint64_t(e->integer)<=UINT32_MAX && !e->relation_id && !e->column_id && e->qualifier.empty(),"native analysis observer signature/context");
                    size_t semantic_entries=0;std::function<Expression(const Expression &,unsigned)> semantic=[&](const Expression &v,unsigned depth)->Expression{require(v && depth<64 && ++semantic_entries<=100000,"native analysis semantic tree limits");if(v->kind==E::Scalar && v->name=="__lemo_native_analysis_expression" && v->children.size()==1)return semantic(v->children[0],depth+1);auto n=*v;n.children.clear();for(const auto &c:v->children)n.children.push_back(semantic(c,depth+1));return std::make_shared<const BoundExpression>(std::move(n));};
                    std::ostringstream key;Writer{pg_analysis}.expression(key,semantic(e->children[0],0));const auto identity=std::make_pair(index,key.str());auto found=observer_ids.emplace(uint32_t(e->integer),identity);
                    require(found.second || found.first->second==identity,"native analysis observer ID semantic mismatch");
                    auto interned=observer_semantics.emplace(identity,uint32_t(e->integer));require(interned.second || interned.first->second==uint32_t(e->integer),"native analysis expression must use interned observer ID");break;
                }
                if(e->name=="__lemo_native_range_numeric"){
                    require(allow_range_numeric && !e->relation_id && !e->column_id && e->qualifier.empty() && !e->integer && e->type==LogicalType{LogicalTypeId::Decimal,38,0} && count==1 && e->children[0] && e->children[0]->kind==E::TextLiteral && e->children[0]->type==LogicalType{LogicalTypeId::Varchar} && e->children[0]->children.empty(),"native RANGE numeric metadata context/signature");
                    require(canonical_native_range_numeric(e->children[0]->name)==e->children[0]->name,"noncanonical RANGE numeric lexeme");break;
                }
                if(e->name=="__lemo_native_grouping") {
                    require(aggregate && count>=1 && count<=31 && e->type==LogicalType{LogicalTypeId::Integer},"native GROUPING scope/signature");
                    aggregate=false;break;
                }
                if(e->name=="__lemo_native_aggregate") {
                    if (!(aggregate && !count && e->integer>0 && uint64_t(e->integer)<=b.aggregates.size() &&
                            e->type==b.aggregates[e->integer-1].type)) {
                        throw std::invalid_argument("native query values: native aggregate reference scope/signature: slot=" +
                            std::to_string(e->integer) + " descriptors=" + std::to_string(b.aggregates.size()) +
                            " aggregate_scope=" + std::to_string(aggregate) + " arity=" +
                            std::to_string(count) + " type=" + describe_type(e->type));
                    }
                    break;
                }
                if(e->name=="__lemo_native_window") {require(allow_windows && !count && e->integer>0 && uint64_t(e->integer)<=b.windows.size() && e->type==b.windows[e->integer-1].type,"native window reference scope/signature");break;}
                if(e->name=="count_star" || e->name=="count" || e->name=="sum" || e->name=="min" || e->name=="max" || e->name=="avg") {require(aggregate && count==(e->name=="count_star"?0u:1u),"native aggregate context/arity");aggregate=false;}
                else (void)native_scalar_contract(e->name,count);break;
            default:throw std::invalid_argument("unsupported native composition expression");
            }
            const bool saved_windows=allow_windows;
            if(e->kind==E::Scalar && (e->name=="__lemo_native_grouping" || e->name=="count_star" || e->name=="count" || e->name=="sum" || e->name=="min" || e->name=="max" || e->name=="avg"))allow_windows=false;
            for(const auto &child:e->children)check(child,depth+1,aggregate,scope);
            allow_windows=saved_windows;
        };
        const auto generator_check=[&](const NativeQueryGenerator &g,bool project_set,bool lateral=false){
            const bool row_arguments=project_set || lateral;
            require(g.type==LogicalType{LogicalTypeId::Integer} || g.type==LogicalType{LogicalTypeId::BigInt},"native integer generator type");
            size_t generator_entries=0;
            std::function<void(const Expression &,unsigned)> fixed=[&](const Expression &e,unsigned depth){
                require(e && depth<64 && ++generator_entries<=100000,"native generator argument limits");using E=ExpressionKind;
                switch(e->kind){
                case E::Column:require(row_arguments,"native generator requires fixed arguments");break;
                case E::Integer:case E::Null:case E::BooleanLiteral:case E::TextLiteral:case E::DecimalLiteral:case E::DoubleLiteral:
                case E::Compare:case E::And:case E::Or:case E::IsNull:case E::IsNotNull:case E::Case:case E::Coalesce:
                case E::Cast:break;
                case E::Add:case E::Subtract:case E::Multiply:
                    require(e->type.kind != LogicalTypeId::Boolean && arithmetic_arity(e) &&
                            std::all_of(e->children.begin(), e->children.end(), [](const Expression &child) {
                                return child && child->type.kind != LogicalTypeId::Boolean;
                            }), "native generator arithmetic signature");
                    break;
                case E::Scalar:
                    if(e->name=="__lemo_native_series_value"){require(project_set && allow_series,"generator requires an earlier ProjectSet layer");break;}
                    if(e->name=="__lemo_native_outer_ref"){require(row_arguments,"native fixed generator does not admit ancestor captures");break;}
                    if(e->name=="__lemo_native_analysis_numeric" || e->name=="__lemo_native_analysis_expression")break;
                    (void)native_scalar_contract(e->name,e->children.size());break;
                default:require(false,"native generator requires admitted scalar controls");}

                for(const auto &child:e->children)fixed(child,depth+1);
            };
            std::set<uint32_t> no_sources;for(const auto &e:{g.start,g.end,g.step}){require(e && e->type==g.type,"native generator argument signature");fixed(e,0);check(e,0,false,row_arguments?nullptr:&no_sources);}
        };
        for(const auto &input:b.inputs)if(input.generator)for(size_t i=0;i<input.series_size();++i)generator_check(input.series_at(i),false,input.lateral);
        for(size_t layer=0;layer<b.project_set_size();++layer){const auto &set=b.project_set_at(layer);
            allow_series=series_limit!=0;series_phase=unsigned(set.phase);
            for(size_t slot=0;slot<set.size();++slot){require(!set.at(slot).ordinality,"native target SRF cannot expose ordinality");generator_check(set.at(slot),true);}
            series_limit+=set.size();
        }
        allow_series=false;

        for(const auto &input:b.inputs)if(input.kind==NativeQueryInputKind::Values){
            std::set<uint32_t> no_sources;in_values=true;for(const auto &row:input.rows)for(const auto &cell:row)check(cell,0,false,&no_sources);in_values=false;
        }
        for(size_t i=0;i<b.joins.size();++i)if(b.joins[i].condition){check(b.joins[i].condition,0,false,&tree[i+1]);require(b.joins[i].condition->type.kind==LogicalTypeId::Boolean,"native Join condition type");}
        if(b.filter){check(b.filter,0,false,nullptr);require(b.filter->type.kind==LogicalTypeId::Boolean,"native filter type");}
        allow_series=bool(b.project_set);series_phase=0;
        for(const auto &g:b.groups)check(g,0,false,nullptr);
        for(const auto &aggregate:b.aggregates) {
            const bool compatible=native_count_compat(aggregate.function,aggregate.arguments.size());
            if(!compatible)native_aggregate_contract(aggregate.function,aggregate.arguments.size(),aggregate.distinct);
            validate_result(aggregate.type);
            if(aggregate.function=="count" || aggregate.function=="count_star" || aggregate.function=="regr_count")
                require(aggregate.type==LogicalType{LogicalTypeId::BigInt},"native aggregate count return type");
            if(aggregate.function=="bool_and" || aggregate.function=="bool_or")
                require(aggregate.type==LogicalType{LogicalTypeId::Boolean},"native boolean aggregate return type");
            for(const auto &arg:aggregate.arguments)check(arg,0,false,nullptr);
            if(aggregate.filter){check(aggregate.filter,0,false,nullptr);require(aggregate.filter->type.kind==LogicalTypeId::Boolean,"native aggregate filter type");}
        }
        if(b.having){check(b.having,0,b.aggregation,nullptr);require(b.having->type.kind==LogicalTypeId::Boolean,"native HAVING type");}
        allow_series=bool(b.project_set);series_phase=1;
        for(const auto &window:b.windows) {
            const bool rank=window.function=="row_number" || window.function=="rank" || window.function=="dense_rank";
            const bool fractional=window.function=="percent_rank" || window.function=="cume_dist";
            const bool count=window.function=="count" || window.function=="count_star" || window.function=="regr_count";
            require(unsigned(window.frame_unit)<=2 && unsigned(window.exclusion)<=3,"native window frame unit/exclusion");

            const bool range=window.frame_unit==NativeWindowFrameUnit::Range;
            const bool offsets=bool(window.start_expression) || bool(window.end_expression) || window.start_calendar || window.end_calendar;
            require(!offsets || (!window.start_offset && !window.end_offset),"native typed window context");
            require(range || (!window.start_calendar && !window.end_calendar),"native calendar offset requires RANGE");
            if(range){
                require(!window.start_offset && !window.end_offset,"native RANGE integer offsets forbidden");
                require(unsigned(bool(window.start_expression))+unsigned(bool(window.start_calendar))==unsigned(window.start==NativeWindowBoundary::Preceding || window.start==NativeWindowBoundary::Following),"native RANGE start metadata");
                require(unsigned(bool(window.end_expression))+unsigned(bool(window.end_calendar))==unsigned(window.end==NativeWindowBoundary::Preceding || window.end==NativeWindowBoundary::Following),"native RANGE end metadata");
                require(!offsets || window.order.size()==1,"native RANGE offsets require one order key");
            }
            std::set<uint32_t> no_sources;
            const auto numeric_offset=[&](const Expression &e){if(!e)return;allow_range_numeric=true;check(e,0,false,range?&no_sources:nullptr);allow_range_numeric=false;require(e->type.kind==LogicalTypeId::Decimal || e->type.kind==LogicalTypeId::Double || e->type.kind==LogicalTypeId::Float || e->type.kind==LogicalTypeId::SmallInt || e->type.kind==LogicalTypeId::Integer || e->type.kind==LogicalTypeId::BigInt,"native RANGE numeric type");};
            numeric_offset(window.start_expression);numeric_offset(window.end_expression);
            std::function<void(const CalendarOffset &,unsigned)> calendar=[&](const CalendarOffset &v,unsigned depth){
                require(depth<64 && ++entries<=100000 && v.operation<=6 && !v.infinity,"native calendar metadata limit/infinity");
                const auto arity=v.operation==2 || v.operation==3?2u:v.operation>=4?1u:0u;
                require(v.arguments.size()==arity && bool(v.factor)==(v.operation==5 || v.operation==6),"native calendar arity/factor");
                require(!v.operation || (!v.months && !v.days && !v.micros),"native calendar nonliteral fields");
                if(v.factor){allow_range_numeric=true;check(*v.factor,0,false,&no_sources);allow_range_numeric=false;require((*v.factor)->type==LogicalType{LogicalTypeId::Double},"native calendar factor type");}
                for(const auto &child:v.arguments)calendar(child,depth+1);
            };
            if(window.start_calendar)calendar(*window.start_calendar,0);if(window.end_calendar)calendar(*window.end_calendar,0);
            require(window.frame_unit!=NativeWindowFrameUnit::Groups || !window.order.empty(),"native GROUPS requires ordering");
            const bool compatible=native_count_compat(window.function,window.arguments.size());
            if(!compatible)native_window_contract(window.function,window.arguments.size(),bool(window.filter));
            validate_result(window.type);
            require(window.partitions.size()<=10000 && window.order.size()<=10000,"native window dimensions");
            require(unsigned(window.start)<=3 && unsigned(window.end)>=1 && unsigned(window.end)<=4 && unsigned(window.start)<=unsigned(window.end),"native ROWS boundary order");
            require(window.start_offset<=INT64_MAX && window.end_offset<=INT64_MAX,"native ROWS offset bound");
            require((window.start==NativeWindowBoundary::Preceding || window.start==NativeWindowBoundary::Following) || !window.start_offset,"native unused starting offset");
            require((window.end==NativeWindowBoundary::Preceding || window.end==NativeWindowBoundary::Following) || !window.end_offset,"native unused ending offset");

            if(rank || count)require(window.type==LogicalType{LogicalTypeId::BigInt},"native ranking/count return type");
            if(fractional)require(window.type==LogicalType{LogicalTypeId::Double},"native fractional ranking return type");
            if(window.function=="ntile")require(window.type==LogicalType{LogicalTypeId::Integer},"native NTILE return type");
            if(window.function=="bool_and" || window.function=="bool_or")require(window.type==LogicalType{LogicalTypeId::Boolean},"native boolean window return type");
            if(window.filter){check(window.filter,0,b.aggregation,nullptr);require(window.filter->type==LogicalType{LogicalTypeId::Boolean},"native window filter type");}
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
            require(count->type==LogicalType{LogicalTypeId::BigInt},"native slice expression requires BIGINT");
            check(count,0,false,&count_sources);
        }
        for(const auto &input:b.inputs)if(input.sample) {
            for(const auto &control:{input.sample->percentage,input.sample->repeatable})if(control) {
                check(control,0,false,&count_sources);
                std::function<void(const Expression &)> independent=[&](const Expression &value) {
                    require(value->kind!=ExpressionKind::Column && !(value->kind==ExpressionKind::Scalar && value->name.rfind("__lemo_",0)==0 && value->name!="__lemo_native_analysis_numeric"),
                        "native sampling control cannot reference rows, subqueries or internal markers");
                    for(const auto &child:value->children)independent(child);
                };
                independent(control);
            }
        }
        in_slice=false;
        allow_windows=true;allow_series=bool(b.project_set);series_phase=3;
        for(const auto &subquery:b.subqueries)if(subquery.test){predicate_subquery=&subquery;check(subquery.test,0,b.aggregation,nullptr);predicate_subquery=nullptr;}
        for (size_t i = 0; i < b.projections.size(); ++i) {
            const auto &o = b.projections[i];
            const auto &field = b.output_schema[i];
            // Only the projection boundary can pair a pending NUMERIC with
            // a declared one. References still match their field exactly.
            const bool pending = pg && o.expression && field.type.kind == LogicalTypeId::Decimal &&
                o.expression->type.kind == LogicalTypeId::Decimal &&
                (field.type == pg_numeric_family || o.expression->type == pg_numeric_family);
            if (o.name != field.name || !o.expression || (!pending && o.expression->type != field.type))
                throw std::invalid_argument("native query values: native projection signature column=" +
                    std::to_string(i + 1) + " expression=" + (o.expression ? describe_type(o.expression->type) : "missing") +
                    " output=" + describe_type(field.type));
            check(o.expression, 0, b.aggregation, nullptr);
        }
        allow_series=bool(b.project_set);series_phase=2;
        for(const auto &o:b.order)check(o.expression,0,b.aggregation,nullptr);
        for(const auto &e:b.distinct_on)check(e,0,b.aggregation,nullptr);
    }
    validate_recursive_scopes(p);
    validate_slice_subqueries(p);
    validate_lateral_scopes(p);
}
std::string encode_native_composition(const NativeQuery &p) {
    validate_native_composition(p);
    const Writer writer{p.dialect == NativeQueryDialect::Postgres174V1};
    std::ostringstream out;out<<"LEMO_NATIVE_COMPOSITION\n";
    const auto &profile = p.resolve_policy().profile;
    if (!profile.marker.empty()) out << "dialect " << profile.marker << '\n';
    if (p.spark_ansi) out << "spark_arithmetic_v1 " << *p.spark_ansi << '\n';
    out<<"relations "<<p.relational->relations.size()<<'\n';
    for(const auto &r:p.relational->relations){out<<"relation "<<r.id<<' '<<std::quoted(r.table)<<' '<<std::quoted(r.alias)<<"\nsnapshot "<<bool(r.definition.snapshot);if(r.definition.snapshot){const auto &s=*r.definition.snapshot;out<<' '<<std::quoted(s.table_id)<<' '<<s.catalog_revision<<' '<<std::quoted(s.metadata_uri)<<' '<<s.snapshot_id;}out<<'\n';writer.schema(out,r.definition.schema);}
    out<<"blocks "<<p.native_blocks.size()<<' '<<p.native_root<<'\n';
    for(const auto &b:p.native_blocks){
        out<<"block "<<unsigned(b.kind)<<' '<<b.left<<' '<<b.right<<' '<<(b.ordinary_cte ? 2 : int(b.materialized))<<' '<<b.aggregation<<' '<<b.distinct<<'\n';writer.schema(out,b.output_schema);
        out<<"inputs "<<b.inputs.size()<<'\n';for(const auto &i:b.inputs){out<<"input "<<i.source<<' '<<i.query<<' '<<std::quoted(i.alias)<<'\n';writer.schema(out,i.schema);
            {out<<"input_kind "<<unsigned(i.kind)<<"\nrows "<<i.rows.size()<<'\n';for(const auto &row:i.rows){out<<"row "<<row.size()<<'\n';for(const auto &e:row)writer.expression(out,e);}out<<"infer_numeric_columns "<<i.infer_numeric_columns.size();for(auto c:i.infer_numeric_columns)out<<' '<<c;out<<'\n';}{out<<"input_generator "<<bool(i.generator)<<'\n';if(i.generator)writer.generator_tree(out,*i.generator);}out<<"input_lateral "<<i.lateral<<'\n';out<<"input_loop "<<i.loop<<'\n';{out<<"input_sample "<<bool(i.sample)<<'\n';if(i.sample){out<<"sample_method 1\n";writer.expression(out,i.sample->percentage);out<<"sample_repeatable "<<bool(i.sample->repeatable)<<'\n';if(i.sample->repeatable)writer.expression(out,i.sample->repeatable);}}{out<<"input_additional_generators "<<i.additional_generators.size()<<'\n';for(const auto &g:i.additional_generators)writer.generator_tree(out,g);}}
        out<<"joins "<<b.joins.size()<<' '<<b.join_root<<'\n';for(const auto &n:b.joins){out<<"join "<<n.source<<' '<<n.left<<' '<<n.right<<' '<<unsigned(n.kind)<<' '<<bool(n.condition)<<'\n';if(n.condition)writer.expression(out,n.condition);}
        out<<"filter "<<bool(b.filter)<<'\n';if(b.filter)writer.expression(out,b.filter);
        out<<"groups "<<b.groups.size()<<'\n';for(const auto &e:b.groups)writer.expression(out,e);
        out<<"having "<<bool(b.having)<<'\n';if(b.having)writer.expression(out,b.having);
        out<<"orders "<<b.order.size()<<'\n';for(const auto &o:b.order){out<<"order "<<o.descending<<' '<<o.nulls_first<<'\n';writer.expression(out,o.expression);}
        out<<"slice "<<b.has_slice<<' '<<bool(b.limit)<<' '<<b.limit.value_or(0)<<' '<<b.offset<<'\n';
        for(const auto &count:{b.limit_expression,b.offset_expression}) {
            out<<"slice_expression "<<bool(count)<<'\n';if(count)writer.expression(out,count);
        }
        {
            out<<"windows "<<b.windows.size()<<'\n';
            for(const auto &w:b.windows){out<<"window "<<std::quoted(w.function)<<' ';writer.result(out,w.type);out<<' '<<unsigned(w.start)<<' '<<unsigned(w.end)<<' '<<w.start_offset<<' '<<w.end_offset;out<<' '<<unsigned(w.frame_unit)<<' '<<unsigned(w.exclusion);out<<'\n';
                out<<"arguments "<<w.arguments.size()<<'\n';for(const auto &e:w.arguments)writer.expression(out,e);
                out<<"partitions "<<w.partitions.size()<<'\n';for(const auto &e:w.partitions)writer.expression(out,e);
                out<<"orders "<<w.order.size()<<'\n';for(const auto &o:w.order){out<<"order "<<o.descending<<' '<<o.nulls_first<<'\n';writer.expression(out,o.expression);}{out<<"filter "<<bool(w.filter)<<'\n';if(w.filter)writer.expression(out,w.filter);}
                {for(const auto &e:{w.start_expression,w.end_expression}){out<<"range_expression "<<bool(e)<<'\n';if(e)writer.expression(out,e);}for(const auto &c:{w.start_calendar,w.end_calendar}){out<<"range_calendar "<<bool(c)<<'\n';if(c)writer.calendar_tree(out,*c);}}}
        }
        {
            out<<"aggregates "<<b.aggregates.size()<<'\n';
            for(const auto &a:b.aggregates){out<<"aggregate "<<std::quoted(a.function)<<' ';writer.result(out,a.type);out<<' '<<a.distinct<<'\n';
                out<<"arguments "<<a.arguments.size()<<'\n';for(const auto &e:a.arguments)writer.expression(out,e);
                out<<"filter "<<bool(a.filter)<<'\n';if(a.filter)writer.expression(out,a.filter);}
        }
        {out<<"grouping_sets "<<b.grouping_sets.size()<<'\n';for(const auto &set:b.grouping_sets){out<<"grouping_set "<<set.size();for(auto key:set)out<<' '<<key;out<<'\n';}}
        {out<<"distinct_on "<<b.distinct_on.size()<<'\n';for(const auto &e:b.distinct_on)writer.expression(out,e);}
        {out<<"subqueries "<<b.parent<<' '<<b.subqueries.size()<<'\n';for(const auto &subquery:b.subqueries){out<<"subquery "<<unsigned(subquery.kind)<<' '<<subquery.query<<' '<<bool(subquery.test)<<'\n';if(subquery.test)writer.expression(out,subquery.test);}}
        {out<<"project_set "<<bool(b.project_set)<<'\n';if(b.project_set){out<<"phase "<<unsigned(b.project_set->phase)<<'\n';writer.generator_tree(out,b.project_set->generator);}}
        {out<<"additional_generators "<<(b.project_set?b.project_set->additional_generators.size():0)<<'\n';if(b.project_set)for(const auto &g:b.project_set->additional_generators)writer.generator_tree(out,g);}
        out<<"additional_project_sets "<<b.additional_project_sets.size()<<'\n';
        for(const auto &set:b.additional_project_sets){out<<"phase "<<unsigned(set.phase)<<'\n';writer.generator_tree(out,set.generator);out<<"additional_generators "<<set.additional_generators.size()<<'\n';for(const auto &g:set.additional_generators)writer.generator_tree(out,g);}
        out<<"with_ties "<<b.with_ties<<'\n';
        out<<"recursive "<<b.recursive<<'\n';
        out<<"projections "<<b.projections.size()<<'\n';for(const auto &o:b.projections){out<<"projection "<<std::quoted(o.name)<<'\n';writer.expression(out,o.expression);}
    }out<<"end\n";auto wire=out.str();require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");return wire;
}
NativeQuery decode_native_composition(const std::string &wire,bool analysis_only) {
    require(wire.size()<=4*1024*1024 && wire.find('\0')==std::string::npos,"native composition wire limit");Reader r(wire);NativeQuery p;p.relational=LogicalPlan{};p.native_analysis_only=analysis_only;
    r.tag("LEMO_NATIVE_COMPOSITION");
    const auto first = r.token();
    if (first == "dialect") {
        const auto *profile = marked_dialect_profile(r.token());
        require(profile != nullptr, "unsupported native query dialect");
        p.dialect = static_cast<NativeQueryDialect>(profile->id);
        const auto field = r.token();
        if (field == "spark_arithmetic_v1") {
            const auto flag = r.token();
            require(flag == "0" || flag == "1", "invalid Spark arithmetic flag");
            p.spark_ansi = flag == "1";
            r.tag("relations");
        } else require(field == "relations", "unexpected field");
    } else require(first == "relations", "unexpected field");
    auto count=r.number(128);
    for(uint32_t i=0;i<count;++i){r.tag("relation");BoundRelation s;s.id=r.number(128);s.table=r.text();s.alias=r.text();r.tag("snapshot");if(r.number(1)){SourceSnapshot a;a.table_id=r.text();a.catalog_revision=r.signed_bound();a.metadata_uri=r.text();a.snapshot_id=r.signed_bound();s.definition.snapshot=a;}s.definition.schema=r.schema();p.relational->relations.push_back(std::move(s));}
    r.pg = p.dialect == NativeQueryDialect::Postgres174V1;
    r.pg_analysis = pg_analysis_template(p);
    r.tag("blocks");count=r.number(128);p.native_root=r.number(128);
    for(uint32_t i=0;i<count;++i){NativeQueryBlock b;r.tag("block");b.kind=static_cast<NativeQueryKind>(r.number(6));b.left=r.number(128);b.right=r.number(128);const auto cte=r.number(2);b.materialized=cte==1;b.ordinary_cte=cte==2;b.aggregation=r.number(1);b.distinct=r.number(1);b.output_schema=r.schema(true);r.tag("inputs");auto n=r.number(32);
        for(uint32_t j=0;j<n;++j){NativeQueryInput a;r.tag("input");a.source=r.number(128);a.query=r.number(128);a.alias=r.text();a.schema=r.schema(!a.source);{r.tag("input_kind");a.kind=static_cast<NativeQueryInputKind>(r.number(3));r.tag("rows");auto rows=r.number(10000);uint64_t cells=0;for(uint32_t row=0;row<rows;++row){r.tag("row");auto width=r.number(10000);cells+=width;require(cells<=10000,"VALUES cell limit");std::vector<Expression> values;for(uint32_t col=0;col<width;++col)values.push_back(r.expression());a.rows.push_back(std::move(values));}r.tag("infer_numeric_columns");auto cols=r.number(10000);for(uint32_t col=0;col<cols;++col)a.infer_numeric_columns.push_back(r.number(10000));}{r.tag("input_generator");if(r.number(1))a.generator=r.generator();}{r.tag("input_lateral");a.lateral=r.number(1);}{r.tag("input_loop");a.loop=r.number(128);}{r.tag("input_sample");if(r.number(1)){r.tag("sample_method");require(r.number(1)==1,"native sampling method");NativeQuerySample sample;sample.percentage=r.expression();r.tag("sample_repeatable");if(r.number(1))sample.repeatable=r.expression();a.sample=std::move(sample);}}{r.tag("input_additional_generators");auto count=r.number(31);for(uint32_t slot=0;slot<count;++slot)a.additional_generators.push_back(r.generator());}b.inputs.push_back(std::move(a));}
        r.tag("joins");n=r.number(63);b.join_root=r.number(63);for(uint32_t j=0;j<n;++j){NativeJoinNode a;r.tag("join");a.source=r.number(32);a.left=r.number(63);a.right=r.number(63);a.kind=static_cast<NativeJoinKind>(r.number(3));if(r.number(1))a.condition=r.expression();b.joins.push_back(std::move(a));}
        r.tag("filter");if(r.number(1))b.filter=r.expression();r.tag("groups");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.groups.push_back(r.expression());r.tag("having");if(r.number(1))b.having=r.expression();r.tag("orders");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("order");bool descending=r.number(1),nulls=r.number(1);b.order.push_back({r.expression(),descending,nulls});}r.tag("slice");b.has_slice=r.number(1);bool has_limit=r.number(1);auto limit=r.signed_bound();b.offset=r.signed_bound();if(has_limit)b.limit=limit;else require(!limit,"native unused limit");
        {r.tag("slice_expression");if(r.number(1))b.limit_expression=r.expression();r.tag("slice_expression");if(r.number(1))b.offset_expression=r.expression();}
        {r.tag("windows");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryWindow w;r.tag("window");w.function=r.text();w.type=r.result();w.start=static_cast<NativeWindowBoundary>(r.number(4));w.end=static_cast<NativeWindowBoundary>(r.number(4));w.start_offset=r.signed_bound();w.end_offset=r.signed_bound();{w.frame_unit=static_cast<NativeWindowFrameUnit>(r.number(2));w.exclusion=static_cast<NativeWindowExclusion>(r.number(3));}r.tag("arguments");auto m=r.number(100);for(uint32_t k=0;k<m;++k)w.arguments.push_back(r.expression());r.tag("partitions");m=r.number(10000);for(uint32_t k=0;k<m;++k)w.partitions.push_back(r.expression());r.tag("orders");m=r.number(10000);for(uint32_t k=0;k<m;++k){r.tag("order");bool descending=r.number(1),nulls=r.number(1);w.order.push_back({r.expression(),descending,nulls});}{r.tag("filter");if(r.number(1))w.filter=r.expression();}{r.tag("range_expression");if(r.number(1))w.start_expression=r.expression();r.tag("range_expression");if(r.number(1))w.end_expression=r.expression();r.tag("range_calendar");if(r.number(1))w.start_calendar=r.calendar();r.tag("range_calendar");if(r.number(1))w.end_calendar=r.calendar();}b.windows.push_back(std::move(w));}}
        {r.tag("aggregates");n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQueryAggregate a;
            r.tag("aggregate");a.function=r.text();a.type=r.result();a.distinct=r.number(1);
            r.tag("arguments");auto m=r.number(100);for(uint32_t k=0;k<m;++k)a.arguments.push_back(r.expression());
            r.tag("filter");if(r.number(1))a.filter=r.expression();b.aggregates.push_back(std::move(a));}}
        {r.tag("grouping_sets");n=r.number(4096);for(uint32_t j=0;j<n;++j){r.tag("grouping_set");auto m=r.number(10000);std::vector<uint32_t> set;for(uint32_t k=0;k<m;++k)set.push_back(r.number(10000));b.grouping_sets.push_back(std::move(set));}}
        {r.tag("distinct_on");n=r.number(10000);for(uint32_t j=0;j<n;++j)b.distinct_on.push_back(r.expression());}
        {r.tag("subqueries");b.parent=r.number(128);n=r.number(10000);for(uint32_t j=0;j<n;++j){NativeQuerySubquery subquery;r.tag("subquery");subquery.kind=static_cast<NativeQuerySubqueryKind>(r.number(3));subquery.query=r.number(128);if(r.number(1))subquery.test=r.expression();b.subqueries.push_back(std::move(subquery));}}
        {r.tag("project_set");if(r.number(1)){NativeQueryProjectSet set;r.tag("phase");set.phase=static_cast<NativeQueryProjectSetPhase>(r.number(3));set.generator=r.generator();b.project_set=std::move(set);}}
        {r.tag("additional_generators");auto extra=r.number(31);require(!extra || bool(b.project_set),"parallel generators without ProjectSet");for(uint32_t i=0;i<extra;++i)b.project_set->additional_generators.push_back(r.generator());}
        {r.tag("additional_project_sets");auto layers=r.number(31);for(uint32_t layer=0;layer<layers;++layer){NativeQueryProjectSet set;r.tag("phase");set.phase=static_cast<NativeQueryProjectSetPhase>(r.number(3));set.generator=r.generator();r.tag("additional_generators");auto extra=r.number(31);for(uint32_t slot=0;slot<extra;++slot)set.additional_generators.push_back(r.generator());b.additional_project_sets.push_back(std::move(set));}}
        {r.tag("with_ties");b.with_ties=r.number(1);}
        {r.tag("recursive");b.recursive=r.number(1);}
        r.tag("projections");n=r.number(10000);for(uint32_t j=0;j<n;++j){r.tag("projection");auto name=r.text();b.projections.push_back({name,r.expression()});}p.native_blocks.push_back(std::move(b));
    }r.tag("end");wire_text::finish(r.in);validate_native_composition(p);return p;
}

} // namespace lemo
