#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/bound_semantics.hpp"
#include "../../../src/plan/source_binding_validation.hpp"
#include "cspark/common/wire_text.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <functional>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("bound plan: " + message);
}
const ColumnField &field(const Schema &schema, uint32_t id) {
    const auto it = std::find_if(schema.begin(), schema.end(), [&](const auto &f) { return f.id == id; });
    require(it != schema.end(), "unknown field ID"); return *it;
}
bool integral(const DataType &t) { return t == DataType{} || t == DataType{TypeKind::SmallInt} || t == DataType{TypeKind::Integer}; }
bool sum_input(const DataType &t) {
    return integral(t) || (t.kind == TypeKind::Decimal && t.scale == 0);
}
Expression bind_expression(const PlanExpression &e, const Schema &schema, unsigned depth = 0, bool source_checked = false) {
    require(depth < 64, "expression too deep");
    type_sql(e.type);
    std::vector<Expression> args;
    for (const auto &child : e.children) args.push_back(bind_expression(child, schema, depth + 1, source_checked));
    const auto arity = [&](size_t n) { require(args.size() == n, "wrong expression arity"); };
    Expression result;
    if (e.kind == BoundExprKind::Column) {
        arity(0); require(e.value.empty(), "column carries literal/operator");
        const auto &f = field(schema, e.field_id);
        // The owning legacy-plan entry already validated this entire const
        // Schema. Resolve by stable ID without rescanning all names per column.
        if(source_checked)result=std::make_shared<const BoundExpression>(BoundExpression{
            ExpressionKind::Column,f.type,f.nullable,1,f.id,"s",f.name,0,{}});
        else result = bind_column(1, "s", schema, f.name);
    } else {
        require(e.field_id == 0, "non-column carries field ID");
        switch (e.kind) {
        case BoundExprKind::Integer: {
            arity(0); require(integral(e.type), "integer literal type");
            int64_t number = 0;
            auto parsed = std::from_chars(e.value.data(), e.value.data() + e.value.size(), number);
            require(parsed.ec == std::errc{} && parsed.ptr == e.value.data() + e.value.size(), "invalid integer literal");
            require(e.type.kind != TypeKind::SmallInt || (number >= INT16_MIN && number <= INT16_MAX), "SMALLINT overflow");
            require(e.type.kind != TypeKind::Integer || (number >= INT32_MIN && number <= INT32_MAX), "INTEGER overflow");
            result = std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer, e.type, false, 0, 0, {}, {}, number, {}});
            break;
        }
        case BoundExprKind::Null: arity(0); require(e.value.empty(), "NULL carries value"); result = null_expression(e.type); break;
        case BoundExprKind::Boolean:
            arity(0); require(e.type==DataType{TypeKind::Boolean} && (e.value=="t" || e.value=="f"), "boolean literal");
            result=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,e.type,false,0,0,{}, {},e.value=="t",{}}); break;
        case BoundExprKind::Text:
            arity(0); require(e.type==DataType{TypeKind::Varchar}, "text literal type");
            result=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::TextLiteral,e.type,false,0,0,{},e.value,0,{}}); break;
        case BoundExprKind::Date: arity(0); result = date_expression(e.value); break;
        case BoundExprKind::Decimal: {
            arity(0); require(e.type == DataType{TypeKind::Decimal,38,0}, "decimal literal type");
            const size_t start = !e.value.empty() && e.value[0] == '-' ? 1 : 0;
            require(e.value.size() > start && e.value.size() - start <= 38, "decimal literal width");
            for (size_t i = start; i < e.value.size(); ++i)
                require(e.value[i] >= '0' && e.value[i] <= '9', "decimal literal digits");
            result = std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DecimalLiteral,
                e.type, false, 0, 0, {}, e.value, 0, {}});
            break;
        }
        case BoundExprKind::Compare:
            arity(2);
            require((sum_input(args[0]->type) && sum_input(args[1]->type)) ||
                (args[0]->type == DataType{TypeKind::Boolean} && args[1]->type == args[0]->type) ||
                (args[0]->type == DataType{TypeKind::Date} && args[1]->type == args[0]->type) ||
                (args[0]->type == DataType{TypeKind::Varchar} && args[1]->type == args[0]->type), "unsupported comparison semantics");
            result = comparison_expression(e.value, args[0], args[1]); break;
        case BoundExprKind::And: case BoundExprKind::Or:
            require(e.value.empty(), "boolean carries operator");
            result = boolean_expression(e.kind == BoundExprKind::And ? ExpressionKind::And : ExpressionKind::Or, args); break;
        case BoundExprKind::IsNull: case BoundExprKind::IsNotNull:
            arity(1); require(e.value.empty(), "null test carries operator");
            result = null_test_expression(args[0], e.kind == BoundExprKind::IsNotNull); break;
        default: require(false, "unknown expression kind");
        }
    }
    require(result->type == e.type, "expression type mismatch");
    return result;
}
const char *node_name(BoundNodeKind k) {
    switch (k) { case BoundNodeKind::Scan:return "scan"; case BoundNodeKind::Filter:return "filter";
    case BoundNodeKind::Project:return "project"; case BoundNodeKind::Aggregate:return "sum";
    case BoundNodeKind::AggregateSet:return "aggregate"; }
    throw std::invalid_argument("bound plan: unknown node");
}
const char *expr_name(BoundExprKind k) {
    switch (k) { case BoundExprKind::Column:return "column"; case BoundExprKind::Integer:return "integer";
    case BoundExprKind::Null:return "null"; case BoundExprKind::Compare:return "compare";
    case BoundExprKind::And:return "and"; case BoundExprKind::Or:return "or"; case BoundExprKind::IsNull:return "is_null";
    case BoundExprKind::IsNotNull:return "is_not_null"; case BoundExprKind::Date:return "date";
    case BoundExprKind::Decimal:return "decimal"; case BoundExprKind::Boolean:return "boolean"; case BoundExprKind::Text:return "text"; }
    throw std::invalid_argument("bound plan: unknown expression");
}
void write_type(std::ostream &out, const DataType &t) { out << static_cast<unsigned>(t.kind) << ' ' << t.precision << ' ' << t.scale; }
void write_expr(std::ostream &out, const PlanExpression &e) {
    out << "expr " << expr_name(e.kind) << ' '; write_type(out, e.type);
    out << ' ' << e.field_id << ' ' << std::quoted(e.value) << ' ' << e.children.size() << '\n';
    for (const auto &child : e.children) write_expr(out, child);
}
struct Reader {
    std::istringstream in;
    size_t expression_count = 0;
    explicit Reader(const std::string &s) : in(s) {}
    std::string word() { std::string s; require(bool(in >> s), "truncated protocol"); return s; }
    void tag(const char *s) { require(word() == s, std::string("expected ") + s); }
    uint64_t number(uint64_t maximum = UINT32_MAX) {
        auto s = word(); uint64_t n = 0; auto p = std::from_chars(s.data(), s.data() + s.size(), n);
        require(p.ec == std::errc{} && p.ptr == s.data() + s.size() && n <= maximum, "invalid numeric field"); return n;
    }
    std::string text() {
        in >> std::ws; require(in.peek() == '"', "expected quoted string"); std::string s;
        require(bool(in >> std::quoted(s)) && s.size() <= 16384 && s.find('\0') == std::string::npos, "invalid string"); return s;
    }
    DataType type() { DataType t{static_cast<TypeKind>(number(static_cast<uint32_t>(TypeKind::Last))), static_cast<uint32_t>(number(38)), static_cast<uint32_t>(number(38))}; type_sql(t); return t; }
    PlanExpression expression(unsigned depth = 0) {
        require(depth < 64 && ++expression_count <= 10000, "expression limit"); tag("expr"); auto name = word();
        PlanExpression e; bool found = false;
        for (unsigned i = 0; i <= static_cast<unsigned>(BoundExprKind::Text); ++i)
            if (name == expr_name(static_cast<BoundExprKind>(i))) { e.kind = static_cast<BoundExprKind>(i); found = true; }
        require(found, "unknown expression"); e.type = type(); e.field_id = number(); e.value = text();
        auto count = number(10000); for (size_t i = 0; i < count; ++i) e.children.push_back(expression(depth + 1)); return e;
    }
};
}
Expression bind_bound_expression(const PlanExpression &expression, const Schema &schema) { return bind_expression(expression, schema); }
BoundPlan legacy_source_binding(const std::string &name,const TableDefinition &table) {
    BoundPlan seed;seed.source_name=name;seed.source_schema=table.schema;seed.snapshot=table.snapshot;
    BoundPlanNode scan;scan.id=1;scan.kind=BoundNodeKind::Scan;
    BoundPlanNode project;project.id=2;project.input=1;project.kind=BoundNodeKind::Project;
    uint32_t id=0;for(const auto &field:table.schema) {
        auto output=field;output.id=++id;PlanExpression expression;expression.field_id=field.id;expression.type=field.type;
        project.outputs.push_back({output,expression});
    }
    seed.nodes={scan,project};validate_bound_plan(seed);return seed;
}
void validate_bound_plan(const BoundPlan &p) {
    require(!p.native_analysis_only,"native analysis template is not executable");
    if(p.native_query && (p.native_query_version>=9 && p.native_query_version<=23)){validate_native_composition(p);return;}
    require(p.native_blocks.empty() && !p.native_root,"composition metadata requires native v9");
    require(p.native_query || (!p.native_aggregation && p.native_groups.empty() && !p.native_having && p.native_order.empty() && !p.native_has_slice && !p.native_limit && !p.native_offset && p.native_join_kind==NativeJoinKind::Inner && p.native_joins.empty() && !p.native_join_root),"native metadata on ordinary plan");
    if (p.native_query) {
        require(p.native_query_version == 1 || p.native_query_version == 2 || p.native_query_version == 3 || p.native_query_version == 4 || p.native_query_version == 5 || p.native_query_version == 6 || p.native_query_version == 7 || p.native_query_version == 8, "native Query version");
        require(p.native_query_version==8 || (p.native_joins.empty() && !p.native_join_root),"Join tree requires native v8");
        require(p.native_query_version>=5 || (p.native_order.empty() && !p.native_has_slice && !p.native_limit && !p.native_offset),"terminal fields require native v5");
        require(p.native_query_version==7 ? (p.native_join_kind==NativeJoinKind::Right || p.native_join_kind==NativeJoinKind::Full) : p.native_query_version==6 ? p.native_join_kind==NativeJoinKind::Left : p.native_join_kind==NativeJoinKind::Inner,"native Join kind/version mismatch");
        require(p.format_version == 3 && p.relational && !p.relational->group_key, "native Query requires a relational SELECT");
        for (const auto &projection : p.relational->projections)
            require(projection.aggregate == AggregateFunction::None, "native Query aggregate unsupported");
        if(p.native_query_version>=2){validate_relational_bound_plan(p);return;}
    }
    if(p.format_version==4 || p.format_version==5 || p.format_version==6 || p.format_version==7){validate_graph_bound_plan(p);return;}
    require(!p.graph,"operator graph on legacy plan");
    if(p.format_version==3){validate_relational_bound_plan(p);return;}
    require(!p.relational,"relational query on legacy bound plan");
    require((p.format_version == 1 || p.format_version == 2) && p.semantic_version == 1, "unsupported format/semantic version");
    bound_validation_detail::validate_source_descriptor(p.source_name,p.source_schema,p.snapshot);
    require(p.nodes.size() == 2 || p.nodes.size() == 3, "unsupported tree shape");
    if (p.format_version == 1) {
        std::function<void(const PlanExpression &, unsigned)> old_expression = [&](const auto &e, unsigned depth) {
            require(depth < 64 && e.kind != BoundExprKind::Decimal, "v1 expression unsupported");
            for (const auto &child : e.children) old_expression(child, depth + 1);
        };
        for (const auto &n : p.nodes) {
            if (n.predicate) old_expression(*n.predicate, 0);
            for (const auto &o : n.outputs) old_expression(o.expression, 0);
        }
    }
    for (const auto &n : p.nodes) if (n.kind != BoundNodeKind::AggregateSet)
        require(!n.group && n.aggregates.empty() && !n.having, "aggregation metadata on non-aggregate node");
    const auto &scan = p.nodes.front();
    require(scan.kind == BoundNodeKind::Scan && scan.id == 1 && !scan.input && !scan.predicate && scan.outputs.empty(), "invalid scan");
    for (size_t i = 1; i < p.nodes.size(); ++i) {
        const auto &n = p.nodes[i];
        require(n.id == i + 1 && n.input == i, "invalid edge or node ID");
        if (i + 1 < p.nodes.size()) {
            require(n.kind == BoundNodeKind::Filter && n.predicate && n.outputs.empty(), "invalid filter");
            require(bind_expression(*n.predicate, p.source_schema,0,true)->type == DataType{TypeKind::Boolean}, "filter is not boolean");
        } else if (p.format_version == 2) {
            require(n.kind == BoundNodeKind::AggregateSet && !n.predicate, "v2 requires aggregate root");
            validate_bound_aggregation(n, p.source_schema);
        } else {
            require((n.kind == BoundNodeKind::Project || n.kind == BoundNodeKind::Aggregate) && !n.predicate, "invalid root");
            require(!n.outputs.empty() && n.outputs.size() <= 10000, "output count");
            require(n.kind != BoundNodeKind::Aggregate || n.outputs.size() == 1, "v1 supports one SUM only");
            Schema output;
            for (const auto &o : n.outputs) {
                const auto e = bind_expression(o.expression, p.source_schema,0,true);
                require(o.expression.kind == BoundExprKind::Column, "v1 output/aggregate requires column");
                const bool sum = n.kind == BoundNodeKind::Aggregate;
                require(!sum || sum_input(e->type), "SUM input unsupported");
                require(o.field.type == (sum ? DataType{TypeKind::Decimal, 38, 0} : e->type), "output type mismatch");
                require(o.field.nullable == (sum || e->nullable), "output nullability mismatch");
                output.push_back(o.field);
            }
            validate_schema(output);
        }
    }
}
std::string encode_bound_plan(const BoundPlan &p) {
    require(!p.native_analysis_only,"native analysis template cannot be encoded as executable plan");
    if (p.native_query) {
        if(p.native_query_version>=2){validate_bound_plan(p);std::ostringstream out;
            out<<"CSPARK_NATIVE_QUERY "<<p.native_query_version<<' '<<std::quoted((p.native_query_version>=9 && p.native_query_version<=23)?encode_native_composition(p):encode_relational_bound_plan(p));return out.str();}
        validate_bound_plan(p); auto value = p; value.native_query = false;
        std::ostringstream out; out << "CSPARK_NATIVE_QUERY 1 " << std::quoted(encode_bound_plan(value)); return out.str();
    }
    if(p.format_version==4 || p.format_version==5 || p.format_version==6 || p.format_version==7)return encode_graph_bound_plan(p);
    if(p.format_version==3)return encode_relational_bound_plan(p);
    validate_bound_plan(p); std::ostringstream out;
    out << "CSPARK_BOUND_PLAN " << p.format_version << "\nsemantics " << p.semantic_version << "\nsource " << std::quoted(p.source_name)
        << "\nsnapshot " << bool(p.snapshot);
    if (p.snapshot) { const auto &s = *p.snapshot; out << ' ' << std::quoted(s.table_id) << ' ' << s.catalog_revision << ' ' << std::quoted(s.metadata_uri) << ' ' << s.snapshot_id; }
    out << "\nschema " << p.source_schema.size() << '\n';
    const auto output_field = [&](const ColumnField &f) { out << "field " << f.id << ' ' << std::quoted(f.name) << ' '; write_type(out, f.type); out << ' ' << f.nullable << '\n'; };
    for (const auto &f : p.source_schema) output_field(f);
    out << "nodes " << p.nodes.size() << '\n';
    for (const auto &n : p.nodes) {
        out << "node " << n.id << ' ' << node_name(n.kind) << ' ' << n.input << '\n';
        if (n.predicate) write_expr(out, *n.predicate);
        if (n.kind == BoundNodeKind::AggregateSet) {
            out << "group " << bool(n.group) << '\n';
            if (n.group) { output_field(n.group->field); write_expr(out, n.group->expression); }
            out << "aggregates " << n.aggregates.size() << '\n';
            for (const auto &a : n.aggregates) {
                out << "aggregate " << bound_aggregate_name(a.function) << '\n';
                output_field(a.field); out << "argument " << bool(a.argument) << '\n';
                if (a.argument) write_expr(out, *a.argument);
            }
            out << "having " << bool(n.having) << '\n';
            if (n.having) write_expr(out, *n.having);
        }
        out << "outputs " << n.outputs.size() << '\n';
        for (const auto &o : n.outputs) { output_field(o.field); write_expr(out, o.expression); }
    }
    out << "end\n"; return out.str();
}
BoundPlan decode_bound_plan(const std::string &text) {
    if (text.rfind("CSPARK_NATIVE_QUERY", 0) == 0) {
        require(text.size() <= 4 * 1024 * 1024 && text.find('\0') == std::string::npos, "native Query envelope limit/NUL");
        std::istringstream in(text); std::string magic, version; in >> magic >> version;
        require(magic == "CSPARK_NATIVE_QUERY" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5" || version == "6" || version == "7" || version == "8" || version == "9" || version == "10" || version == "11" || version == "12" || version == "13" || version == "14" || version == "15" || version == "16" || version == "17" || version == "18" || version == "19" || version == "20" || version == "21" || version == "22" || version == "23"), "native Query envelope version");
        const auto payload = wire_text::quoted(in); wire_text::finish(in);
        if(version=="9" || version=="10" || version=="11" || version=="12" || version=="13" || version=="14" || version=="15" || version=="16" || version=="17" || version=="18" || version=="19" || version=="20" || version=="21" || version=="22" || version=="23"){auto result=decode_native_composition(payload);require(result.native_query_version==std::stoul(version),"native composition envelope version mismatch");return result;}
        if(version=="2" || version=="3" || version=="4" || version=="5" || version=="6" || version=="7" || version=="8"){
            require(payload.rfind(version=="8"?"CSPARK_NATIVE_VALUES 7":version=="7"?"CSPARK_NATIVE_VALUES 6":version=="6"?"CSPARK_NATIVE_VALUES 5":version=="5"?"CSPARK_NATIVE_VALUES 4":version=="4"?"CSPARK_NATIVE_VALUES 3":version=="2"?"CSPARK_NATIVE_VALUES 1":"CSPARK_NATIVE_VALUES 2",0)==0,"native Query v2 value format");
            return decode_relational_bound_plan(payload);
        }
        require(payload.rfind("CSPARK_BOUND_PLAN 3", 0) == 0, "native Query requires flat value description");
        auto result = decode_bound_plan(payload); result.native_query = true; validate_bound_plan(result); return result;
    }
    require(text.size() <= 4 * 1024 * 1024, "protocol exceeds 4 MiB"); Reader r(text); BoundPlan p;
    r.tag("CSPARK_BOUND_PLAN"); p.format_version = r.number(); if(p.format_version==3)return decode_relational_bound_plan(text);
    if(p.format_version==4 || p.format_version==5 || p.format_version==6 || p.format_version==7)return decode_graph_bound_plan(text);
    r.tag("semantics"); p.semantic_version = r.number();
    require((p.format_version == 1 || p.format_version == 2) && p.semantic_version == 1, "unsupported format/semantics");
    r.tag("source"); p.source_name = r.text(); r.tag("snapshot");
    if (r.number(1)) { SourceSnapshot s; s.table_id = r.text(); s.catalog_revision = r.number(INT64_MAX); s.metadata_uri = r.text(); s.snapshot_id = r.number(INT64_MAX); p.snapshot = s; }
    const auto read_field = [&]() { r.tag("field"); ColumnField f; f.id = r.number(); f.name = r.text(); f.type = r.type(); f.nullable = r.number(1); return f; };
    r.tag("schema"); auto count = r.number(10000); for (size_t i = 0; i < count; ++i) p.source_schema.push_back(read_field());
    r.tag("nodes"); count = r.number(3);
    for (size_t i = 0; i < count; ++i) {
        r.tag("node"); BoundPlanNode n; n.id = r.number(); const auto name = r.word(); bool found = false;
        for (unsigned k = 0; k <= static_cast<unsigned>(BoundNodeKind::AggregateSet); ++k)
            if (name == node_name(static_cast<BoundNodeKind>(k))) { n.kind = static_cast<BoundNodeKind>(k); found = true; }
        require(found, "unknown node"); n.input = r.number();
        if (n.kind == BoundNodeKind::Filter) n.predicate = r.expression();
        if (n.kind == BoundNodeKind::AggregateSet) {
            require(p.format_version == 2, "aggregate requires v2");
            r.tag("group");
            if (r.number(1)) { auto f = read_field(); n.group = PlanOutput{f, r.expression()}; }
            r.tag("aggregates"); auto aggregate_count = r.number(10000);
            for (size_t j = 0; j < aggregate_count; ++j) {
                r.tag("aggregate"); const auto function = r.word(); PlanAggregate a; bool known = false;
                for (unsigned k = 0; k <= static_cast<unsigned>(BoundAggregateFunction::Max); ++k)
                    if (function == bound_aggregate_name(static_cast<BoundAggregateFunction>(k))) {
                        a.function = static_cast<BoundAggregateFunction>(k); known = true;
                    }
                require(known, "unknown aggregate function"); a.field = read_field(); r.tag("argument");
                if (r.number(1)) a.argument = r.expression();
                n.aggregates.push_back(std::move(a));
            }
            r.tag("having"); if (r.number(1)) n.having = r.expression();
        }
        r.tag("outputs"); auto outputs = r.number(10000);
        for (size_t j = 0; j < outputs; ++j) { auto f = read_field(); n.outputs.push_back({f, r.expression()}); }
        p.nodes.push_back(std::move(n));
    }
    r.tag("end"); r.in >> std::ws; require(r.in.eof(), "trailing protocol data"); validate_bound_plan(p); return p;
}
BoundPlan read_bound_plan(const std::filesystem::path &path) {
    require(std::filesystem::file_size(path) <= 4 * 1024 * 1024, "plan file exceeds 4 MiB");
    std::ifstream in(path); require(bool(in), "cannot read file");
    std::string text{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()}; return decode_bound_plan(text);
}
} // namespace cspark
