#include "cspark/plan/bound_plan.hpp"
#include "bound_aggregation.hpp"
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
bool integral(const DataType &t) { return t == DataType{} || t == DataType{TypeKind::Integer}; }
bool sum_input(const DataType &t) {
    return integral(t) || (t.kind == TypeKind::Decimal && t.scale == 0);
}
Expression bind(const PlanExpression &e, const Schema &schema, unsigned depth = 0) {
    require(depth < 64, "expression too deep");
    type_sql(e.type);
    std::vector<Expression> args;
    for (const auto &child : e.children) args.push_back(bind(child, schema, depth + 1));
    const auto arity = [&](size_t n) { require(args.size() == n, "wrong expression arity"); };
    Expression result;
    if (e.kind == BoundExprKind::Column) {
        arity(0); require(e.value.empty(), "column carries literal/operator");
        const auto &f = field(schema, e.field_id);
        result = bind_column(1, "s", schema, f.name);
    } else {
        require(e.field_id == 0, "non-column carries field ID");
        switch (e.kind) {
        case BoundExprKind::Integer: {
            arity(0); require(integral(e.type), "integer literal type");
            int64_t number = 0;
            auto parsed = std::from_chars(e.value.data(), e.value.data() + e.value.size(), number);
            require(parsed.ec == std::errc{} && parsed.ptr == e.value.data() + e.value.size(), "invalid integer literal");
            require(e.type.kind != TypeKind::Integer || (number >= INT32_MIN && number <= INT32_MAX), "INTEGER overflow");
            result = std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Integer, e.type, false, 0, 0, {}, {}, number, {}});
            break;
        }
        case BoundExprKind::Null: arity(0); require(e.value.empty(), "NULL carries value"); result = null_expression(e.type); break;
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
                (args[0]->type == DataType{TypeKind::Date} && args[1]->type == args[0]->type), "unsupported comparison semantics");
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
    case BoundExprKind::Decimal:return "decimal"; }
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
    DataType type() { DataType t{static_cast<TypeKind>(number(5)), static_cast<uint32_t>(number(38)), static_cast<uint32_t>(number(38))}; type_sql(t); return t; }
    PlanExpression expression(unsigned depth = 0) {
        require(depth < 64 && ++expression_count <= 10000, "expression limit"); tag("expr"); auto name = word();
        PlanExpression e; bool found = false;
        for (unsigned i = 0; i <= static_cast<unsigned>(BoundExprKind::Decimal); ++i)
            if (name == expr_name(static_cast<BoundExprKind>(i))) { e.kind = static_cast<BoundExprKind>(i); found = true; }
        require(found, "unknown expression"); e.type = type(); e.field_id = number(); e.value = text();
        auto count = number(10000); for (size_t i = 0; i < count; ++i) e.children.push_back(expression(depth + 1)); return e;
    }
};
}
Expression bind_bound_expression(const PlanExpression &expression, const Schema &schema) { return bind(expression, schema); }
void validate_bound_plan(const BoundPlan &p) {
    require((p.format_version == 1 || p.format_version == 2) && p.semantic_version == 1, "unsupported format/semantic version");
    require(!p.source_name.empty() && p.source_name.size() <= 16384 && p.source_name.find('\0') == std::string::npos, "invalid source name");
    validate_schema(p.source_schema);
    if (p.snapshot) {
        require(!p.snapshot->table_id.empty() && p.snapshot->table_id.size() <= 16384 &&
            p.snapshot->table_id.find('\0') == std::string::npos && !p.snapshot->metadata_uri.empty() &&
            p.snapshot->metadata_uri.size() <= 16384 && p.snapshot->metadata_uri.find('\0') == std::string::npos &&
            p.snapshot->catalog_revision > 0 && p.snapshot->snapshot_id >= 0, "invalid pinned snapshot");
    }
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
            require(bind(*n.predicate, p.source_schema)->type == DataType{TypeKind::Boolean}, "filter is not boolean");
        } else if (p.format_version == 2) {
            require(n.kind == BoundNodeKind::AggregateSet && !n.predicate, "v2 requires aggregate root");
            validate_bound_aggregation(n, p.source_schema);
        } else {
            require((n.kind == BoundNodeKind::Project || n.kind == BoundNodeKind::Aggregate) && !n.predicate, "invalid root");
            require(!n.outputs.empty() && n.outputs.size() <= 10000, "output count");
            require(n.kind != BoundNodeKind::Aggregate || n.outputs.size() == 1, "v1 supports one SUM only");
            Schema output;
            for (const auto &o : n.outputs) {
                const auto e = bind(o.expression, p.source_schema);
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
    require(text.size() <= 4 * 1024 * 1024, "protocol exceeds 4 MiB"); Reader r(text); BoundPlan p;
    r.tag("CSPARK_BOUND_PLAN"); p.format_version = r.number(); r.tag("semantics"); p.semantic_version = r.number();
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
ExecutionPlan lower_bound_plan(const BoundPlan &p, const TableCatalog &sources, uint32_t partitions) {
    validate_bound_plan(p); auto it = sources.find(p.source_name); require(it != sources.end(), "unresolved source");
    const auto &source = it->second;
    require(bool(source.snapshot) == bool(p.snapshot), "source snapshot mode mismatch");
    if (p.snapshot) {
        const auto &a = *p.snapshot, &b = *source.snapshot;
        require(a.table_id == b.table_id && a.catalog_revision == b.catalog_revision && a.snapshot_id == b.snapshot_id && a.metadata_uri == b.metadata_uri, "stale source snapshot");
    }
    require(source.schema.size() == p.source_schema.size(), "source schema width mismatch");
    for (const auto &f : p.source_schema) {
        const auto &actual = field(source.schema, f.id);
        require(actual.name == f.name && actual.type == f.type && (!actual.nullable || f.nullable), "stale source field");
    }
    if (p.format_version == 2) return lower_bound_aggregation(p, source, partitions);
    LogicalPlan logical; auto definition = source; definition.schema = p.source_schema;
    logical.relations.push_back({1, p.source_name, "s", std::move(definition)});
    if (p.nodes.size() == 3) logical.filter = bind(*p.nodes[1].predicate, p.source_schema);
    const auto &root = p.nodes.back();
    for (const auto &o : root.outputs) {
        logical.projections.push_back({o.field.name, bind(o.expression, p.source_schema), root.kind == BoundNodeKind::Aggregate ? AggregateFunction::Sum : AggregateFunction::None});
        logical.output_schema.push_back(o.field);
    }
    auto result = lower_logical_plan(logical, partitions);
    // Global SUM uses one consumer, not one consumer per hash bucket. This also
    // preserves exactly one NULL row for a globally empty source.
    if (root.kind == BoundNodeKind::Aggregate) {
        auto &maps = result.stages[0]; maps.operation = TaskOperation::ScanProject; maps.partition_key.clear();
        auto &reduce = result.stages[1]; reduce.tasks.clear();
        reduce.dataset_input = DatasetInputKind::Gather;
        PlanTask task{0, {}, 0, 0};
        for (const auto &producer : maps.tasks) task.inputs.push_back({{}, ProducerPartition{0, producer.id, 0}});
        reduce.tasks.push_back(std::move(task));
        result.partition_rule = PartitionRule::FileRoundRobin;
        // DuckDB stores DECIMAL(38,0) in signed HUGEINT. A SUM can fit that
        // backing integer while exceeding the declared 38-digit decimal range;
        // an identity DECIMAL cast does not check that narrower boundary.
        const auto checked_sum = [](const std::string &sql, const std::string &column, bool partial) {
            const auto name = sql_identifier(column);
            const auto limit = "CAST('" + std::string(38, '9') + "' AS DECIMAL(38,0))";
            return "SELECT " + std::string(partial ? "__key, " : "") + "CASE WHEN " + name + " > " + limit +
                " OR " + name + " < -" + limit + " THEN error('SUM exceeds DECIMAL(38,0)') ELSE " + name +
                " END AS " + name + " FROM (" + sql + ") checked_sum";
        };
        maps.local_sql = checked_sum(maps.local_sql, "__value", true);
        reduce.local_sql = checked_sum(reduce.local_sql, root.outputs.front().field.name, false);
    }
    validate_plan(result); return result;
}
} // namespace cspark
