#include "adapter.hpp"
#include "lemo/duckdb/types.hpp"

#include <duckdb/common/string_util.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/statement/explain_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/planner.hpp>
#include <algorithm>
#include <set>

namespace lemo::duckdb_frontend {
namespace {
namespace d = duckdb;
using E = ExpressionKind;
using C = d::ExpressionClass;
using T = d::ExpressionType;
using Op = d::LogicalOperatorType;

void require(bool condition, const std::string &message) {
    if (!condition) throw std::invalid_argument("DuckDB frontend: " + message);
}

// Check syntax before binding. Even a SELECT may request external data, extension
// loading or arbitrary statements through a table/scalar function.
void check_expression(const d::ParsedExpression &expr, unsigned depth) {
    require(depth < 60, "expression too deep");
    switch (expr.GetExpressionClass()) {
    case C::COLUMN_REF:
    case C::CONSTANT:
    case C::COMPARISON:
    case C::CONJUNCTION:
    case C::CAST:
    case C::TYPE:
        break;
    case C::STAR: {
        const auto &star = expr.Cast<d::StarExpression>();
        require(!star.IsColumns() && !star.Expression() && star.ReplaceList().empty(), "unsupported star modifier");
        break;
    }
    case C::OPERATOR:
        require(expr.GetExpressionType() == T::OPERATOR_IS_NULL || expr.GetExpressionType() == T::OPERATOR_IS_NOT_NULL,
                "unsupported operator");
        break;
    case C::FUNCTION: {
        const auto &fn = expr.Cast<d::FunctionExpression>();
        static const std::set<std::string> allowed{"+", "-", "*", "/", "count", "count_star", "sum", "min", "max", "avg"};
        require(fn.GetQualifiedName().Schema().empty() && fn.GetQualifiedName().Catalog().empty() &&
                allowed.count(d::StringUtil::Lower(fn.FunctionName().GetIdentifierName())) &&
                !fn.ExportState() && !fn.Filter() && (!fn.OrderBy() || fn.OrderBy()->orders.empty()),
                "unsupported function " + fn.FunctionName().GetIdentifierName());
        break;
    }
    default: throw std::invalid_argument("DuckDB frontend: unsupported expression");
    }
    d::ParsedExpressionIterator::EnumerateChildren(expr, [depth](const d::ParsedExpression &child) {
        check_expression(child, depth + 1);
    });
}

d::DuckDB &binding_database() {
    static d::DuckDB db(nullptr, [] {
        static d::DBConfig config;
        config.options.maximum_threads = 1;
        for (const auto *key : {"enable_external_access", "autoload_known_extensions", "autoinstall_known_extensions"})
            config.SetOptionByName(d::Identifier(key), d::Value::BOOLEAN(false));
        return &config;
    }());
    return db;
}

void install_source(d::Connection &connection, d::BaseTableRef &ref, const ResolveSource &resolve,
                    const std::string &managed_schema, NativeQuery &query, NativeQueryBlock &block) {
    const auto &path = ref.GetQualifiedName();
    require(!ref.at_clause && !ref.sample && ref.column_name_alias.empty() &&
            path.Catalog().empty(), "expected one registered source name");
    auto name = ref.Table().GetIdentifierName();
    if (managed_schema.empty()) {
        require(path.Schema().empty(), "expected one registered source name");
    } else {
        // Only the configured namespace may supply the managed source prefix.
        require(path.Schema().empty() || path.Schema().GetIdentifierName() == managed_schema,
                "schema is not authorized");
        require(!name.empty() && name.size() < 64 &&
                name.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789_") == std::string::npos,
                "invalid managed table name");
        name = "managed:" + managed_schema + ":" + name;
    }
    auto source = resolve(name);
    validate_source_binding(source);
    require(source.source_name == name && source.snapshot.has_value(), "expected matching fixed Catalog source");
    if (ref.alias.empty()) ref.alias = ref.Table();
    const auto alias = ref.alias.GetIdentifierName();
    // A connection-local, empty schema placeholder. Never execute user SQL,
    // register a file replacement scan, or persist a second table catalog.
    std::string ddl = "CREATE TEMP TABLE __lemo_input (";
    for (const auto &field : source.source_schema) {
        if (&field != &source.source_schema.front()) ddl += ", ";
        ddl += sql_identifier(field.name) + " " + decode_duckdb_type(field.type).ToString();
    }
    auto created = connection.Query(ddl + ")");
    if (created->HasError()) created->ThrowError();
    ref.SetQualifiedName({}, {}, d::Identifier("__lemo_input"));
    TableDefinition table({}, source.source_schema);
    table.snapshot = source.snapshot;
    query.relational->relations.push_back({1, name, alias, std::move(table)});
    auto &input = block.inputs.emplace_back();
    input.source = 1;
    input.alias = alias;
    input.schema = std::move(source.source_schema);
    block.joins.push_back({1, 0, 0, NativeJoinKind::Inner, {}});
    block.join_root = 1;
}

Expression constant(const d::Value &value, LogicalType type) {
    if (value.IsNull()) return null_expression(type);
    BoundExpression result{E::Integer, type, false, 0, 0, {}, {}, 0, {}};
    using Id = LogicalTypeId;
    switch (type.kind) {
    case Id::TinyInt: case Id::SmallInt: case Id::Integer: case Id::BigInt:
        result.integer = value.GetValue<int64_t>();
        break;
    case Id::Boolean:
        result.kind = E::BooleanLiteral;
        result.integer = value.GetValue<bool>();
        break;
    case Id::Varchar:
        result.kind = E::TextLiteral;
        result.name = value.GetValue<std::string>();
        break;
    case Id::Decimal:
        result.kind = E::DecimalLiteral;
        result.name = value.ToString();
        break;
    case Id::Double:
        result.kind = E::DoubleLiteral;
        result.name = value.ToString();
        break;
    default: throw std::invalid_argument("DuckDB frontend: unsupported literal type");
    }
    return std::make_shared<const BoundExpression>(std::move(result));
}

Expression operation(E kind, LogicalType type, std::vector<Expression> children, std::string name = {}) {
    const bool nullable = kind != E::IsNull && kind != E::IsNotNull &&
        std::any_of(children.begin(), children.end(), [](const auto &e) { return e->nullable; });
    return std::make_shared<const BoundExpression>(BoundExpression{
        kind, type, nullable, 0, 0, {}, std::move(name), 0, std::move(children)});
}

// Consume the unoptimized, bound tree while the Binder and its catalog
// objects are alive. Only owned values leave this translation unit.
class Adapter {
public:
    explicit Adapter(NativeQueryBlock &block) : block_(block) {}

    void convert(d::LogicalOperator &op) {
        require(op.children.size() <= 1, "unsupported multi-input operator");
        if (!op.children.empty()) convert(*op.children.front());
        switch (op.type) {
        case Op::LOGICAL_DUMMY_SCAN:
            require(block_.inputs.empty(), "missing bound scan");
            break;
        case Op::LOGICAL_GET:
            require(!scan_ && block_.inputs.size() == 1, "unexpected scan");
            scan_ = &op.Cast<d::LogicalGet>();
            break;
        case Op::LOGICAL_FILTER: {
            require(!aggregate_ && !projection_, "unsupported post-aggregation filter");
            auto predicates = expressions(op.expressions);
            require(!predicates.empty() && !block_.filter, "invalid filter");
            block_.filter = predicates.size() == 1 ? predicates.front() :
                operation(E::And, {LogicalTypeId::Boolean}, std::move(predicates));
            break;
        }
        case Op::LOGICAL_AGGREGATE_AND_GROUP_BY:
            aggregate(op.Cast<d::LogicalAggregate>());
            break;
        case Op::LOGICAL_PROJECTION:
            outputs_ = expressions(op.expressions);
            projection_ = &op.Cast<d::LogicalProjection>();
            break;
        case Op::LOGICAL_ORDER_BY:
            for (const auto &key : op.Cast<d::LogicalOrder>().orders) {
                require((key.type == d::OrderType::ASCENDING || key.type == d::OrderType::DESCENDING) &&
                        (key.null_order == d::OrderByNullType::NULLS_FIRST || key.null_order == d::OrderByNullType::NULLS_LAST),
                        "unresolved sort order");
                block_.order.push_back({expression(*key.expression), key.type == d::OrderType::DESCENDING,
                                        key.null_order == d::OrderByNullType::NULLS_FIRST});
            }
            break;
        case Op::LOGICAL_LIMIT: {
            const auto &limit = op.Cast<d::LogicalLimit>();
            block_.has_slice = true;
            block_.limit = slice(limit.limit_val);
            block_.offset = slice(limit.offset_val).value_or(0);
            break;
        }
        default: throw std::invalid_argument("DuckDB frontend: unsupported logical operator " + op.GetName());
        }
    }

    void finish(const d::vector<d::Identifier> &names) {
        require(projection_ && names.size() == outputs_.size() && (scan_ != nullptr) == !block_.inputs.empty(),
                "unexpected result layout");
        for (size_t i = 0; i < names.size(); ++i) {
            const auto &name = names[i].GetIdentifierName();
            const auto &value = outputs_[i];
            block_.projections.push_back({name, value});
            block_.output_schema.push_back({static_cast<uint32_t>(i + 1), name, value->type, value->nullable});
        }
    }

private:
    static std::optional<uint64_t> slice(const d::BoundLimitNode &node) {
        if (node.Type() == d::LimitNodeType::UNSET) return {};
        require(node.Type() == d::LimitNodeType::CONSTANT_VALUE, "expected constant LIMIT/OFFSET");
        return node.GetConstantValue();
    }

    void aggregate(const d::LogicalAggregate &op) {
        require(!aggregate_ && op.grouping_sets.size() <= 1 && op.grouping_functions.empty(),
                "unsupported grouping sets");
        block_.aggregation = true;
        block_.groups = expressions(op.groups);
        for (const auto &entry : op.expressions) {
            const auto &call = entry->Cast<d::BoundAggregateExpression>();
            require(!call.IsDistinct() && !call.GetFilter() && !call.GetOrderBys(), "unsupported aggregate modifier");
            auto name = call.Function().GetName().GetIdentifierName();
            if (name == "count" && call.GetChildren().empty()) name = "count_star";
            // The existing public integer SUM contract exposes exact DECIMAL(38,0).
            const auto type = name == "sum" && call.GetReturnType() == d::LogicalType::HUGEINT
                ? LogicalType{LogicalTypeId::Decimal, 38, 0} : encode_duckdb_type(call.GetReturnType());
            block_.aggregates.push_back({name, type, expressions(call.GetChildren()), false, {}});
        }
        aggregate_ = &op;
    }

    Expression column(const d::BoundColumnRefExpression &ref) const {
        const auto &binding = ref.Binding();
        const auto index = binding.column_index.GetIndex();
        require(!ref.Depth(), "unexpected correlated column");
        if (projection_ && binding.table_index == projection_->table_index) return outputs_.at(index);
        if (aggregate_ && binding.table_index == aggregate_->group_index) return block_.groups.at(index);
        if (aggregate_ && binding.table_index == aggregate_->aggregate_index) {
            const auto &call = block_.aggregates.at(index);
            return std::make_shared<const BoundExpression>(BoundExpression{
                E::Scalar, call.type, call.function != "count" && call.function != "count_star", 0, 0, {},
                "__lemo_native_aggregate", static_cast<int64_t>(index + 1), {}});
        }
        require(scan_ && binding.table_index == scan_->table_index, "unbound input");
        const auto &id = scan_->GetColumnIds().at(index);
        require(!id.IsVirtualColumn() && id.HasPrimaryIndex() && !id.HasChildren(), "unsupported input column");
        const auto &input = block_.inputs.front();
        const auto &field = input.schema.at(id.GetPrimaryIndex());
        require(ref.GetReturnType() == decode_duckdb_type(field.type), "input type mismatch");
        return bind_column(1, input.alias, input.schema, field.name);
    }

    std::vector<Expression> expressions(const d::vector<d::unique_ptr<d::Expression>> &children) const {
        std::vector<Expression> result;
        for (const auto &child : children) result.push_back(expression(*child));
        return result;
    }

    Expression expression(const d::Expression &expr) const {
        if (expr.GetExpressionClass() == C::BOUND_COLUMN_REF)
            return column(expr.Cast<d::BoundColumnRefExpression>());
        const auto type = encode_duckdb_type(expr.GetReturnType());
        const auto op = expr.GetExpressionType();
        switch (expr.GetExpressionClass()) {
        case C::BOUND_CONSTANT: return constant(expr.Cast<d::BoundConstantExpression>().GetValue(), type);
        case C::BOUND_CONJUNCTION:
            return operation(op == T::CONJUNCTION_AND ? E::And : E::Or, type,
                             expressions(expr.Cast<d::BoundConjunctionExpression>().GetChildren()));
        case C::BOUND_OPERATOR:
            require(op == T::OPERATOR_IS_NULL || op == T::OPERATOR_IS_NOT_NULL, "unsupported unary operation");
            return operation(op == T::OPERATOR_IS_NULL ? E::IsNull : E::IsNotNull, type,
                             expressions(expr.Cast<d::BoundOperatorExpression>().GetChildren()));
        case C::BOUND_FUNCTION: {
            const auto &fn = expr.Cast<d::BoundFunctionExpression>();
            if (d::BoundCastExpression::IsCast(expr)) {
                require(!d::BoundCastExpression::IsTryCast(fn), "unsupported TRY_CAST");
                const auto &child = d::BoundCastExpression::Child(fn);
                if (child.GetExpressionClass() == C::BOUND_CONSTANT &&
                    child.Cast<d::BoundConstantExpression>().GetValue().IsNull()) return null_expression(type);
                return cast_expression(expression(child), type);
            }
            auto args = expressions(fn.GetChildren());
            static const std::map<T, std::string> comparisons{
                {T::COMPARE_EQUAL, "="}, {T::COMPARE_NOTEQUAL, "<>"}, {T::COMPARE_LESSTHAN, "<"},
                {T::COMPARE_GREATERTHAN, ">"}, {T::COMPARE_LESSTHANOREQUALTO, "<="}, {T::COMPARE_GREATERTHANOREQUALTO, ">="}};
            if (auto it = comparisons.find(op); it != comparisons.end())
                return operation(E::Compare, type, std::move(args), it->second);
            static const std::map<std::string, E> arithmetic{
                {"+", E::Add}, {"-", E::Subtract}, {"*", E::Multiply}, {"/", E::Divide}};
            const auto &name = fn.Function().GetName().GetIdentifierName();
            auto it = arithmetic.find(name);
            require(it != arithmetic.end() && args.size() == 2, "unsupported bound function " + name);
            return operation(it->second, type, std::move(args));
        }
        default: throw std::invalid_argument("DuckDB frontend: unsupported bound expression");
        }
    }

    NativeQueryBlock &block_;
    const d::LogicalGet *scan_ = nullptr;
    const d::LogicalAggregate *aggregate_ = nullptr;
    const d::LogicalProjection *projection_ = nullptr;
    std::vector<Expression> outputs_;
};
} // namespace

PreparedRead prepare_read(const std::string &sql, const ResolveSource &resolve, const std::string &managed_schema) {
    require(!sql.empty() && sql.size() <= 512 * 1024 && sql.find('\0') == std::string::npos, "invalid SQL size or NUL");
    auto parser = d::Parser::GetBuiltinParser();
    parser.ParseQuery(sql);
    require(parser.statements.size() == 1, "expected one statement");
    auto statement = std::move(parser.statements[0]);
    PreparedRead read;
    if (statement->type == d::StatementType::EXPLAIN_STATEMENT) {
        auto &explain = statement->Cast<d::ExplainStatement>();
        require(explain.explain_type == d::ExplainType::EXPLAIN_STANDARD &&
                explain.format == d::ProfilerPrintFormat::Default(), "expected plain EXPLAIN");
        auto child = std::move(explain.stmt);
        statement = std::move(child);
        read.explain = true;
    }
    require(statement->type == d::StatementType::SELECT_STATEMENT, "only SELECT and EXPLAIN SELECT are supported");
    auto &node = *statement->Cast<d::SelectStatement>().node;
    require(node.type == d::QueryNodeType::SELECT_NODE && node.cte_map.map.empty(), "expected a single SELECT block");
    auto &select = node.Cast<d::SelectNode>();
    require(!select.having && !select.qualify && !select.sample, "unsupported SELECT clause");
    auto &from = select.from_table;
    const bool has_table = from && from->type != d::TableReferenceType::EMPTY_FROM;
    require(!has_table || from->type == d::TableReferenceType::BASE_TABLE, "expected one registered base table");
    d::ParsedExpressionIterator::EnumerateQueryNodeChildren(node,
        [](d::unique_ptr<d::ParsedExpression> &expr) { check_expression(*expr, 0); });
    auto &query = read.query;
    query.native_root = 1;
    query.relational.emplace();
    auto &block = query.native_blocks.emplace_back();
    d::Connection connection(binding_database());
    if (has_table) install_source(connection, from->Cast<d::BaseTableRef>(), resolve, managed_schema, query, block);
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(!!planner.plan, "missing bound plan");
        Adapter adapter(block);
        adapter.convert(*planner.plan);
        adapter.finish(planner.names);
    });
    validate_native_query(query);
    return read;
}
} // namespace lemo::duckdb_frontend
