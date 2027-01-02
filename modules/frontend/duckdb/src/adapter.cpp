#include "adapter.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/projection.hpp"
#include "lemo/duckdb/binding_environment.hpp"

#include <duckdb/catalog/catalog_entry/table_catalog_entry.hpp>
#include <duckdb/common/string_util.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/parser/common_table_expression_info.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/operator_expression.hpp>
#include <duckdb/parser/expression/parameter_expression.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/expression/subquery_expression.hpp>
#include <duckdb/parser/expression/window_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/parser/parser.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/query_node/set_operation_node.hpp>
#include <duckdb/parser/statement/explain_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/tableref/joinref.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_parameter_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/expression/window_range_info.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_any_join.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_limit.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/planner.hpp>
#include <algorithm>
#include <map>
#include <set>
#include <utility>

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

bool supported_scalar(const std::string &name) {
    static const std::set<std::string> names{
        "abs", "round", "substring", "substr", "concat", "lower", "upper", "~~", "!~~"};
    return names.count(name);
}

// Check syntax before binding. Even a SELECT may request external data, extension
// loading or arbitrary statements through a table/scalar function.
void check_expression(const d::ParsedExpression &expr) {
    switch (expr.GetExpressionClass()) {
    case C::COLUMN_REF:
    case C::CONSTANT:
    case C::COMPARISON:
    case C::BETWEEN:
    case C::CONJUNCTION:
    case C::CASE:
    case C::CAST:
    case C::TYPE:
        break;
    case C::STAR: {
        const auto &star = expr.Cast<d::StarExpression>();
        require(!star.IsColumns() && !star.Expression() && star.ReplaceList().empty(), "unsupported star modifier");
        break;
    }
    case C::OPERATOR:
        require(expr.GetExpressionType() == T::GROUPING_FUNCTION ||
                expr.GetExpressionType() == T::COMPARE_IN || expr.GetExpressionType() == T::COMPARE_NOT_IN ||
                expr.GetExpressionType() == T::OPERATOR_IS_NULL || expr.GetExpressionType() == T::OPERATOR_IS_NOT_NULL ||
                expr.GetExpressionType() == T::OPERATOR_NOT || expr.GetExpressionType() == T::OPERATOR_COALESCE,
                "unsupported operator");
        break;
    case C::WINDOW: {
        const auto &win = expr.Cast<d::WindowExpression>();
        static const std::set<std::string> names{
            "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile", "lag", "lead",
            "first_value", "last_value", "nth_value", "count", "count_star", "sum", "min", "max", "avg"};
        require(win.GetQualifiedName().Schema().empty() && win.GetQualifiedName().Catalog().empty() &&
                names.count(d::StringUtil::Lower(win.FunctionName().GetIdentifierName())) &&
                !win.Distinct() && !win.IgnoreNulls() && win.ArgOrders().empty(),
                "unsupported window function or modifier");
        break;
    }
    case C::FUNCTION: {
        const auto &fn = expr.Cast<d::FunctionExpression>();
        static const std::set<std::string> allowed{
            "+", "-", "*", "/", "count", "count_star", "sum", "min", "max", "avg", "stddev_samp"};
        const auto name = d::StringUtil::Lower(fn.FunctionName().GetIdentifierName());
        require(fn.GetQualifiedName().Schema().empty() && fn.GetQualifiedName().Catalog().empty() &&
                (allowed.count(name) || supported_scalar(name)) &&
                !fn.ExportState() && (!fn.OrderBy() || fn.OrderBy()->orders.empty()),
                "unsupported function " + fn.FunctionName().GetIdentifierName());
        break;
    }
    default: throw std::invalid_argument("DuckDB frontend: unsupported expression");
    }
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

std::string source_name(const d::BaseTableRef &ref, const std::string &managed_schema) {
    const auto &path = ref.GetQualifiedName();
    require(!ref.at_clause && path.Catalog().empty(), "expected one registered source name");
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
    return name;
}

NativeJoinKind join_kind(d::JoinType type) {
    switch (type) {
    case d::JoinType::INNER: return NativeJoinKind::Inner;
    case d::JoinType::LEFT: return NativeJoinKind::Left;
    case d::JoinType::RIGHT: return NativeJoinKind::Right;
    case d::JoinType::OUTER: return NativeJoinKind::Full;
    default: throw std::invalid_argument("DuckDB frontend: unsupported join type");
    }
}

struct InputRef {
    std::string placeholder, alias, source;
    uint32_t child = 0;
    bool null_extended = false;
    const d::LogicalGet *scan = nullptr;
    const d::LogicalCTERef *reader = nullptr;
};

struct SubqueryRef {
    d::unique_ptr<d::ParsedExpression> &slot;
    NativeQuerySubqueryKind kind;
    uint32_t child;
};

using CteNames = d::identifier_map_t<uint32_t>;
using Sources = std::map<std::string, SourceBinding>;
using ParsedSlot = d::unique_ptr<d::ParsedExpression>;

struct SelectScope {
    d::unique_ptr<d::SQLStatement> statement;
    std::vector<InputRef> inputs;
    std::vector<SubqueryRef> subqueries;
    std::vector<ParsedSlot *> columns;
    CteNames ctes;
    d::vector<d::Identifier> output_aliases;
    std::set<size_t> untyped_nulls;
    uint32_t parent = 0;
    bool qualify = false;
    bool set_operation = false;
    bool cte = false;
    bool expression_child = false;
};

// Split the statement into child-first native blocks. Bind
// each scope against empty placeholders only after the entire tree is checked.
class Scopes {
public:
    explicit Scopes(const std::string &managed_schema) : managed_schema_(managed_schema) {}

    uint32_t collect(d::unique_ptr<d::SQLStatement> statement, unsigned depth = 0, CteNames visible = {}) {
        require(depth < 32 && ++blocks_ <= 128, "too many or deeply nested SELECT blocks");
        auto &node = *statement->Cast<d::SelectStatement>().node;
        SelectScope scope;
        scope.set_operation = node.type == d::QueryNodeType::SET_OPERATION_NODE;
        require(scope.set_operation || node.type == d::QueryNodeType::SELECT_NODE, "expected non-recursive SELECT");
        // Definitions see the inherited scope and preceding siblings. Sharing
        // one block per definition keeps multiple references and lexical
        // owners distinct from Catalog tables, including in nested queries.
        std::vector<uint32_t> definitions;
        for (auto &entry : node.cte_map.map) {
            auto &cte = *entry.second;
            require(cte.materialized == d::CTEMaterialize::CTE_MATERIALIZE_DEFAULT &&
                    cte.key_targets.empty() && cte.payload_aggregates.empty(), "expected ordinary CTE");
            auto child = d::make_uniq<d::SelectStatement>();
            child->node = std::move(cte.query_node);
            auto id = collect(std::move(child), depth + 1, visible);
            auto &definition = scopes.at(id - 1);
            definition.cte = true;
            definition.output_aliases = std::move(cte.aliases);
            visible[entry.first] = id;
            definitions.push_back(id);
        }
        node.cte_map.map.clear();
        scope.ctes = std::move(visible);
        if (scope.set_operation) {
            collect_set(node.Cast<d::SetOperationNode>(), scope, depth);
        } else {
            auto &select = node.Cast<d::SelectNode>();
            require(!select.sample, "unsupported SELECT sample");
            scope.qualify = !!select.qualify;
            if (select.from_table && select.from_table->type != d::TableReferenceType::EMPTY_FROM)
                collect_from(select.from_table, scope, false, depth);
            for (auto &item : select.select_list) {
                if (item->HasSubquery() && !item->HasAlias()) item->SetAlias(item->GetName());
            }
        }
        d::ParsedExpressionIterator::EnumerateQueryNodeChildren(node,
            [&](ParsedSlot &expr) { collect_expression(expr, scope, depth, 0); });
        require(!scope.set_operation || scope.subqueries.empty(), "subquery in set modifier");
        // Reserve the inner window block before assigning the externally
        // visible ID. CTE and subquery edges always point to the final result.
        if (scope.qualify) {
            require(++blocks_ <= 128, "too many SELECT blocks for QUALIFY");
            scopes.emplace_back();
        }
        const auto owner = static_cast<uint32_t>(scopes.size() + 1);
        for (auto id : definitions) scopes.at(id - 1).parent = owner;
        for (auto &subquery : scope.subqueries) {
            auto &child = scopes.at(subquery.child - 1);
            child.parent = owner;
            child.expression_child = true;
        }
        for (const auto &input : scope.inputs) {
            if (input.child && !scopes.at(input.child - 1).cte) scopes.at(input.child - 1).parent = owner;
        }
        scope.statement = std::move(statement);
        scopes.push_back(std::move(scope));
        return owner;
    }

    std::vector<SelectScope> scopes;
    std::set<std::string> sources;

private:
    void collect_set(d::SetOperationNode &node, SelectScope &scope, unsigned depth) {
        require(node.setop_type != d::SetOperationType::UNION_BY_NAME && node.children.size() >= 2,
                "expected positional set operation");
        // DuckDB flattens consecutive UNIONs. Native set blocks are binary,
        // with ORDER/LIMIT owned only by the original root.
        if (node.children.size() > 2) {
            auto left = d::make_uniq<d::SetOperationNode>();
            left->setop_type = node.setop_type;
            left->setop_all = node.setop_all;
            auto last = std::move(node.children.back());
            node.children.pop_back();
            left->children = std::move(node.children);
            node.children.clear();
            node.children.push_back(std::move(left));
            node.children.push_back(std::move(last));
        }
        for (auto &child : node.children) {
            auto statement = d::make_uniq<d::SelectStatement>();
            statement->node = std::move(child);
            auto &input = scope.inputs.emplace_back();
            input.child = collect(std::move(statement), depth + 1, scope.ctes);
            input.placeholder = "__lemo_input_" + std::to_string(++placeholders_);
            // Reuse DuckDB's set binder for width, types, names and ordinals.
            auto scan = d::make_uniq<d::BaseTableRef>();
            scan->SetQualifiedName({}, {}, d::Identifier(input.placeholder));
            auto branch = d::make_uniq<d::SelectNode>();
            branch->from_table = std::move(scan);
            branch->select_list.push_back(d::make_uniq<d::StarExpression>());
            child = std::move(branch);
        }
    }

    void collect_expression(d::unique_ptr<d::ParsedExpression> &expr, SelectScope &scope,
                            unsigned depth, unsigned expression_depth) {
        require(expression_depth < 60, "expression too deep");
        if (expr->GetExpressionClass() == C::SUBQUERY) {
            auto &sub = expr->Cast<d::SubqueryExpression>();
            NativeQuerySubqueryKind kind;
            if (sub.GetSubqueryType() == d::SubqueryType::ANY) {
                require(sub.GetChild() && sub.GetComparisonType() == T::COMPARE_EQUAL,
                        "expected single-column IN subquery");
                collect_expression(sub.GetChildMutable(), scope, depth, expression_depth + 1);
                kind = NativeQuerySubqueryKind::Any;
            } else {
                const bool scalar = sub.GetSubqueryType() == d::SubqueryType::SCALAR;
                require(!sub.GetChild() && (scalar || sub.GetSubqueryType() == d::SubqueryType::EXISTS),
                        "expected scalar or EXISTS subquery");
                kind = scalar ? NativeQuerySubqueryKind::Scalar : NativeQuerySubqueryKind::Exists;
            }
            auto id = collect(std::move(sub.SubqueryMutable()), depth + 1, scope.ctes);
            scope.subqueries.push_back({expr, kind, id});
            return;
        }
        if (expr->GetExpressionClass() == C::COLUMN_REF) scope.columns.push_back(&expr);
        check_expression(*expr);
        d::ParsedExpressionIterator::EnumerateChildren(*expr, [&](d::unique_ptr<d::ParsedExpression> &child) {
            collect_expression(child, scope, depth, expression_depth + 1);
        });
    }

    void collect_from(d::unique_ptr<d::TableRef> &ref, SelectScope &scope, bool nullable, unsigned depth) {
        using R = d::TableReferenceType;
        require(depth < 64 && !ref->sample && ref->column_name_alias.empty(), "unsupported FROM modifier or depth");
        if (ref->type == R::JOIN) {
            auto &join = ref->Cast<d::JoinRef>();
            const bool regular = join.ref_type == d::JoinRefType::REGULAR &&
                                 (join.condition || !join.using_columns.empty());
            const bool cross = join.ref_type == d::JoinRefType::CROSS && join.type == d::JoinType::INNER &&
                               !join.condition && join.using_columns.empty();
            require((regular || cross || join.ref_type == d::JoinRefType::NATURAL) && ref->alias.empty(),
                    "unsupported JOIN form or alias");
            auto kind = join_kind(join.type);
            collect_from(join.left, scope, nullable || kind == NativeJoinKind::Right || kind == NativeJoinKind::Full,
                         depth + 1);
            collect_from(join.right, scope, nullable || kind == NativeJoinKind::Left || kind == NativeJoinKind::Full,
                         depth + 1);
            return;
        }
        require(scope.inputs.size() < 32, "too many FROM inputs");
        auto &input = scope.inputs.emplace_back();
        if (ref->type == R::SUBQUERY) {
            require(!ref->alias.empty(), "derived table requires an alias");
            input.child = collect(std::move(ref->Cast<d::SubqueryRef>().subquery), depth + 1, scope.ctes);
        } else {
            require(ref->type == R::BASE_TABLE, "expected registered base table");
            auto &base = ref->Cast<d::BaseTableRef>();
            auto cte = scope.ctes.find(base.Table());
            if (cte != scope.ctes.end() && base.GetQualifiedName().Schema().empty() &&
                base.GetQualifiedName().Catalog().empty()) {
                require(!base.at_clause, "unexpected CTE version");
                input.child = cte->second;
            } else {
                require(++tables_ <= 128, "too many table references");
                input.source = source_name(base, managed_schema_);
                sources.insert(input.source);
            }
            if (ref->alias.empty()) ref->alias = base.Table();
        }
        input.alias = ref->alias.GetIdentifierName();
        input.null_extended = nullable;
        input.placeholder = "__lemo_input_" + std::to_string(++placeholders_);
        auto replacement = d::make_uniq<d::BaseTableRef>();
        replacement->alias = ref->alias;
        replacement->SetQualifiedName({}, {}, d::Identifier(input.placeholder));
        ref = std::move(replacement);
    }

    const std::string &managed_schema_;
    unsigned blocks_ = 0, tables_ = 0, placeholders_ = 0;
};

void install_schema(d::Connection &connection, const std::string &name, const LogicalSchema &schema) {
    std::string ddl = "CREATE TEMP TABLE " + name + " (";
    for (const auto &field : schema) {
        if (&field != &schema.front()) ddl += ", ";
        ddl += sql_identifier(field.name) + " " + decode_duckdb_type(field.type).ToString();
    }
    auto created = connection.Query(ddl + ")");
    if (created->HasError()) created->ThrowError();
}

BoundRelation fixed_relation(const InputRef &ref, const Sources &sources, uint32_t id) {
    const auto &source = sources.at(ref.source);
    TableDefinition table({}, source.source_schema);
    table.snapshot = source.snapshot;
    return {id, ref.source, ref.alias, std::move(table)};
}

void add_relation(NativeQuery &query, BoundRelation relation) {
    auto &input = query.native_blocks.back().inputs.emplace_back();
    input.alias = relation.alias;
    input.schema = relation.definition.schema;
    input.source = relation.id;
    query.relational->relations.push_back(std::move(relation));
}

void add_input(const InputRef &ref, const Sources &sources, NativeQuery &query, NativeQueryBlock &block) {
    if (ref.child) {
        auto &input = block.inputs.emplace_back();
        input.alias = ref.alias;
        input.query = ref.child;
        input.schema = query.native_blocks.at(ref.child - 1).output_schema;
    } else {
        add_relation(query, fixed_relation(ref, sources, static_cast<uint32_t>(query.relational->relations.size() + 1)));
    }
}

void install_input(d::Connection &connection, const InputRef &ref, const Sources &sources,
                   NativeQuery &query, NativeQueryBlock &block) {
    add_input(ref, sources, query, block);
    install_schema(connection, ref.placeholder, block.inputs.back().schema);
}

// Keep subquery cardinality and execution with Master. A typed parameter
// lets the parent Binder resolve operators without evaluating a child or
// lowering it into DuckDB's local cross product and cardinality check.
// Client-supplied parameter expressions are rejected during collection.
using SubquerySlots = std::map<std::string, Expression>;

ParsedSlot parameter(SelectScope &scope, SubquerySlots &slots, Expression value) {
    auto id = slots.size() + 1;
    auto name = "__lemo_slot_" + std::to_string(id);
    slots.emplace(name, value);
    auto param = d::make_uniq<d::ParameterExpression>();
    param->IdentifierMutable() = d::Identifier(name);
    scope.statement->named_param_map.emplace(param->Identifier(), id);
    return d::make_uniq<d::CastExpression>(decode_duckdb_type(value->type), std::move(param));
}

// Local resolution remains DuckDB's. Only capture a field when it is
// unambiguously owned by an enclosing expression scope. Never search past
// a derived table or CTE boundary, or through a shadowing table alias.
Expression outer_column(const d::ColumnRefExpression &column, const SelectScope &scope, const Scopes &tree,
                        const Sources &sources, const NativeQuery &query) {
    const auto &parts = column.ColumnNames();
    if (parts.empty() || parts.size() > 2) return {};
    const auto *owner = &scope;
    for (int64_t depth = 0; ; ++depth) {
        Expression match;
        bool qualified = false;
        for (size_t i = 0; i < owner->inputs.size(); ++i) {
            const auto &input = owner->inputs[i];
            if (parts.size() == 2) {
                if (!(parts.front() == input.alias)) continue;
                qualified = true;
            }
            const auto &schema = input.child ? query.native_blocks.at(input.child - 1).output_schema :
                                               sources.at(input.source).source_schema;
            for (const auto &field : schema) {
                if (!(parts.back() == field.name)) continue;
                if (!depth) return {};
                require(!match, "ambiguous outer column " + column.ToString());
                match = std::make_shared<const BoundExpression>(BoundExpression{
                    E::Column, field.type, field.nullable || input.null_extended, static_cast<uint32_t>(i + 1),
                    field.id, input.alias, field.name, 0, {}});
            }
        }
        if (match) return std::make_shared<const BoundExpression>(BoundExpression{
            E::Scalar, match->type, match->nullable, 0, 0, {}, "__lemo_native_outer_ref", depth, {match}});
        if (qualified || !owner->expression_child) return {};
        if (parts.size() == 1) {
            auto &select = owner->statement->Cast<d::SelectStatement>().node->Cast<d::SelectNode>();
            for (const auto &item : select.select_list)
                if (item->HasAlias() && item->GetAlias() == parts.back()) return {};
        }
        // Captures leave the window block through the QUALIFY wrapper.
        if (owner->qualify) ++depth;
        owner = &tree.scopes.at(owner->parent - 1);
    }
}

SubquerySlots install_subqueries(SelectScope &scope, const Scopes &tree, const Sources &sources,
                                  const NativeQuery &query, NativeQueryBlock &block) {
    SubquerySlots slots;
    if (scope.expression_child) {
        for (auto slot : scope.columns) {
            auto value = outer_column((*slot)->Cast<d::ColumnRefExpression>(), scope, tree, sources, query);
            if (!value) continue;
            auto replacement = parameter(scope, slots, value);
            replacement->SetAlias((*slot)->GetName());
            *slot = std::move(replacement);
        }
    }
    for (auto &ref : scope.subqueries) {
        const auto &child = query.native_blocks.at(ref.child - 1);
        const bool exists = ref.kind == NativeQuerySubqueryKind::Exists;
        const bool membership = ref.kind == NativeQuerySubqueryKind::Any;
        require(exists || child.output_schema.size() == 1, "scalar or IN subquery must return exactly one column");
        const auto type = (exists || membership) ? LogicalType{LogicalTypeId::Boolean} : child.output_schema.front().type;
        block.subqueries.push_back({ref.kind, ref.child, {}});
        auto value = std::make_shared<const BoundExpression>(BoundExpression{
            E::Scalar, type, !exists, 0, 0, {}, "__lemo_native_subquery",
            static_cast<int64_t>(block.subqueries.size()), {}});
        auto replacement = parameter(scope, slots, value);
        if (membership) {
            // An IN list would force the left operand to the type of its
            // elements. Preserve the untouched, bound operand inside a
            // Boolean wrapper until membership() applies the ANY rules.
            // This synthetic operator is never executed or sent to Master.
            auto &sub = ref.slot->Cast<d::SubqueryExpression>();
            auto lhs = d::make_uniq<d::OperatorExpression>(T::OPERATOR_IS_NOT_NULL, std::move(sub.GetChildMutable()));
            replacement = d::make_uniq<d::OperatorExpression>(T::COMPARE_IN, std::move(lhs), std::move(replacement));
        }
        replacement->SetAlias(ref.slot->GetAlias());
        ref.slot = std::move(replacement);
    }
    return slots;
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

Expression input_column(const NativeQueryInput &input, uint32_t slot, const LogicalField &field, bool extended) {
    return std::make_shared<const BoundExpression>(BoundExpression{
        E::Column, field.type, field.nullable || extended, slot + 1, field.id, input.alias, field.name, 0, {}});
}

// Public output is available before any wire expression is constructed.
// DuckDB names and types are positional. Nullability belongs to the original
// catalog field even when an alias hides its name or the field is repeated.
LogicalSchema projection_output(const d::Planner &planner, const LogicalSchema &source,
                                const DuckDBProjection &projection, const LogicalSchema *right = nullptr) {
    require(planner.names.size() == projection.width() && planner.types.size() == planner.names.size(),
            "unexpected projection width");
    LogicalSchema output;
    output.reserve(planner.names.size());
    for (size_t i = 0; i < planner.names.size(); ++i) {
        const auto [type, nullable] = projection.output_type(i, source, right);
        if (!projection.grouped())
            require(encode_duckdb_type(planner.types[i]) == type, "projection type mismatch");
        output.push_back({static_cast<uint32_t>(i + 1), planner.names[i].GetIdentifierName(), type, nullable});
    }
    return output;
}

bool can_offer_projection(const d::LogicalOperator &root, const InputRef &input,
                          const DuckDBProjection &projection, bool right = false) {
    // Special encodings and unsupported types must still go through the
    // adapter, even if the optimizer could fold a typed NULL away.
    if (!projection.supports_bound_filter()) return false;
    const auto *node = &root;
    while (!node->children.empty())
        node = (right ? node->children.back() : node->children.front()).get();
    const auto table = node->Cast<d::LogicalGet>().GetTable();
    require(table && table->name.GetIdentifierName() == input.placeholder, "unexpected projection source");
    return true;
}

// Consume the unoptimized, bound tree while the Binder and its catalog
// objects are alive. Only owned values leave this translation unit.
class Adapter {
public:
    Adapter(d::ClientContext &context, NativeQuery &query, std::vector<InputRef> &inputs, const SubquerySlots &slots)
        : context_(context), query_(query), block_(query.native_blocks.back()), inputs_(inputs), slots_(slots) {}

    void convert(d::LogicalOperator &op) {
        if (op.type == Op::LOGICAL_UNION || op.type == Op::LOGICAL_INTERSECT || op.type == Op::LOGICAL_EXCEPT) {
            require(block_.left && block_.right && op.children.size() == 2, "unexpected set operator");
            set_ = &op.Cast<d::LogicalSetOperation>();
            using K = NativeQueryKind;
            if (op.type == Op::LOGICAL_UNION) block_.kind = set_->setop_all ? K::UnionAll : K::UnionDistinct;
            if (op.type == Op::LOGICAL_EXCEPT) block_.kind = set_->setop_all ? K::ExceptAll : K::ExceptDistinct;
            if (op.type == Op::LOGICAL_INTERSECT) block_.kind = set_->setop_all ? K::IntersectAll : K::IntersectDistinct;
            return;
        }
        if (op.type == Op::LOGICAL_GET || op.type == Op::LOGICAL_CTE_REF || op.type == Op::LOGICAL_CROSS_PRODUCT ||
            op.type == Op::LOGICAL_COMPARISON_JOIN || op.type == Op::LOGICAL_ANY_JOIN) {
            block_.join_root = from(op);
            return;
        }
        require(op.children.size() <= 1, "unsupported multi-input operator");
        if (!op.children.empty()) convert(*op.children.front());
        switch (op.type) {
        case Op::LOGICAL_DUMMY_SCAN:
            require(block_.inputs.empty(), "missing bound scan");
            break;
        case Op::LOGICAL_FILTER: {
            auto &filter = window_ ? qualify_ : (aggregate_ ? block_.having : block_.filter);
            auto predicates = expressions(op.expressions);
            require(!projection_ && !predicates.empty() && !filter, "invalid filter");
            filter = predicates.size() == 1 ? predicates.front() :
                operation(E::And, {LogicalTypeId::Boolean}, std::move(predicates));
            break;
        }
        case Op::LOGICAL_AGGREGATE_AND_GROUP_BY:
            aggregate(op.Cast<d::LogicalAggregate>());
            break;
        case Op::LOGICAL_WINDOW:
            window(op.Cast<d::LogicalWindow>());
            break;
        case Op::LOGICAL_PROJECTION:
            outputs_ = expressions(op.expressions);
            projection_ = &op.Cast<d::LogicalProjection>();
            break;
        case Op::LOGICAL_DISTINCT: {
            const auto &distinct = op.Cast<d::LogicalDistinct>();
            if (distinct.distinct_type == d::DistinctType::DISTINCT_ON) {
                require(projection_ && !set_ && !distinct.distinct_targets.empty(), "invalid DISTINCT ON");
                // VisitQueryNode also emits the ordinary ORDER BY above
                // LogicalDistinct. Its copy here must not be applied twice.
                block_.distinct_on = expressions(distinct.distinct_targets);
                break;
            }
            if (set_) {
                // DuckDB represents UNION as DISTINCT over UNION ALL.
                // EXCEPT/INTERSECT also carry their own multiplicity flag.
                require(distinct.distinct_targets.size() == block_.output_schema.size(), "invalid set DISTINCT");
                if (block_.kind == NativeQueryKind::UnionAll) block_.kind = NativeQueryKind::UnionDistinct;
                require(block_.kind == NativeQueryKind::UnionDistinct ||
                        block_.kind == NativeQueryKind::ExceptDistinct ||
                        block_.kind == NativeQueryKind::IntersectDistinct, "unexpected set DISTINCT");
            } else {
                require(projection_ && distinct.distinct_targets.size() == outputs_.size(),
                        "expected DISTINCT over projected columns");
                block_.distinct = true;
            }
            break;
        }
        case Op::LOGICAL_ORDER_BY:
            for (const auto &key : op.Cast<d::LogicalOrder>().orders) block_.order.push_back(order(key));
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

    Expression finish(const d::vector<d::Identifier> &names) {
        require(projection_ && names.size() == outputs_.size() &&
                std::all_of(inputs_.begin(), inputs_.end(), [](const auto &input) { return input.scan || input.reader; }),
                "unexpected result layout");
        for (size_t i = 0; i < names.size(); ++i) {
            const auto &name = names[i].GetIdentifierName();
            const auto &value = outputs_[i];
            block_.projections.push_back({name, value});
            block_.output_schema.push_back({static_cast<uint32_t>(i + 1), name, value->type, value->nullable});
        }
        return qualify_;
    }

private:
    uint32_t from(d::LogicalOperator &op) {
        if (op.type == Op::LOGICAL_CTE_REF) {
            // Checked CTE consumers bind in FROM order. The equality may
            // have been reversed, but the two INNER join inputs have not.
            const auto index = block_.joins.size();
            auto &input = inputs_.at(index);
            require(input.child && !input.reader, "unexpected CTE reader");
            input.reader = &op.Cast<d::LogicalCTERef>();
            block_.joins.push_back({static_cast<uint32_t>(index + 1), 0, 0, NativeJoinKind::Inner, {}});
        } else if (op.type == Op::LOGICAL_GET) {
            auto &scan = op.Cast<d::LogicalGet>();
            auto table = scan.GetTable();
            require(table && op.children.empty(), "unexpected scan");
            // DuckDB may normalize RIGHT to LEFT by swapping children. Match
            // the unique placeholder, never the traversal order or SQL alias.
            auto it = std::find_if(inputs_.begin(), inputs_.end(), [&](const auto &input) {
                return input.placeholder == table->name.GetIdentifierName();
            });
            require(it != inputs_.end() && !it->scan, "unexpected input table");
            it->scan = &scan;
            auto id = static_cast<uint32_t>(it - inputs_.begin() + 1);
            block_.joins.push_back({id, 0, 0, NativeJoinKind::Inner, {}});
        } else if (op.type == Op::LOGICAL_CROSS_PRODUCT) {
            // NativeQuery requires a predicate on every non-leaf join.
            // ON TRUE leaves the enclosing WHERE intact for the optimizer.
            require(op.children.size() == 2, "unexpected cross product arity");
            const auto left = from(*op.children[0]);
            const auto right = from(*op.children[1]);
            block_.joins.push_back({0, left, right, NativeJoinKind::Inner,
                                    constant(d::Value::BOOLEAN(true), {LogicalTypeId::Boolean})});
        } else {
            require(op.children.size() == 2 &&
                    (op.type == Op::LOGICAL_COMPARISON_JOIN || op.type == Op::LOGICAL_ANY_JOIN),
                    "unsupported bound join");
            std::vector<Expression> predicates;
            auto child = [&](d::LogicalOperator &side) {
                if (side.type != Op::LOGICAL_FILTER) return from(side);
                // The binder can push single-side ON conjuncts into the child.
                // Keep them at this join, never in the block's WHERE filter.
                require(side.children.size() == 1, "unexpected join filter");
                auto id = from(*side.children.front());
                for (const auto &predicate : side.expressions) predicates.push_back(expression(*predicate));
                return id;
            };
            const auto left = child(*op.children[0]);
            const auto right = child(*op.children[1]);
            NativeJoinKind kind;
            if (op.type == Op::LOGICAL_COMPARISON_JOIN) {
                auto &join = op.Cast<d::LogicalComparisonJoin>();
                kind = join_kind(join.join_type);
                auto condition = d::JoinCondition::CreateExpression(std::move(join.conditions));
                require(!!condition, "missing join predicate");
                predicates.push_back(expression(*condition));
            } else {
                auto &join = op.Cast<d::LogicalAnyJoin>();
                kind = join_kind(join.join_type);
                predicates.push_back(expression(*join.condition));
            }
            auto condition = predicates.size() == 1 ? predicates.front() :
                operation(E::And, {LogicalTypeId::Boolean}, std::move(predicates));
            block_.joins.push_back({0, left, right, kind, std::move(condition)});
        }
        return static_cast<uint32_t>(block_.joins.size());
    }

    static std::optional<uint64_t> slice(const d::BoundLimitNode &node) {
        if (node.Type() == d::LimitNodeType::UNSET) return {};
        require(node.Type() == d::LimitNodeType::CONSTANT_VALUE, "expected constant LIMIT/OFFSET");
        return node.GetConstantValue();
    }

    NativeQueryOrder order(const d::BoundOrderByNode &key) const {
        require((key.type == d::OrderType::ASCENDING || key.type == d::OrderType::DESCENDING) &&
                (key.null_order == d::OrderByNullType::NULLS_FIRST || key.null_order == d::OrderByNullType::NULLS_LAST),
                "unresolved sort order");
        return {expression(*key.expression), key.type == d::OrderType::DESCENDING,
                key.null_order == d::OrderByNullType::NULLS_FIRST};
    }

    NativeWindowBoundary boundary(const d::BoundWindowExpression &win, bool start,
                                  NativeWindowFrameUnit &unit, Expression &offset) const {
        auto bound = start ? win.WindowStart() : win.WindowEnd();
        const auto &value = start ? win.StartExpr() : win.EndExpr();
        using B = d::WindowBoundary;
        using N = NativeWindowBoundary;
        switch (bound) {
        case B::UNBOUNDED_PRECEDING: return N::UnboundedPreceding;
        case B::UNBOUNDED_FOLLOWING: return N::UnboundedFollowing;
        case B::CURRENT_ROW_RANGE:
            unit = NativeWindowFrameUnit::Range;
            return N::CurrentRow;
        case B::CURRENT_ROW_ROWS: return N::CurrentRow;
        case B::CURRENT_ROW_GROUPS:
            unit = NativeWindowFrameUnit::Groups;
            return N::CurrentRow;
        case B::EXPR_PRECEDING_RANGE:
        case B::EXPR_FOLLOWING_RANGE: {
            // The bound endpoint is order +/- offset (reversed for DESC).
            // Match DuckDB's recorded operands instead of exporting the
            // endpoint as a second offset, or evaluating anything here.
            const auto &origin = start ? win.SQLRangeStartBoundary() : win.SQLRangeEndBoundary();
            require(win.OrderBy().size() == 1 && value && origin && origin->boundary == bound &&
                    origin->direction == win.OrderBy().front().type, "missing RANGE boundary binding");
            auto key = d::WindowRangeCast::Match(*win.OrderBy().front().expression, win.SQLRangeOrderCasts());
            require(key && key->GetReturnType().IsNumeric(), "expected numeric RANGE ordering key");
            auto distance = origin->Match(*value, *key);
            require(distance && distance->GetReturnType().IsNumeric() && distance->IsFoldable() &&
                    !distance->IsVolatile(), "expected constant numeric RANGE offset");
            unit = NativeWindowFrameUnit::Range;
            offset = expression(*distance);
            return bound == B::EXPR_PRECEDING_RANGE ? N::Preceding : N::Following;
        }
        case B::EXPR_PRECEDING_GROUPS:
        case B::EXPR_FOLLOWING_GROUPS:
            unit = NativeWindowFrameUnit::Groups;
            require(!!value, "missing GROUPS offset");
            offset = expression(*value);
            return bound == B::EXPR_PRECEDING_GROUPS ? N::Preceding : N::Following;
        case B::EXPR_PRECEDING_ROWS:
        case B::EXPR_FOLLOWING_ROWS:
            require(!!value, "missing ROWS offset");
            offset = expression(*value);
            return bound == B::EXPR_PRECEDING_ROWS ? N::Preceding : N::Following;
        default: throw std::invalid_argument("DuckDB frontend: unsupported window frame");
        }
    }

    // DuckDB 2.0 binds LAG/LEAD (including the implicit 1), NTILE and NTH_VALUE
    // controls as BIGINT. The existing native window input requires INTEGER.
    static Expression window_position(const Expression &value) {
        if (value->type.kind == LogicalTypeId::Integer) return value;
        if (value->kind == E::Cast && value->type.kind == LogicalTypeId::BigInt &&
            value->children.at(0)->type.kind == LogicalTypeId::Integer) return value->children.front();
        if (value->kind == E::Null) return null_expression({LogicalTypeId::Integer});
        require(value->kind == E::Integer && value->integer >= INT32_MIN && value->integer <= INT32_MAX,
                "expected an INTEGER window position");
        return constant(d::Value::INTEGER(static_cast<int32_t>(value->integer)), {LogicalTypeId::Integer});
    }

    void window(const d::LogicalWindow &op) {
        require(!window_, "unexpected second window operator");
        for (const auto &entry : op.expressions) {
            const auto &win = entry->Cast<d::BoundWindowExpression>();
            auto &result = block_.windows.emplace_back();
            result.function = (win.AggregateFunction() ? win.AggregateFunction()->GetName() :
                                                         win.WindowFunction()->GetName()).GetIdentifierName();
            result.arguments = expressions(win.GetChildren());
            if (result.function == "count" && result.arguments.empty()) result.function = "count_star";
            if ((result.function == "lag" || result.function == "lead" || result.function == "nth_value") &&
                result.arguments.size() > 1)
                result.arguments[1] = window_position(result.arguments[1]);
            result.type = result.function == "sum" && win.GetReturnType() == d::LogicalType::HUGEINT
                ? LogicalType{LogicalTypeId::Decimal, 38, 0} : encode_duckdb_type(win.GetReturnType());
            if (result.function == "ntile") {
                // The native slot is INTEGER. A valid bucket number cannot
                // exceed the control. NULL and invalid controls stay runtime facts.
                result.arguments.at(0) = window_position(result.arguments.at(0));
                result.type = {LogicalTypeId::Integer};
            }
            result.partitions = expressions(win.Partitions());
            for (const auto &key : win.OrderBy()) result.order.push_back(order(key));
            result.start = boundary(win, true, result.frame_unit, result.start_expression);
            result.end = boundary(win, false, result.frame_unit, result.end_expression);
            if (win.Filter()) result.filter = expression(*win.Filter());
            switch (win.WindowExclude()) {
            case d::WindowExcludeMode::NO_OTHER: break;
            case d::WindowExcludeMode::CURRENT_ROW: result.exclusion = NativeWindowExclusion::CurrentRow; break;
            case d::WindowExcludeMode::GROUP: result.exclusion = NativeWindowExclusion::Group; break;
            case d::WindowExcludeMode::TIES: result.exclusion = NativeWindowExclusion::Ties; break;
            }
        }
        window_ = &op;
    }

    void aggregate(const d::LogicalAggregate &op) {
        require(!aggregate_ && op.grouping_sets.size() <= 4096, "unexpected aggregate or too many grouping sets");
        block_.aggregation = true;
        block_.groups = expressions(op.groups);
        if (op.grouping_sets.size() > 1) {
            // The binder has already expanded ROLLUP/CUBE. Preserve empty
            // and repeated sets, and the original positions of their keys.
            for (const auto &selected : op.grouping_sets) {
                auto &keys = block_.grouping_sets.emplace_back();
                for (const auto key : selected) keys.push_back(key.GetIndex());
            }
            for (size_t i = 0; i < block_.groups.size(); ++i) {
                auto &key = block_.groups[i];
                if (!key->nullable && std::any_of(op.grouping_sets.begin(), op.grouping_sets.end(),
                        [i](const auto &set) { return !set.count(d::ProjectionIndex(i)); })) {
                    auto nullable = std::make_shared<BoundExpression>(*key);
                    nullable->nullable = true;
                    key = std::move(nullable);
                }
            }
        }
        for (const auto &entry : op.expressions) {
            const auto &call = entry->Cast<d::BoundAggregateExpression>();
            require(!call.GetOrderBys(), "unsupported aggregate modifier");
            auto name = call.Function().GetName().GetIdentifierName();
            if (name == "count" && call.GetChildren().empty()) name = "count_star";
            // The existing public integer SUM contract exposes exact DECIMAL(38,0).
            const auto type = name == "sum" && call.GetReturnType() == d::LogicalType::HUGEINT
                ? LogicalType{LogicalTypeId::Decimal, 38, 0} : encode_duckdb_type(call.GetReturnType());
            block_.aggregates.push_back({name, type, expressions(call.GetChildren()), call.IsDistinct(),
                                         call.GetFilter() ? expression(*call.GetFilter()) : Expression{}});
        }
        aggregate_ = &op;
    }

    Expression column(const d::BoundColumnRefExpression &ref) const {
        const auto &binding = ref.Binding();
        const auto index = binding.column_index.GetIndex();
        require(!ref.Depth(), "unexpected correlated column");
        if (set_ && binding.table_index == set_->table_index) {
            auto &schema = block_.output_schema;
            return bind_column(1, "set_output", schema, schema.at(index).name);
        }
        if (projection_ && binding.table_index == projection_->table_index) return outputs_.at(index);
        if (window_ && binding.table_index == window_->window_index) {
            const auto &win = block_.windows.at(index);
            static const std::set<std::string> non_null{
                "row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "count", "count_star"};
            auto slot = std::make_shared<const BoundExpression>(BoundExpression{
                E::Scalar, win.type, !non_null.count(win.function), 0, 0, {},
                "__lemo_native_window", static_cast<int64_t>(index + 1), {}});
            return win.function == "ntile" ? cast_expression(slot, {LogicalTypeId::BigInt}) : slot;
        }
        if (aggregate_ && binding.table_index == aggregate_->group_index) return block_.groups.at(index);
        if (aggregate_ && binding.table_index == aggregate_->groupings_index) {
            const auto &indices = aggregate_->grouping_functions.at(index);
            require(!indices.empty() && indices.size() <= 31, "GROUPING requires 1..31 keys");
            std::vector<Expression> keys;
            for (const auto key : indices) keys.push_back(block_.groups.at(key.GetIndex()));
            // The native bit mask is a non-null INTEGER. DuckDB exposes BIGINT.
            auto mask = std::make_shared<const BoundExpression>(BoundExpression{
                E::Scalar, {LogicalTypeId::Integer}, false, 0, 0, {}, "__lemo_native_grouping", 0, std::move(keys)});
            return cast_expression(mask, {LogicalTypeId::BigInt});
        }
        if (aggregate_ && binding.table_index == aggregate_->aggregate_index) {
            const auto &call = block_.aggregates.at(index);
            return std::make_shared<const BoundExpression>(BoundExpression{
                E::Scalar, call.type, call.function != "count" && call.function != "count_star", 0, 0, {},
                "__lemo_native_aggregate", static_cast<int64_t>(index + 1), {}});
        }
        auto it = std::find_if(inputs_.begin(), inputs_.end(), [&](const auto &input) {
            return (input.scan && binding.table_index == input.scan->table_index) ||
                   (input.reader && binding.table_index == input.reader->table_index);
        });
        require(it != inputs_.end(), "unbound input");
        auto ordinal = index;
        if (it->scan) {
            const auto &id = it->scan->GetColumnIds().at(index);
            require(!id.IsVirtualColumn() && id.HasPrimaryIndex() && !id.HasChildren(), "unsupported input column");
            ordinal = id.GetPrimaryIndex();
        }
        const auto slot = static_cast<uint32_t>(it - inputs_.begin());
        const auto &input = block_.inputs.at(slot);
        const auto &field = input.schema.at(ordinal);
        require(ref.GetReturnType() == decode_duckdb_type(field.type), "input type mismatch");
        return input_column(input, slot, field, it->null_extended);
    }

    std::vector<Expression> expressions(const d::vector<d::unique_ptr<d::Expression>> &children) const {
        std::vector<Expression> result;
        for (const auto &child : children) result.push_back(expression(*child));
        return result;
    }

    Expression membership(const d::BoundOperatorExpression &op) const {
        const auto &args = op.GetChildren();
        require(args.size() >= 2 && args.size() <= 10000, "invalid IN arity");
        // Only install_subqueries can introduce a parameter in place of an
        // ANY query. A regular list already has DuckDB's common operand type.
        if (args.size() != 2 || args[1]->GetExpressionClass() != C::BOUND_PARAMETER) {
            for (size_t i = 1; i < args.size(); ++i)
                require(args[i]->IsFoldable() && !args[i]->IsVolatile(), "expected constant IN list");
            return operation(E::Scalar, {LogicalTypeId::Boolean}, expressions(args),
                             op.GetExpressionType() == T::COMPARE_NOT_IN ? "not_in" : "in");
        }
        require(op.GetExpressionType() == T::COMPARE_IN && args[0]->GetExpressionType() == T::OPERATOR_IS_NOT_NULL,
                "unexpected IN operands");
        const auto &lhs = *args[0]->Cast<d::BoundOperatorExpression>().GetChildren().at(0);
        auto slot = expression(*args[1]);
        require(slot->name == "__lemo_native_subquery", "unexpected IN binding");
        auto &sub = block_.subqueries.at(slot->integer - 1);
        require(sub.kind == NativeQuerySubqueryKind::Any, "unexpected IN descriptor");
        const auto &output = query_.native_blocks.at(sub.query - 1).output_schema.at(0);
        d::LogicalType common;
        require(d::LogicalType::TryGetMaxLogicalType(context_, d::ExpressionBinder::GetExpressionReturnType(lhs),
                                                     decode_duckdb_type(output.type), common),
                "incompatible IN subquery types");
        auto target = encode_duckdb_type(common);
        auto left = cast_expression(expression(lhs), target);
        auto field = std::make_shared<const BoundExpression>(BoundExpression{
            E::Scalar, output.type, output.nullable, 0, 0, {}, "__lemo_native_subquery_column", 1, {}});
        sub.test = operation(E::Compare, {LogicalTypeId::Boolean}, {left, cast_expression(field, target)}, "=");
        return slot;
    }

    Expression expression(const d::Expression &expr) const {
        if (expr.GetExpressionClass() == C::BOUND_COLUMN_REF)
            return column(expr.Cast<d::BoundColumnRefExpression>());
        if (expr.GetReturnType() == d::LogicalType::SQLNULL && expr.GetExpressionClass() == C::BOUND_CONSTANT)
            return null_expression({LogicalTypeId::Integer});
        // Integer SUM and its implicit comparison operands share the
        // existing lossless DECIMAL(38,0) representation on the wire.
        const auto type = expr.GetReturnType() == d::LogicalType::HUGEINT
            ? LogicalType{LogicalTypeId::Decimal, 38, 0} : encode_duckdb_type(expr.GetReturnType());
        const auto op = expr.GetExpressionType();
        switch (expr.GetExpressionClass()) {
        case C::BOUND_PARAMETER: {
            auto &parameter = expr.Cast<d::BoundParameterExpression>();
            auto it = slots_.find(parameter.Identifier().GetIdentifierName());
            require(it != slots_.end() && it->second->type == type, "unexpected subquery binding");
            return it->second;
        }
        case C::BOUND_CONSTANT: return constant(expr.Cast<d::BoundConstantExpression>().GetValue(), type);
        case C::BOUND_CASE: {
            const auto &conditional = expr.Cast<d::BoundCaseExpression>();
            std::vector<Expression> children;
            bool nullable = false;
            for (const auto &branch : conditional.CaseChecks()) {
                children.push_back(expression(*branch.when_expr));
                children.push_back(expression(*branch.then_expr));
                nullable |= children.back()->nullable;
            }
            children.push_back(expression(conditional.Else()));
            nullable |= children.back()->nullable;
            return std::make_shared<const BoundExpression>(BoundExpression{
                E::Case, type, nullable, 0, 0, {}, {}, 0, std::move(children)});
        }
        case C::BOUND_CONJUNCTION:
            return operation(op == T::CONJUNCTION_AND ? E::And : E::Or, type,
                             expressions(expr.Cast<d::BoundConjunctionExpression>().GetChildren()));
        case C::BOUND_OPERATOR:
            if (op == T::OPERATOR_COALESCE) {
                auto args = expressions(expr.Cast<d::BoundOperatorExpression>().GetChildren());
                const bool nullable = std::all_of(args.begin(), args.end(), [](const auto &v) { return v->nullable; });
                return std::make_shared<const BoundExpression>(BoundExpression{
                    E::Coalesce, type, nullable, 0, 0, {}, {}, 0, std::move(args)});
            }
            if (op == T::COMPARE_IN || op == T::COMPARE_NOT_IN)
                return membership(expr.Cast<d::BoundOperatorExpression>());
            if (op == T::OPERATOR_NOT)
                return operation(E::Scalar, type, expressions(expr.Cast<d::BoundOperatorExpression>().GetChildren()), "not");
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
            if (supported_scalar(name)) {
                if (name == "~~" || name == "!~~") {
                    // NativeQuery's two-argument LIKE defaults to backslash.
                    // DuckDB uses no escape unless the SQL specifies one.
                    args.push_back(constant(d::Value(""), {LogicalTypeId::Varchar}));
                    return operation(E::Scalar, type, std::move(args), name == "~~" ? "like" : "not_like");
                }
                if (name == "concat") {
                    require(type.kind == LogicalTypeId::Varchar, "expected text CONCAT");
                    // CONCAT skips NULL arguments, even when all are NULL.
                    return std::make_shared<const BoundExpression>(BoundExpression{
                        E::Scalar, type, false, 0, 0, {}, name, 0, std::move(args)});
                }
                return operation(E::Scalar, type, std::move(args), name == "substr" ? "substring" : name);
            }
            auto it = arithmetic.find(name);
            require(it != arithmetic.end() && args.size() == 2, "unsupported bound function " + name);
            // DuckDB widens DECIMAL inputs for the selected physical kernel.
            // The Master binds SQL arithmetic again, so hand it the logical
            // operands. Do not remove explicit casts made by the caller.
            if (type.kind == LogicalTypeId::Decimal && it->second != E::Divide) {
                const auto &logical = fn.Function().GetLogicalArguments();
                for (size_t i = 0; i < logical.size() && i < args.size(); ++i) {
                    const auto &arg = *fn.GetChildren()[i];
                    if (logical[i] == arg.GetReturnType() || !d::BoundCastExpression::IsCast(arg)) continue;
                    const auto &child = d::BoundCastExpression::Child(arg.Cast<d::BoundFunctionExpression>());
                    if (child.GetReturnType() == logical[i] && logical[i].IsNumeric() && args[i]->kind == E::Cast)
                        args[i] = args[i]->children.at(0);
                }
            }
            return operation(it->second, type, std::move(args));
        }
        default: throw std::invalid_argument("DuckDB frontend: unsupported bound expression");
        }
    }

    d::ClientContext &context_;
    const NativeQuery &query_;
    NativeQueryBlock &block_;
    std::vector<InputRef> &inputs_;
    const SubquerySlots &slots_;
    const d::LogicalSetOperation *set_ = nullptr;
    const d::LogicalAggregate *aggregate_ = nullptr;
    const d::LogicalWindow *window_ = nullptr;
    const d::LogicalProjection *projection_ = nullptr;
    std::vector<Expression> outputs_;
    Expression qualify_;
};

// DuckDB applies QUALIFY between the window and final projection. Use a
// derived input so late expressions (including casts that may fail), DISTINCT,
// ORDER BY and LIMIT stay above the filter. Export only its required values.
void split_qualify(NativeQuery &query, const Expression &predicate) {
    const auto outer_id = static_cast<uint32_t>(query.native_blocks.size());
    const auto inner_id = outer_id - 1;
    auto &outer = query.native_blocks.back();
    auto &inner = query.native_blocks.at(inner_id - 1);
    inner = std::exchange(outer, NativeQueryBlock{});
    outer.parent = inner.parent;
    inner.parent = outer_id;
    for (uint32_t i = 0; i < inner_id - 1; ++i) {
        auto &child = query.native_blocks[i];
        if (child.parent == outer_id) child.parent = inner_id;
    }
    outer.ordinary_cte = std::exchange(inner.ordinary_cte, false);
    outer.distinct = std::exchange(inner.distinct, false);
    outer.has_slice = std::exchange(inner.has_slice, false);
    outer.limit = std::exchange(inner.limit, std::nullopt);
    outer.offset = std::exchange(inner.offset, 0);
    outer.output_schema.swap(inner.output_schema);
    outer.projections.swap(inner.projections);
    outer.distinct_on.swap(inner.distinct_on);
    outer.order.swap(inner.order);

    auto &input = outer.inputs.emplace_back();
    input.query = inner_id;
    input.alias = "__lemo_window";
    outer.joins.push_back({1, 0, 0, NativeJoinKind::Inner, {}});
    outer.join_root = 1;
    std::map<Expression, Expression> exported;
    auto expose = [&](const Expression &value) {
        auto &column = exported[value];
        if (!column) {
            auto id = static_cast<uint32_t>(inner.projections.size() + 1);
            auto name = "__lemo_value_" + std::to_string(id);
            inner.projections.push_back({name, value});
            inner.output_schema.push_back({id, name, value->type, value->nullable});
            column = std::make_shared<const BoundExpression>(BoundExpression{
                E::Column, value->type, value->nullable, 1, id, input.alias, name, 0, {}});
        }
        return column;
    };
    auto project = [&](auto &self, const Expression &value) -> Expression {
        if (value->kind == E::Column || (value->kind == E::Scalar && value->name.rfind("__lemo_native_", 0) == 0))
            return expose(value);
        if (value->children.empty()) return value;
        auto copy = *value;
        for (auto &child : copy.children) child = self(self, child);
        return std::make_shared<const BoundExpression>(std::move(copy));
    };
    outer.filter = expose(predicate);
    for (auto &output : outer.projections) output.expression = project(project, output.expression);
    for (auto &key : outer.order) key.expression = project(project, key.expression);
    for (auto &key : outer.distinct_on) key = project(project, key);
    input.schema = inner.output_schema;
}

// A child SELECT is planned separately, before its siblings are known.
// A bare NULL has no storage type yet. Use DuckDB's INTEGER fallback only
// until a typed peer exists, including across nested all-NULL set branches.
void type_null_branch(NativeQuery &query, uint32_t id, size_t column, LogicalType type) {
    auto &block = query.native_blocks.at(id - 1);
    auto &field = block.output_schema.at(column);
    field.type = type;
    if (block.left) {
        type_null_branch(query, block.left, column, type);
        type_null_branch(query, block.right, column, type);
        for (auto &key : block.order) {
            if (key.expression->kind == E::Column && key.expression->column_id == field.id)
                key.expression = bind_column(1, "set_output", block.output_schema, field.name);
        }
    } else {
        auto &value = block.projections.at(column).expression;
        require(value->kind == E::Null, "expected a bare NULL set operand");
        value = null_expression(type);
    }
}

void align_set_nulls(NativeQuery &query, SelectScope &scope, const Scopes &tree) {
    auto &set = query.native_blocks.back();
    const auto &left = query.native_blocks.at(set.left - 1).output_schema;
    const auto &right = query.native_blocks.at(set.right - 1).output_schema;
    require(left.size() == right.size(), "set operands have different column counts");
    for (size_t i = 0; i < left.size(); ++i) {
        const bool lnull = tree.scopes.at(set.left - 1).untyped_nulls.count(i);
        const bool rnull = tree.scopes.at(set.right - 1).untyped_nulls.count(i);
        if (lnull && rnull) scope.untyped_nulls.insert(i);
        else if (lnull) type_null_branch(query, set.left, i, right[i].type);
        else if (rnull) type_null_branch(query, set.right, i, left[i].type);
    }
}

d::unique_ptr<d::QueryNode> shared_consumers(const Scopes &tree, const d::Identifier &name) {
    const auto &root = tree.scopes.back();
    if (root.inputs.size() != 2) return {};
    if (!root.set_operation) {
        if (tree.scopes.size() != 2 || root.inputs[0].child != 1 || root.inputs[1].child != 1) return {};
        auto body = root.statement->Cast<d::SelectStatement>().node->Copy();
        auto &select = body->Cast<d::SelectNode>();
        if (select.from_table->type != d::TableReferenceType::JOIN || select.where_clause ||
            select.having || !select.groups.group_expressions.empty() || !select.modifiers.empty()) return {};
        auto &join = select.from_table->Cast<d::JoinRef>();
        if (join.type != d::JoinType::INNER || join.left->type != d::TableReferenceType::BASE_TABLE ||
            join.right->type != d::TableReferenceType::BASE_TABLE) return {};
        join.left->Cast<d::BaseTableRef>().SetQualifiedName({}, {}, name);
        join.right->Cast<d::BaseTableRef>().SetQualifiedName({}, {}, name);
        return body;
    }
    if (tree.scopes.size() != 4 || root.inputs[0].child != 2 || root.inputs[1].child != 3) return {};
    const auto &set = root.statement->Cast<d::SelectStatement>().node->Cast<d::SetOperationNode>();
    if (set.setop_type != d::SetOperationType::UNION || !set.setop_all || !set.modifiers.empty()) return {};
    auto body = d::make_uniq<d::SetOperationNode>();
    body->setop_type = set.setop_type;
    body->setop_all = true;
    for (size_t i = 1; i <= 2; ++i) {
        const auto &branch = tree.scopes[i];
        if (!branch.statement || branch.set_operation || branch.cte || branch.inputs.size() != 1 ||
            branch.inputs[0].child != 1 || branch.parent != 4) return {};
        auto copy = branch.statement->Cast<d::SelectStatement>().node->Copy();
        auto &select = copy->Cast<d::SelectNode>();
        if (select.groups.group_expressions.size() != 1 || select.where_clause || select.having ||
            !select.modifiers.empty() || select.from_table->type != d::TableReferenceType::BASE_TABLE) return {};
        for (const auto &expr : select.select_list)
            if (expr->GetExpressionClass() == C::STAR) return {};
        select.from_table->Cast<d::BaseTableRef>().SetQualifiedName({}, {}, name);
        body->children.push_back(std::move(copy));
    }
    return std::move(body);
}

// Reconnect only validated lexical edges, never a table name supplied by
// the client. Keep the placeholder for the one authorized physical scan.
d::unique_ptr<d::SelectStatement> shared_statement(const Scopes &tree) {
    if (tree.sources.size() != 1 || (tree.scopes.size() != 2 && tree.scopes.size() != 4)) return {};
    const auto &owner = tree.scopes.front();
    if (!owner.cte || owner.parent != tree.scopes.size() || owner.set_operation ||
        owner.inputs.size() != 1 || owner.inputs[0].child) return {};
    const d::Identifier name("__lemo_shared");
    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = shared_consumers(tree, name);
    if (!statement->node) return {};
    auto definition = d::make_uniq<d::CommonTableExpressionInfo>();
    definition->query_node = owner.statement->Cast<d::SelectStatement>().node->Copy();
    definition->aliases = owner.output_aliases;
    definition->materialized = d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
    statement->node->cte_map.map.insert(name, std::move(definition));
    return statement;
}

// A declined export must not bind the SELECT again. Adapt the same bound
// producer and reader subtrees while their original Binder is still alive.
void adapt_shared_read(d::ClientContext &context, Scopes &tree, const Sources &sources, d::Planner &planner,
                         PreparedRead &read, const LogicalSchema &output) {
    auto &query = read.query;
    query.relational.emplace();
    auto &body = *planner.plan->children[1];
    const bool grouped = tree.scopes.back().set_operation;
    const auto &first = *body.children[0]->children[0];
    const auto &ref = (grouped ? *first.children[0] : first).Cast<d::LogicalCTERef>();
    const SubquerySlots slots;
    for (size_t i = 0; i < tree.scopes.size(); ++i) {
        auto &scope = tree.scopes[i];
        auto &block = query.native_blocks.emplace_back();
        block.parent = scope.parent;
        block.ordinary_cte = scope.cte;
        if (scope.set_operation) {
            block.left = scope.inputs[0].child;
            block.right = scope.inputs[1].child;
            block.output_schema = output;
            Adapter(context, query, scope.inputs, slots).convert(body);
            break;
        }
        for (const auto &input : scope.inputs) add_input(input, sources, query, block);
        auto &plan = !i ? *planner.plan->children[0] : grouped ? *body.children[i - 1] : body;
        Adapter adapter(context, query, scope.inputs, slots);
        adapter.convert(plan);
        d::vector<d::Identifier> names;
        if (!i) names = ref.bound_columns;
        else if (!grouped) names = planner.names;
        else {
            const auto &select = scope.statement->Cast<d::SelectStatement>().node->Cast<d::SelectNode>();
            for (const auto &expr : select.select_list) names.push_back(planner.binder->GetExpressionName(*expr));
        }
        d::QueryResult::DeduplicateColumns(names);
        require(!adapter.finish(names), "unexpected shared qualifier");
    }
    require(query.native_blocks.back().output_schema == output, "shared result layout changed");
    validate_native_query(query);
}

bool offer_shared_read(Scopes &tree, const Sources &sources, const ConsumeProjection &consume, PreparedRead &read) {
    auto statement = shared_statement(tree);
    if (!statement) return false;
    const auto &input = tree.scopes.front().inputs.front();
    const auto source = fixed_relation(input, sources, 1);
    const auto &schema = source.definition.schema;
    d::Connection connection(binding_database());
    install_schema(connection, input.placeholder, schema);
    const auto environment = capture_native_binding_environment(connection);
    bool consumed = false;
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(!!planner.plan, "missing shared plan");
        auto shape = inspect_duckdb_projection(*planner.plan, schema.size());
        if (!shape || !shape->shared || !can_offer_projection(*planner.plan, input, *shape)) return;
        require(tree.scopes.front().output_aliases.size() <= planner.plan->children[0]->expressions.size(),
            "too many CTE column aliases");
        d::QueryResult::DeduplicateColumns(planner.names);
        auto output = projection_output(planner, schema, *shape);
        validate_schema(output);
        validate_native_binding_environment(connection, environment);
        consumed = consume({*planner.plan, environment, *shape, source, output, read.explain});
        if (!consumed) adapt_shared_read(*connection.context, tree, sources, planner, read, output);
    });
    return consumed;
}
} // namespace

std::optional<PreparedRead> bind_read(const std::string &sql, const ResolveSources &resolve,
        const ConsumeProjection &consume, const std::string &managed_schema) {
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
    Scopes tree(managed_schema);
    auto &query = read.query;
    query.native_root = tree.collect(std::move(statement));
    Sources sources;
    const auto &inputs = tree.scopes.at(query.native_root - 1).inputs;
    const bool pair = tree.scopes.size() == 1 && inputs.size() == 2 && tree.sources.size() == 2 &&
        !inputs[0].child && !inputs[1].child && !inputs[0].null_extended && !inputs[1].null_extended;
    if (!tree.sources.empty()) {
        // Preserve SQL child order in the single authenticated ReadContext.
        std::vector<std::string> names(tree.sources.begin(), tree.sources.end());
        if (pair) names = {inputs[0].source, inputs[1].source};
        auto bindings = resolve(names);
        for (auto &source : bindings) {
            validate_source_binding(source);
            require(source.snapshot && tree.sources.count(source.source_name), "expected matching fixed Catalog source");
            require(sources.try_emplace(source.source_name, std::move(source)).second, "duplicate Catalog source");
        }
        require(sources.size() == tree.sources.size(), "incomplete Catalog sources");
    }
    if (consume && tree.scopes.size() > 1) {
        if (offer_shared_read(tree, sources, consume, read)) return std::nullopt;
        if (!query.native_blocks.empty()) return read;
    }
    d::Connection connection(binding_database());
    for (auto &scope : tree.scopes) {
        std::optional<BoundRelation> source, right;
        SubquerySlots slots;
        if (pair || (tree.scopes.size() == 1 && scope.inputs.size() == 1 && !scope.inputs.front().child)) {
            // Delay creating even the first wire block until the consumer declines.
            const auto &ref = scope.inputs.front();
            source = fixed_relation(ref, sources, 1);
            install_schema(connection, ref.placeholder, source->definition.schema);
            if (pair) {
                right = fixed_relation(scope.inputs.back(), sources, 2);
                install_schema(connection, scope.inputs.back().placeholder, right->definition.schema);
            }
        } else {
            if (!query.relational) query.relational.emplace();
            auto &block = query.native_blocks.emplace_back();
            if (!scope.statement) continue; // Reserved for split_qualify.
            block.parent = scope.parent;
            block.ordinary_cte = scope.cte;
            if (scope.set_operation) {
                block.left = scope.inputs.at(0).child;
                block.right = scope.inputs.at(1).child;
                align_set_nulls(query, scope, tree);
                for (const auto &branch : scope.inputs)
                    install_schema(connection, branch.placeholder, query.native_blocks.at(branch.child - 1).output_schema);
            } else {
                for (const auto &input : scope.inputs) install_input(connection, input, sources, query, block);
            }
            slots = install_subqueries(scope, tree, sources, query, block);
        }
        const auto environment = source && consume ? capture_native_binding_environment(connection) : std::string{};
        bool consumed = false;
        connection.context->RunFunctionInTransaction([&] {
            d::Planner planner(*connection.context);
            const bool set_branch = !scope.set_operation && !scope.cte && scope.parent &&
                                    tree.scopes.at(scope.parent - 1).set_operation;
            if (set_branch) planner.binder->SetCanContainNulls(true);
            planner.CreatePlan(std::move(scope.statement));
            require(!!planner.plan, "missing bound plan");
            if (set_branch) {
                for (size_t i = 0; i < planner.types.size(); ++i)
                    if (planner.types[i] == d::LogicalType::SQLNULL) scope.untyped_nulls.insert(i);
            }
            // Native result schemas require unique names, including SELECT a.k, b.k.
            require(scope.output_aliases.size() <= planner.names.size(), "too many CTE column aliases");
            std::copy(scope.output_aliases.begin(), scope.output_aliases.end(), planner.names.begin());
            d::QueryResult::DeduplicateColumns(planner.names);
            std::optional<DuckDBProjection> projection;
            LogicalSchema direct_output;
            if (source) {
                if (!right) projection = inspect_duckdb_projection(*planner.plan, source->definition.schema.size());
                else if (consume) projection = inspect_duckdb_join(*planner.plan,
                    source->definition.schema.size(), right->definition.schema.size());
                // The checked SUM cast belongs to the receiver's signature.
                // An explicit SQL cast still goes through the full adapter.
                if (projection && projection->grouped() && (!consume ||
                    std::any_of(planner.plan->expressions.begin(), planner.plan->expressions.end(),
                        [](const auto &expr) { return d::BoundCastExpression::IsCast(*expr); }))) projection.reset();
                if (projection) {
                    auto output = projection_output(planner, source->definition.schema, *projection,
                        right ? &right->definition.schema : nullptr);
                    const bool offer = consume && can_offer_projection(*planner.plan, scope.inputs.front(), *projection);
                    if (offer) {
                        if (right) {
                            require(can_offer_projection(*planner.plan, scope.inputs.back(), *projection, true),
                                "unexpected right scan");
                        }
                        // A consumed LP bypasses validate_native_query.
                        validate_schema(output);
                        validate_native_binding_environment(connection, environment);
                        consumed = consume({*planner.plan, environment, *projection, *source, output, read.explain,
                            right ? &*right : nullptr});
                        if (consumed) return;
                    }
                    // A checked INNER join uses SQL input order. Keep the
                    // general adapter for unverified sides and aggregates.
                    if (!projection->grouped() && (!right || offer)) direct_output = std::move(output);
                }
                query.relational.emplace();
                query.native_blocks.emplace_back();
                add_relation(query, std::move(*source));
                if (right) add_relation(query, std::move(*right));
            }
            auto &block = query.native_blocks.back();
            Adapter adapter(*connection.context, query, scope.inputs, slots);
            if (!direct_output.empty()) {
                // Only the FROM and WHERE subtree remains to be adapted.
                // Ordinals are left then right, independent of aliases and field IDs.
                adapter.convert(*planner.plan->children.front());
                block.output_schema = std::move(direct_output);
                const auto width = block.inputs.front().schema.size();
                for (size_t i = 0; i < block.output_schema.size(); ++i) {
                    const auto ordinal = projection->columns.at(i);
                    const uint32_t slot = ordinal < width ? 0 : 1;
                    const auto &input = block.inputs.at(slot);
                    const auto &field = input.schema.at(slot ? ordinal - width : ordinal);
                    block.projections.push_back({block.output_schema[i].name, input_column(input, slot, field, false)});
                }
                return;
            }
            if (scope.set_operation) {
                const auto &left = query.native_blocks.at(block.left - 1).output_schema;
                const auto &right = query.native_blocks.at(block.right - 1).output_schema;
                for (size_t i = 0; i < planner.names.size(); ++i) {
                    block.output_schema.push_back({static_cast<uint32_t>(i + 1), planner.names[i].GetIdentifierName(),
                        encode_duckdb_type(planner.types.at(i)), left.at(i).nullable || right.at(i).nullable});
                }
            }
            adapter.convert(*planner.plan);
            if (!scope.set_operation) {
                auto predicate = adapter.finish(planner.names);
                require(bool(predicate) == scope.qualify, "unexpected QUALIFY layout");
                if (predicate) split_qualify(query, predicate);
            }
        });
        if (consumed) return std::nullopt;
    }
    validate_native_query(query);
    return read;
}

PreparedRead prepare_read(const std::string &sql, const ResolveSources &resolve, const std::string &managed_schema) {
    return bind_read(sql, resolve, {}, managed_schema).value();
}
} // namespace lemo::duckdb_frontend
