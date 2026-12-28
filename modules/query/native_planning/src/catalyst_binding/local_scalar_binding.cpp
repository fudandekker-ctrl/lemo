#include "lemo/native_planning/local_scalar_binding.hpp"
#include "../shared/native_query_expression.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/plan/native_scalar.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/parsed_expression_iterator.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <stdexcept>
#include <unordered_map>

namespace lemo {
namespace {
// Standalone roots have no enclosing NativeQuery validator. The analysis
// path can additionally use its validated literal and observer markers.
bool local_scalar(const Expression &value, size_t depth, size_t &entries, bool analysis) {
    using E = ExpressionKind;
    if (!value || depth >= 64 || ++entries > 100000 || value->children.size() > 10000)
        throw std::invalid_argument("local scalar expression limits");
    const auto count = value->children.size();
    switch (value->kind) {
    case E::Column: case E::Null:
        if (count) throw std::invalid_argument("local scalar leaf has children");
        break;
    case E::Integer: case E::DecimalLiteral: case E::DoubleLiteral:
    case E::TextLiteral: case E::BooleanLiteral: {
        // Match Catalyst ingress before the shared converter can coerce a
        // malformed literal or interpret a synthetic unary-minus marker.
        const auto type = decode_duckdb_type(value->type);
        using D = duckdb::LogicalTypeId;
        if (value->kind == E::Integer && !type.IsIntegral()) return false;
        if (count ||
            (value->kind == E::DecimalLiteral && type.id() != D::DECIMAL) ||
            (value->kind == E::DoubleLiteral && type.id() != D::FLOAT && type.id() != D::DOUBLE) ||
            (value->kind == E::TextLiteral && type.id() != D::VARCHAR) ||
            (value->kind == E::BooleanLiteral &&
                (type.id() != D::BOOLEAN || (value->integer != 0 && value->integer != 1))))
            throw std::invalid_argument("local scalar literal signature");
        break;
    }
    case E::Divide:
        // Only analysis may bind a raw / here. Execution needs the SQL
        // dialect's zero-divisor policy, applied by the LP definition.
        if (!analysis) return false;
        [[fallthrough]];
    case E::Add: case E::Subtract: case E::Multiply: case E::Compare:
        if (count != 2) throw std::invalid_argument("local scalar binary arity");
        if (analysis && native_query_detail::native_unary_minus(value))
            return local_scalar(value->children[1], depth + 1, entries, analysis);
        break;
    case E::Cast:
        if (!value->name.empty()) return false;
        if (count != 1) throw std::invalid_argument("local scalar cast target");
        break;
    case E::Case:
        if (count < 3 || count % 2 == 0) throw std::invalid_argument("local scalar CASE arity");
        break;
    case E::Coalesce:
        if (!count) throw std::invalid_argument("local scalar COALESCE arity");
        break;
    case E::Scalar:
        if (analysis && (value->name == "__lemo_native_analysis_expression" ||
                         value->name == "__lemo_native_analysis_numeric")) break;
        if (value->name.rfind("__lemo_", 0) == 0) return false;
        switch (native_scalar_contract(value->name, count).family) {
        case ScalarFamily::Absolute:
            break;
        case ScalarFamily::NumericIntegral: case ScalarFamily::Round:
        case ScalarFamily::Truncate: case ScalarFamily::Modulo:
            if (!analysis) return false;
            break;
        default:
            return false;
        }
        break;
    default:
        return false;
    }
    for (const auto &child : value->children)
        if (!local_scalar(child, depth + 1, entries, analysis)) return false;
    return true;
}

// A user macro with the same name could otherwise introduce a subquery
// during binding. These descriptors identify fixed engine functions.
void qualify_builtins(duckdb::ParsedExpression &expr) {
    using Function = duckdb::FunctionExpression;
    if (expr.GetExpressionClass() == Function::TYPE) {
        auto &function = expr.Cast<Function>();
        function.SetQualifiedName("system", "main", function.FunctionName());
    }
    duckdb::ParsedExpressionIterator::EnumerateChildren(expr, qualify_builtins);
}

namespace d = duckdb;

// Keep the wire's provisional result descriptors out of overload selection.
// Only input slots, typed leaves and actual CASTs have declared types here.
struct ParsedScalarBatch {
    struct Root {
        size_t first;
        d::unique_ptr<d::ParsedExpression> expression;
    };
    d::Identifier alias{"__lemo_local_input"};
    d::vector<d::Identifier> names;
    d::vector<d::LogicalType> types;
    std::vector<Root> roots;
};

ParsedScalarBatch parse_batch(const std::vector<LogicalSchema> &inputs, const std::vector<Expression> &roots) {
    if (roots.size() > 100000 || inputs.size() > 10000)
        throw std::invalid_argument("local scalar batch limits");
    ParsedScalarBatch batch;
    std::vector<const LogicalField *> layout;
    std::vector<std::unordered_map<uint32_t, size_t>> slots(inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
        const auto &schema = inputs[i];
        if (layout.size() + schema.size() > 100000) throw std::invalid_argument("local scalar input limits");
        if (!schema.empty()) validate_schema(schema);
        for (const auto &field : schema) {
            slots[i].emplace(field.id, layout.size());
            layout.push_back(&field);
            batch.names.emplace_back("slot_" + std::to_string(batch.types.size()));
            batch.types.push_back(decode_duckdb_type(field.type));
        }
    }
    // Generate private names only after resolving field identity. BindContext
    // otherwise applies case-insensitive SQL name resolution to user names.
    native_query_detail::NativeExpressionScope scope;
    scope.special = [&](const Expression &value) -> d::unique_ptr<d::ParsedExpression> {
        if (value->kind != ExpressionKind::Column) return nullptr;
        const size_t relation = value->relation_id;
        if (!relation || relation > inputs.size()) throw std::invalid_argument("local scalar relation scope");
        const auto &fields = slots[relation - 1];
        const auto found = fields.find(value->column_id);
        if (found == fields.end()) throw std::invalid_argument("local scalar field identity");
        const auto slot = found->second;
        const auto &field = *layout[slot];
        if (field.name != value->name || field.type != value->type)
            throw std::invalid_argument("local scalar column signature");
        return d::make_uniq<d::ColumnRefExpression>(d::vector<d::Identifier>{batch.alias, batch.names[slot]});
    };
    std::unordered_map<const BoundExpression *, size_t> seen;
    for (const auto &root : roots) {
        const auto [it, inserted] = seen.emplace(root.get(), batch.roots.size());
        batch.roots.push_back({it->second, nullptr});
        if (inserted) {
            auto &parsed = batch.roots.back().expression;
            parsed = native_query_detail::expression(root, false, nullptr, nullptr, true, &scope);
            qualify_builtins(*parsed);
        }
    }
    return batch;
}

d::vector<d::unique_ptr<d::Expression>> bind_batch(d::Connection &connection, ParsedScalarBatch batch) {
    check_native_binding_environment(connection);
    d::vector<d::unique_ptr<d::Expression>> results;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        const auto table = binder->GenerateTableIndex();
        if (!batch.types.empty()) binder->bind_context.AddGenericBinding(table, batch.alias, batch.names, batch.types);
        d::ExpressionBinder scalar(*binder, *connection.context);
        for (auto &root : batch.roots) {
            if (!root.expression) {
                results.push_back(results.at(root.first)->Copy());
                continue;
            }
            auto result = scalar.Bind(root.expression);
            d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(result,
                [&](d::BoundColumnRefExpression &column, d::unique_ptr<d::Expression> &node) {
                    const auto slot = column.Binding().column_index.GetIndex();
                    if (column.Depth() || column.Binding().table_index != table || slot >= batch.types.size() ||
                        !column.GetReturnType().EqualsIncludingCollation(batch.types[slot]))
                        throw std::invalid_argument("local scalar binding escaped the input layout");
                    node = d::make_uniq<d::BoundReferenceExpression>(batch.types[slot], slot);
                });
            results.push_back(std::move(result));
        }
    });
    return results;
}
} // namespace

duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> bind_local_scalar_batch(
        duckdb::Connection &connection, const std::vector<LogicalSchema> &inputs,
        const std::vector<Expression> &roots) {
    size_t entries = 0;
    for (const auto &root : roots)
        if (!local_scalar(root, 0, entries, false))
            throw std::invalid_argument("unsupported local scalar descriptor");
    return bind_batch(connection, parse_batch(inputs, roots));
}

std::optional<duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>>
native_query_detail::bind_analysis_projection(
        duckdb::Connection &connection, const NativeQuery &query) {
    if (!query.native_analysis_only || query.dialect != NativeQueryDialect::Postgres174V1 ||
        query.native_blocks.size() != 1) return {};
    const auto &block = query.native_blocks.front();
    if (block.kind != NativeQueryKind::Select || block.projections.empty() || block.inputs.size() > 1 ||
        block.filter || block.having || block.aggregation || !block.groups.empty() || !block.grouping_sets.empty() ||
        !block.aggregates.empty() || !block.windows.empty() || block.distinct || !block.distinct_on.empty() ||
        !block.order.empty() || block.has_slice || block.project_set || !block.subqueries.empty() ||
        block.is_cte_definition() || block.recursive) return {};
    std::vector<LogicalSchema> inputs;
    if (!block.inputs.empty()) {
        const auto &source = block.inputs.front();
        if (source.kind != NativeQueryInputKind::Existing || !source.source || source.sample ||
            source.lateral || block.joins.size() != 1 || block.joins.front().condition) return {};
        inputs.push_back(source.schema);
    }
    std::vector<Expression> roots;
    size_t entries = 0;
    for (const auto &projection : block.projections) {
        if (!local_scalar(projection.expression, 0, entries, true)) return {};
        roots.push_back(projection.expression);
    }
    return bind_batch(connection, parse_batch(inputs, roots));
}
} // namespace lemo
