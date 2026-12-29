#include "lemo/native_planning/local_scalar_binding.hpp"
#include "../shared/native_query_expression.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/plan/native_scalar.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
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
    case E::Column: case E::Null: case E::Integer: case E::DecimalLiteral:
    case E::DoubleLiteral: case E::TextLiteral: case E::BooleanLiteral:
        // The shared literal converter checks the declared domain.
        if (count) throw std::invalid_argument("local scalar leaf has children");
        break;
    case E::Divide:
        // Only analysis may bind a raw / here. Execution needs the SQL
        // dialect's zero-divisor policy, applied by the LP definition.
        if (!analysis) return false;
        [[fallthrough]];
    case E::Add: case E::Subtract: case E::Multiply: case E::Compare:
        if (value->kind == E::Subtract && count == 1) break;
        if (count != 2) throw std::invalid_argument("local scalar binary arity");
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
        if (analysis) {
            if (!analysis_projection_function(value->name, count)) return false;
        } else if (native_scalar_contract(value->name, count).family != ScalarFamily::Absolute) return false;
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

// Decode PG/Catalog fields once. The binder's slot layout only retains
// native column types. Empty relations still occupy their original ordinal.
DuckDBSchema input_fields(const LogicalSchema &schema) {
    return schema.empty() ? DuckDBSchema{} : decode_duckdb_schema(schema);
}

std::vector<DuckDBSchema> projection_inputs(const NativeQueryBlock &block) {
    std::vector<DuckDBSchema> inputs;
    if (!block.inputs.empty()) inputs.push_back(input_fields(block.inputs.front().schema));
    return inputs;
}

ParsedScalarBatch parse_batch(const std::vector<DuckDBSchema> &inputs, const std::vector<Expression> &roots,
                              const std::vector<AnalysisProjection> &projections = {}) {
    if (roots.size() > 100000 || inputs.size() > 10000)
        throw std::invalid_argument("local scalar batch limits");
    ParsedScalarBatch batch;
    std::vector<const DuckDBColumn *> layout;
    std::vector<std::unordered_map<uint32_t, size_t>> slots(inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
        const auto &schema = inputs[i];
        if (layout.size() + schema.size() > 100000) throw std::invalid_argument("local scalar input limits");
        for (const auto &field : schema) {
            slots[i].emplace(field.id, layout.size());
            layout.push_back(&field);
            batch.names.emplace_back("slot_" + std::to_string(batch.types.size()));
            batch.types.push_back(field.type);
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
        if (field.name != value->name || !field.type.EqualsIncludingCollation(decode_duckdb_type(value->type)))
            throw std::invalid_argument("local scalar column signature");
        return d::make_uniq<d::ColumnRefExpression>(d::vector<d::Identifier>{batch.alias, batch.names[slot]});
    };
    std::unordered_map<const BoundExpression *, size_t> seen;
    for (const auto &root : roots) {
        const auto [it, inserted] = seen.emplace(root.get(), batch.roots.size());
        batch.roots.push_back({it->second, nullptr});
        if (inserted) {
            auto &parsed = batch.roots.back().expression;
            parsed = scope.parse(root);
            qualify_builtins(*parsed);
        }
    }
    for (const auto &p : projections) {
        auto parsed = scope.parse_projection(p.expression);
        qualify_builtins(*parsed);
        batch.roots.push_back({batch.roots.size(), std::move(parsed)});
    }
    return batch;
}

d::vector<d::unique_ptr<d::Expression>> bind_batch(d::Connection &connection, ParsedScalarBatch batch,
        const BoundExpression *extremum = nullptr) {
    check_native_binding_environment(connection);
    d::vector<d::unique_ptr<d::Expression>> results;
    connection.context->RunFunctionInTransaction([&] {
        if (extremum) native_query_detail::check_extremum_builtin(connection, *extremum);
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

d::unique_ptr<d::Expression> native_query_detail::bind_literal(d::Connection &connection, const d::Value &value) {
    // FromValue can introduce a Cast to preserve a declaration such as 7::BIGINT.
    // Only a literal that survives binding may participate as a literal type.
    auto parsed = d::ConstantExpression::FromValue(value);
    // LiteralOrCast has already proved an exact round trip in this case.
    if (value.type().IsIntegral() && !value.IsNull() && parsed->GetExpressionClass() == d::ConstantExpression::TYPE)
        return d::make_uniq<d::BoundConstantExpression>(value);
    ParsedScalarBatch batch;
    batch.roots.push_back({0, std::move(parsed)});
    auto bound = bind_batch(connection, std::move(batch));
    return std::move(bound.front());
}

d::LogicalType native_query_detail::bind_literal_type(d::Connection &connection, const d::Value &value) {
    return d::ExpressionBinder::GetExpressionReturnType(*bind_literal(connection, value));
}

duckdb::LogicalType native_query_detail::bind_common_operand_type(d::Connection &connection, const BoundExpression &call,
        const d::vector<d::unique_ptr<d::Expression>> &values) {
    ParsedScalarBatch batch;
    const auto slot = [&](const d::LogicalType &type) {
        batch.names.emplace_back("slot_" + std::to_string(batch.types.size()));
        batch.types.push_back(type);
        return d::make_uniq<d::ColumnRefExpression>(d::vector<d::Identifier>{batch.alias, batch.names.back()});
    };
    // CASE tests have already bound as BOOLEAN. Bind only their slots, never
    // re-evaluate a predicate or an unchosen result while selecting casts.
    const bool is_case = call.kind == ExpressionKind::Case;
    d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
    for (size_t i = 0; i < values.size(); ++i) {
        if (is_case && i + 1 < values.size()) arguments.push_back(slot(d::LogicalType::BOOLEAN));
        const auto &operand = *values[i];
        if (const auto *literal = dynamic_cast<const d::BoundConstantExpression *>(&operand)) {
            // FromValue preserves any cast needed for a declared BIGINT etc.
            arguments.push_back(d::ConstantExpression::FromValue(literal->GetValue()));
        } else {
            arguments.push_back(slot(operand.GetReturnType()));
        }
    }
    auto parsed = common_operand_call(call, std::move(arguments));
    qualify_builtins(*parsed);
    const auto operation = parsed->GetExpressionType();
    const bool extremum = parsed->GetExpressionClass() == d::FunctionExpression::TYPE;
    batch.roots.push_back({0, std::move(parsed)});
    const auto bound = bind_batch(connection, std::move(batch), extremum ? &call : nullptr);
    const auto &root = *bound.front();
    // Comparisons and IN return BOOLEAN. Read their input type from the
    // operands after binding and check that all implicit casts agree.
    const bool comparison = d::BoundComparisonExpression::IsComparison(operation) ||
        operation == d::ExpressionType::COMPARE_IN || operation == d::ExpressionType::COMPARE_NOT_IN;
    auto target = root.GetReturnType();
    if (comparison && (root.GetExpressionType() != operation || target != d::LogicalType::BOOLEAN))
        throw std::invalid_argument("native comparison binding changed operator or result type");
    size_t position = 0;
    d::ExpressionIterator::EnumerateChildren(root, [&](const d::Expression &child) {
        if (comparison && position == 0) target = child.GetReturnType();
        const bool predicate = is_case && position % 2 == 0 && position + 1 < call.children.size();
        ++position;
        if (!child.GetReturnType().EqualsIncludingCollation(predicate ? d::LogicalType::BOOLEAN : target))
            throw std::invalid_argument("native operand type disagrees with its binding");
    });
    if (position != call.children.size()) throw std::invalid_argument("native common operand binding changed arity");
    return target;
}

duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> bind_local_scalar_batch(
        duckdb::Connection &connection, const std::vector<LogicalSchema> &inputs,
        const std::vector<Expression> &roots) {
    size_t entries = 0;
    for (const auto &root : roots)
        if (!local_scalar(root, 0, entries, false))
            throw std::invalid_argument("unsupported local scalar descriptor");
    if (inputs.size() > 10000) throw std::invalid_argument("local scalar batch limits");
    std::vector<DuckDBSchema> native;
    native.reserve(inputs.size());
    size_t columns = 0;
    for (const auto &schema : inputs) {
        if (schema.size() > 100000 - columns) throw std::invalid_argument("local scalar input limits");
        columns += schema.size();
        native.push_back(input_fields(schema));
    }
    return bind_batch(connection, parse_batch(native, roots));
}

std::optional<duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>>
native_query_detail::bind_analysis_projection(
        duckdb::Connection &connection, const NativeQuery &query) {
    if (!analysis_projection_scope(query)) return {};
    const auto &block = query.native_blocks.front();
    if (block.projections.empty()) return {};
    std::vector<Expression> roots;
    size_t entries = 0;
    for (const auto &projection : block.projections) {
        if (!local_scalar(projection.expression, 0, entries, true)) return {};
        roots.push_back(projection.expression);
    }
    return bind_batch(connection, parse_batch(projection_inputs(block), roots));
}

duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>
native_query_detail::bind_analysis_projection(duckdb::Connection &connection, const NativeAnalysisRequest &request) {
    const auto &block = request.query.native_blocks.front();
    return bind_batch(connection, parse_batch(projection_inputs(block), {}, request.projections));
}
} // namespace lemo
