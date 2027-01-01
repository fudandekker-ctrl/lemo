#include "lemo/duckdb/projection.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/planner/column_binding_map.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <stdexcept>

namespace lemo {
namespace {
namespace d = duckdb;
using Predicate = DuckDBProjection::Predicate;
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}

using ColumnOrigins = d::column_binding_map_t<size_t>;

size_t column_origin(const d::Expression &expr, const ColumnOrigins &columns) {
    const auto &ref = expr.Cast<d::BoundColumnRefExpression>();
    const auto found = columns.find(ref.Binding());
    require(!ref.Depth() && found != columns.end(), "invalid local column binding");
    return found->second;
}

using NonNullColumns = std::set<size_t>;

// Only a reference directly under a strict comparison or IS NOT NULL
// is evidence. An arbitrary non-null expression says nothing about its inputs.
NonNullColumns inspect_predicate(const d::Expression &expr, const ColumnOrigins &columns, DuckDBProjection &projection) {
    auto &kind = projection.predicate;
    using T = d::ExpressionType;
    using C = d::ExpressionClass;
    if (kind == Predicate::Other) return {};
    if (expr.GetExpressionClass() == C::BOUND_COLUMN_REF) {
        projection.filter_columns.push_back(column_origin(expr, columns));
        return {};
    }
    const bool cast_literal = d::BoundCastExpression::IsCast(expr);
    if (expr.GetExpressionClass() == C::BOUND_CONSTANT || cast_literal) {
        const auto &type = expr.GetReturnType();
        if (type != d::LogicalType::SQLNULL && !is_duckdb_storage_scalar(type)) projection.scalar_literals = false;
        if (expr.GetExpressionClass() == C::BOUND_CONSTANT) return {};
    }
    // Literal binding can insert a same-type cast or type a NULL. Keep
    // value-changing casts distinct from those two forms.
    if (cast_literal) {
        const auto &cast = expr.Cast<d::BoundFunctionExpression>();
        const auto &child = d::BoundCastExpression::Child(cast);
        if (d::BoundCastExpression::IsTryCast(cast) || child.GetExpressionClass() != C::BOUND_CONSTANT)
            kind = Predicate::Other;
        else if (!child.GetReturnType().EqualsIncludingCollation(expr.GetReturnType()) &&
                 !child.Cast<d::BoundConstantExpression>().GetValue().IsNull())
            kind = Predicate::ConstantCast;
        return {};
    }
    NonNullColumns required;
    const auto type = expr.GetExpressionType();
    switch (type) {
    case T::COMPARE_EQUAL:
    case T::COMPARE_NOTEQUAL:
    case T::COMPARE_LESSTHAN:
    case T::COMPARE_GREATERTHAN:
    case T::COMPARE_LESSTHANOREQUALTO:
    case T::COMPARE_GREATERTHANOREQUALTO:
    case T::OPERATOR_IS_NOT_NULL:
    case T::OPERATOR_IS_NULL:
        d::ExpressionIterator::EnumerateChildren(expr, [&](const d::Expression &child) {
            if (child.GetExpressionClass() == C::BOUND_COLUMN_REF) {
                const auto position = column_origin(child, columns);
                projection.filter_columns.push_back(position);
                if (type != T::OPERATOR_IS_NULL) required.insert(position);
            } else {
                // A nested Boolean expression can be false while non-null.
                (void)inspect_predicate(child, columns, projection);
            }
        });
        break;
    case T::CONJUNCTION_AND:
    case T::CONJUNCTION_OR: {
        bool first = true;
        d::ExpressionIterator::EnumerateChildren(expr, [&](const d::Expression &child) {
            auto branch = inspect_predicate(child, columns, projection);
            if (first || type == T::CONJUNCTION_AND) {
                required.merge(branch);
            } else {
                // OR can establish only facts common to every passing branch.
                for (auto it = required.begin(); it != required.end();) {
                    if (!branch.count(*it)) it = required.erase(it);
                    else ++it;
                }
            }
            first = false;
        });
        break;
    }
    default:
        kind = Predicate::Other;
    }
    return required;
}
} // namespace

std::optional<DuckDBProjection> inspect_duckdb_projection(d::LogicalOperator &root, size_t source_width,
        const DuckDBFilterVisitor &visit) {
    DuckDBProjection result;
    using Op = d::LogicalOperatorType;
    if (root.type != Op::LOGICAL_PROJECTION) return std::nullopt;
    // Follow the source view/subquery through DuckDB's actual bindings.
    // A projection creates new bindings, a filter preserves its child's.
    std::vector<d::LogicalOperator *> path;
    auto *node = &root;
    while (node->type == Op::LOGICAL_PROJECTION || node->type == Op::LOGICAL_FILTER) {
        if (node->children.size() != 1) return std::nullopt;
        path.push_back(node);
        node = node->children.front().get();
    }
    if (node->type != Op::LOGICAL_GET || !node->children.empty()) return std::nullopt;
    auto &get = node->Cast<d::LogicalGet>();
    if (get.GetColumnIds().empty()) return std::nullopt;
    ColumnOrigins columns;
    for (const auto &binding : get.GetColumnBindings()) {
        const auto &id = get.GetColumnIds().at(binding.column_index.GetIndexUnsafe());
        if (!id.HasPrimaryIndex() || id.IsVirtualColumn() || id.HasChildren()) return std::nullopt;
        require(id.GetPrimaryIndex() < source_width, "invalid scan column");
        columns.emplace(binding, id.GetPrimaryIndex());
    }
    for (auto it = path.rbegin(); it != path.rend(); ++it) {
        auto &op = **it;
        if (op.type == Op::LOGICAL_FILTER) {
            for (const auto &expr : op.expressions) {
                result.non_null.merge(inspect_predicate(*expr, columns, result));
                if (visit && result.predicate == Predicate::Simple)
                    visit(*expr, [&](const d::Expression &ref) { return column_origin(ref, columns); });
            }
            continue;
        }
        const auto bindings = op.GetColumnBindings();
        ColumnOrigins projected;
        for (size_t i = 0; i < op.expressions.size(); ++i) {
            const auto &expr = *op.expressions[i];
            if (expr.GetExpressionClass() != d::ExpressionClass::BOUND_COLUMN_REF) return std::nullopt;
            projected.emplace(bindings.at(i), column_origin(expr, columns));
        }
        columns = std::move(projected);
    }
    for (const auto &binding : root.GetColumnBindings()) result.columns.push_back(columns.at(binding));
    return result;
}
} // namespace lemo
