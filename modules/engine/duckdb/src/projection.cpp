#include "lemo/duckdb/projection.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/planner/column_binding_map.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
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

bool scan_origins(d::LogicalGet &get, size_t width, size_t offset, ColumnOrigins &columns) {
    if (get.GetColumnIds().empty()) return false;
    for (const auto &binding : get.GetColumnBindings()) {
        const auto &id = get.GetColumnIds().at(binding.column_index.GetIndexUnsafe());
        if (!id.HasPrimaryIndex() || id.IsVirtualColumn() || id.HasChildren()) return false;
        require(id.GetPrimaryIndex() < width, "invalid scan column");
        require(columns.emplace(binding, offset + id.GetPrimaryIndex()).second, "duplicate scan binding");
    }
    return true;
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
        if (!d::BoundCastExpression::HasValidBindData(cast) || d::BoundCastExpression::IsTryCast(cast)) {
            kind = Predicate::Other;
            return {};
        }
        const auto &child = d::BoundCastExpression::Child(cast);
        if (child.GetExpressionClass() != C::BOUND_CONSTANT)
            kind = Predicate::Other;
        else if (!child.GetReturnType().EqualsIncludingCollation(expr.GetReturnType()) &&
                 !child.Cast<d::BoundConstantExpression>().GetValue().IsNull() &&
                 !is_duckdb_widened_bigint_literal(expr))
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
// Only cross filters below an optional aggregate. HAVING references a
// different binding space and must never be interpreted as a scan predicate.
using Filters = std::vector<d::LogicalOperator *>;
bool collect_filters(d::LogicalOperator *&node, Filters &filters) {
    while (node->type == d::LogicalOperatorType::LOGICAL_FILTER) {
        if (node->children.size() != 1 || node->HasProjectionMap() || node->expressions.empty()) return false;
        filters.push_back(node);
        node = node->children.front().get();
    }
    return true;
}

void inspect_filter(const d::LogicalOperator &op, const ColumnOrigins &columns, DuckDBProjection &result,
        const DuckDBFilterVisitor &visit) {
    result.filtered = true;
    for (const auto &expr : op.expressions) {
        const auto first = result.filter_columns.size();
        result.non_null.merge(inspect_predicate(*expr, columns, result));
        // A second equality between columns could change the hash key
        // during pushdown. Admit only single-column conjuncts over joins.
        if (result.join_keys) {
            for (size_t i = first + 1; i < result.filter_columns.size(); ++i)
                if (result.filter_columns[i] != result.filter_columns[first]) result.predicate = Predicate::Other;
        }
        if (visit && result.predicate == Predicate::Simple)
            visit(*expr, [&](const d::Expression &ref) { return column_origin(ref, columns); });
    }
}

// The aggregate owns the computation. Retain only its input ordinals
// and public output roles, never a second copy of the expressions.
std::optional<DuckDBProjection> inspect_group(d::LogicalOperator &root, d::LogicalAggregate &aggregate,
        const ColumnOrigins &columns) {
    using Output = DuckDBProjection::GroupOutput;
    using Class = d::ExpressionClass;
    using Type = d::LogicalType;
    // GROUP BY k still owns a group binding without aggregate calls.
    // Keep that binding as the routing key even if SELECT repeats it.
    if (aggregate.groups.size() != 1 || !aggregate.grouping_functions.empty() ||
        aggregate.grouping_sets.size() > 1) return {};
    if (!aggregate.grouping_sets.empty()) {
        const auto &set = aggregate.grouping_sets.front();
        if (set.size() != 1 || !set.count(d::ProjectionIndex(0))) return {};
    }
    const auto bigint_column = [](const d::Expression &expr) {
        return expr.GetExpressionClass() == Class::BOUND_COLUMN_REF && expr.GetReturnType() == Type::BIGINT;
    };
    const auto &key = *aggregate.groups.front();
    if (!bigint_column(key)) return {};
    DuckDBProjection result;
    const auto ordinal = column_origin(key, columns);
    result.columns.push_back(ordinal);
    std::vector<size_t> arguments;
    std::vector<Output> outputs{Output::Key};
    for (const auto &entry : aggregate.expressions) {
        if (entry->GetExpressionClass() != Class::BOUND_AGGREGATE) return {};
        const auto &call = entry->Cast<d::BoundAggregateExpression>();
        if (call.IsDistinct() || call.GetFilter() || call.GetOrderBys()) return {};
        const auto name = call.Function().GetName().GetIdentifierName();
        const auto &args = call.GetChildren();
        if ((name == "count_star" || name == "count") && args.empty() && call.GetReturnType() == Type::BIGINT) {
            outputs.push_back(Output::Count);
            continue;
        }
        if (args.size() != 1 || !bigint_column(*args.front())) return {};
        // Keep COUNT(column) intact. DuckDB alone can decide whether
        // excluding NULLs is equivalent to counting every row.
        if (name == "count" && call.GetReturnType() == Type::BIGINT)
            outputs.push_back(Output::Count);
        else if ((name == "min" || name == "max") && call.GetReturnType() == Type::BIGINT)
            outputs.push_back(Output::NullableBigInt);
        else if (name == "sum" && call.GetReturnType() == Type::HUGEINT)
            outputs.push_back(Output::Sum);
        else return {};
        arguments.push_back(column_origin(*args.front(), columns));
    }
    const auto bindings = aggregate.GetColumnBindings();
    if (bindings.size() != outputs.size() || root.expressions.empty()) return {};
    d::column_binding_map_t<Output> roles;
    for (size_t i = 0; i < bindings.size(); ++i) roles.emplace(bindings[i], outputs[i]);
    for (const auto &value : root.expressions) {
        const d::Expression *ref = value.get();
        const bool cast = d::BoundCastExpression::IsCast(*ref);
        if (cast) {
            const auto &expr = ref->Cast<d::BoundFunctionExpression>();
            if (!d::BoundCastExpression::IsDefaultCast(expr) || d::BoundCastExpression::IsTryCast(expr) ||
                expr.GetReturnType() != Type::DECIMAL(38, 0)) return {};
            ref = &d::BoundCastExpression::Child(expr);
        }
        if (ref->GetExpressionClass() != Class::BOUND_COLUMN_REF) return {};
        const auto &column = ref->Cast<d::BoundColumnRefExpression>();
        const auto it = roles.find(column.Binding());
        if (column.Depth() || it == roles.end()) return {};
        const auto role = it->second;
        if ((cast && role != Output::Sum) ||
            ref->GetReturnType() != (role == Output::Sum ? Type::HUGEINT : Type::BIGINT)) return {};
        if (role == Output::Key) result.columns.push_back(ordinal);
        result.group_outputs.push_back(role);
    }
    result.columns.insert(result.columns.end(), arguments.begin(), arguments.end());
    return result;
}

template <class BindInput>
std::optional<DuckDBProjection> inspect_join(d::LogicalOperator &root, size_t left_width,
        const DuckDBFilterVisitor &visit, BindInput bind_input) {
    using Op = d::LogicalOperatorType;
    if (root.type != Op::LOGICAL_PROJECTION || root.expressions.empty() || root.children.size() != 1) return {};
    auto *node = root.children.front().get();
    d::LogicalAggregate *group = nullptr;
    if (node->type == Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        if (node->children.size() != 1) return {};
        group = &node->Cast<d::LogicalAggregate>();
        node = node->children.front().get();
    }
    Filters filters;
    if (!collect_filters(node, filters) || node->type != Op::LOGICAL_COMPARISON_JOIN) return {};
    auto &join = node->Cast<d::LogicalComparisonJoin>();
    if (join.join_type != d::JoinType::INNER || join.children.size() != 2 || join.conditions.size() != 1 ||
        join.HasProjectionMap() || !join.expressions.empty()) return {};
    const auto &condition = join.conditions.front();
    if (!condition.IsComparison() || condition.GetComparisonType() != d::ExpressionType::COMPARE_EQUAL) return {};
    const auto direct = [](const d::Expression &value) {
        return value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF;
    };
    const auto &lhs = condition.GetLHS();
    const auto &rhs = condition.GetRHS();
    if (!direct(lhs) || !direct(rhs) || lhs.GetReturnType() != d::LogicalType::BIGINT ||
        rhs.GetReturnType() != d::LogicalType::BIGINT) return {};
    ColumnOrigins columns;
    if (!bind_input(*join.children[0], false, columns) ||
        !bind_input(*join.children[1], true, columns)) return {};
    // DuckDB orients the equality by child even for ON right.k = left.k.
    const auto left = column_origin(lhs, columns), right = column_origin(rhs, columns);
    if (left >= left_width || right < left_width) return {};
    DuckDBProjection result;
    if (group) {
        auto shape = inspect_group(root, *group, columns);
        if (!shape) return {};
        result = std::move(*shape);
    } else {
        for (const auto &value : root.expressions) {
            if (!direct(*value)) return {};
            result.columns.push_back(column_origin(*value, columns));
        }
    }
    result.join_keys.emplace(left, right - left_width);
    result.non_null = {left, right};
    for (const auto *filter : filters) inspect_filter(*filter, columns, result, visit);
    return result;
}

// The reference index identifies an occurrence, the CTE index identifies
// its owner. Only equal positions in that owner's layout can share a hash
// exchange, even if two different positions project the same scan column.
std::optional<DuckDBProjection> inspect_shared_read(d::LogicalMaterializedCTE &owner, size_t width) {
    using Op = d::LogicalOperatorType;
    using Role = DuckDBProjection::GroupOutput;
    if (owner.children.size() != 2 || !owner.correlated_columns.empty() || owner.filter_dependency ||
        owner.materialize != d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS) return {};
    auto &producer = *owner.children[0];
    auto &body = *owner.children[1];
    if (producer.type != Op::LOGICAL_PROJECTION || producer.children.size() != 1 ||
        producer.children.front()->type != Op::LOGICAL_GET) return {};
    auto definition = inspect_duckdb_projection(producer, width);
    if (!definition || definition->columns.empty()) return {};
    const auto count = definition->width();
    std::optional<d::TableIndex> first_reader;
    const auto bind_reader = [&](d::LogicalOperator &child, bool right, ColumnOrigins &slots) {
        if (child.type != Op::LOGICAL_CTE_REF) return false;
        auto &ref = child.Cast<d::LogicalCTERef>();
        if (ref.cte_index != owner.table_index || ref.table_index == owner.table_index ||
            ref.is_recurring || ref.correlated_columns || !ref.children.empty() ||
            ref.chunk_types.size() != count || ref.bound_columns.size() != count ||
            (first_reader && *first_reader == ref.table_index)) return false;
        first_reader = ref.table_index;
        const auto bindings = ref.GetColumnBindings();
        for (size_t i = 0; i < bindings.size(); ++i) {
            if (!ref.chunk_types[i].EqualsIncludingCollation(producer.expressions[i]->GetReturnType())) return false;
            if (!slots.emplace(bindings[i], i + (right ? count : 0)).second) return false;
        }
        return true;
    };
    if (body.type == Op::LOGICAL_PROJECTION) {
        if (body.children.size() != 1 || body.children.front()->type != Op::LOGICAL_COMPARISON_JOIN ||
            body.expressions.size() != owner.column_count) return {};
        auto result = inspect_join(body, count, {}, bind_reader);
        if (!result || result->join_keys->first != result->join_keys->second) return {};
        // Compare slots before mapping them to the physical scan. Preserve
        // reader identity through the Binder copy and statistics collection.
        const auto key = definition->columns.at(result->join_keys->first);
        for (auto &column : result->columns)
            column = column < count ? definition->columns.at(column) : width + definition->columns.at(column - count);
        result->join_keys.emplace(key, key);
        result->non_null = {key, width + key};
        result->shared = true;
        return result;
    }
    if (body.type != Op::LOGICAL_UNION || body.children.size() != 2) return {};
    const auto &set = body.Cast<d::LogicalSetOperation>();
    if (!set.setop_all || !set.column_count || set.column_count != owner.column_count) return {};
    DuckDBProjection result;
    result.shared = true;
    std::optional<size_t> key;
    for (auto &branch : body.children) {
        if (branch->type != Op::LOGICAL_PROJECTION || branch->children.size() != 1 ||
            branch->expressions.size() != set.column_count ||
            branch->children.front()->type != Op::LOGICAL_AGGREGATE_AND_GROUP_BY) return {};
        auto &group = branch->children.front()->Cast<d::LogicalAggregate>();
        ColumnOrigins slots;
        if (group.children.size() != 1 || !bind_reader(*group.children.front(), false, slots)) return {};
        auto shape = inspect_group(*branch, group, slots);
        if (!shape || (key && *key != shape->columns.front())) return {};
        key = shape->columns.front();
        for (const auto slot : shape->columns) result.columns.push_back(definition->columns.at(slot));
        // Only BIGINT slots. A UNION output is required only if both
        // branches prove it. MIN/MAX always admit NULL, COUNT never does.
        for (size_t i = 0; i < shape->width(); ++i) {
            const auto role = shape->group_outputs[i];
            if (role == Role::Sum) return {};
            if (i == result.group_outputs.size()) result.group_outputs.push_back(role);
            else if (role == Role::NullableBigInt || result.group_outputs[i] == Role::Count)
                result.group_outputs[i] = role;
        }
    }
    return result;
}
} // namespace

bool is_duckdb_widened_bigint_literal(const d::Expression &expr) {
    using Cast = d::BoundCastExpression;
    if (expr.GetReturnType() != d::LogicalType::BIGINT || !Cast::IsCast(expr)) return false;
    const auto &cast = expr.Cast<d::BoundFunctionExpression>();
    if (!Cast::HasValidBindData(cast) || Cast::IsTryCast(cast)) return false;
    const auto &child = Cast::Child(cast);
    if (child.GetExpressionClass() != d::ExpressionClass::BOUND_CONSTANT ||
        child.GetReturnType() != d::LogicalType::INTEGER) return false;
    // Comparison binding uses the connection's casts. IsDefaultCast only
    // records the binding source, so compare the actual implementation.
    const auto builtin = Cast::AddDefaultCastToType(child.Copy(), d::LogicalType::BIGINT);
    const auto &bound = Cast::GetBoundCast(cast);
    return Cast::IsCast(*builtin) && !bound.GetCastData() && !bound.HasInitLocalState() &&
        bound.Equals(Cast::GetBoundCast(builtin->Cast<d::BoundFunctionExpression>()));
}

std::pair<LogicalType, bool> DuckDBProjection::output_type(size_t output, const LogicalSchema &source,
        const LogicalSchema *right) const {
    if (grouped()) {
        const auto role = group_outputs.at(output);
        if (role == GroupOutput::Sum) return {{LogicalTypeId::Decimal, 38, 0}, true};
        if (role == GroupOutput::Count) return {{LogicalTypeId::BigInt}, false};
        if (role == GroupOutput::NullableBigInt) return {{LogicalTypeId::BigInt}, true};
    }
    const auto ordinal = columns.at(grouped() ? 0 : output);
    if (shared_join()) right = &source;
    const auto &field = right && ordinal >= source.size() ? right->at(ordinal - source.size()) : source.at(ordinal);
    return {field.type, field.nullable};
}

bool DuckDBProjection::proves_required_outputs(const LogicalSchema &output) const {
    if (output.size() != width()) return false;
    for (size_t i = 0; i < output.size(); ++i) {
        if (output[i].nullable) continue;
        if (grouped()) {
            const auto role = group_outputs.at(i);
            if (role == GroupOutput::Count) continue;
            // A strict inner equality proves both key columns non-null.
            // SUM, MIN and MAX can still be NULL on an all-NULL group.
            if (role != GroupOutput::Key || !non_null.count(columns.front())) return false;
        } else if (!non_null.count(columns.at(i))) return false;
    }
    return true;
}

std::optional<DuckDBProjection> inspect_duckdb_join(d::LogicalOperator &root,
        size_t left_width, size_t right_width, const DuckDBFilterVisitor &visit) {
    return inspect_join(root, left_width, visit, [&](d::LogicalOperator &child, bool right, ColumnOrigins &columns) {
        return child.type == d::LogicalOperatorType::LOGICAL_GET && child.children.empty() &&
            scan_origins(child.Cast<d::LogicalGet>(), right ? right_width : left_width,
                right ? left_width : 0, columns);
    });
}

std::optional<DuckDBProjection> inspect_duckdb_projection(d::LogicalOperator &root, size_t source_width,
        const DuckDBFilterVisitor &visit) {
    DuckDBProjection result;
    using Op = d::LogicalOperatorType;
    if (root.type == Op::LOGICAL_MATERIALIZED_CTE)
        return inspect_shared_read(root.Cast<d::LogicalMaterializedCTE>(), source_width);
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
    d::LogicalAggregate *group = nullptr;
    Filters filters;
    if (node->type == Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        if (path.size() != 1 || node->children.size() != 1) return {};
        group = &node->Cast<d::LogicalAggregate>();
        node = node->children.front().get();
        if (!collect_filters(node, filters)) return {};
    }
    if (node->type != Op::LOGICAL_GET || !node->children.empty()) return std::nullopt;
    auto &get = node->Cast<d::LogicalGet>();
    ColumnOrigins columns;
    if (!scan_origins(get, source_width, 0, columns)) return {};
    if (group) {
        auto shape = inspect_group(root, *group, columns);
        if (!shape) return {};
        for (const auto *filter : filters) inspect_filter(*filter, columns, *shape, visit);
        return shape;
    }
    for (auto it = path.rbegin(); it != path.rend(); ++it) {
        auto &op = **it;
        if (op.type == Op::LOGICAL_FILTER) {
            if (op.HasProjectionMap() || op.expressions.empty()) return {};
            inspect_filter(op, columns, result, visit);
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
