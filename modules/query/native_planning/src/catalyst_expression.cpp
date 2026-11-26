#include <limits>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"

#include <cmath>
#include <duckdb/common/value_operations/value_operations.hpp>
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include <duckdb/planner/expression/expression_barrier.hpp>
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_element_at.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/exception/binder_exception.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>

namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
d::ExpressionType comparison_operation(const c::BinaryComparison &expression) {
    if (dynamic_cast<const c::EqualTo *>(&expression)) return d::ExpressionType::COMPARE_EQUAL;
    if (dynamic_cast<const c::EqualNullSafe *>(&expression)) return d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    if (dynamic_cast<const c::LessThan *>(&expression)) return d::ExpressionType::COMPARE_LESSTHAN;
    if (dynamic_cast<const c::LessThanOrEqual *>(&expression)) return d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
    if (dynamic_cast<const c::GreaterThan *>(&expression)) return d::ExpressionType::COMPARE_GREATERTHAN;
    if (dynamic_cast<const c::GreaterThanOrEqual *>(&expression)) return d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
    throw std::invalid_argument("Unported native comparison description");
}
// Fixed builtin comparison kernels produce Boolean values for these native
// representations. Collation/alias/extension and UNION domains need separate proof.
bool comparison_preserves_non_null(const d::LogicalType &type) {
    return !d::TypeVisitor::Contains(type, [](const d::LogicalType &part) {
        if (part.HasAlias() || part.id() == d::LogicalTypeId::UNION ||
            (part.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(part).empty())) return true;
        switch (part.InternalType()) {
        case d::PhysicalType::BOOL: case d::PhysicalType::INT8: case d::PhysicalType::INT16:
        case d::PhysicalType::INT32: case d::PhysicalType::INT64: case d::PhysicalType::INT128:
        case d::PhysicalType::UINT8: case d::PhysicalType::UINT16: case d::PhysicalType::UINT32:
        case d::PhysicalType::UINT64: case d::PhysicalType::UINT128: case d::PhysicalType::FLOAT:
        case d::PhysicalType::DOUBLE: case d::PhysicalType::VARCHAR: case d::PhysicalType::INTERVAL:
        case d::PhysicalType::STRUCT: case d::PhysicalType::LIST: case d::PhysicalType::ARRAY: return false;
        default: return true;
        }
    });
}
} // namespace
// Each compile owns its lexical frames. The frame contains only native plan
// definitions; DuckDB owns all per-row/per-element values and execution state.
struct CatalystExpressionCompiler::CompilationScope {
    CompilationScope *parent = nullptr;
    bool boolean_expression = false;
    bool boolean_context() const { return boolean_expression || (parent && parent->boolean_context()); }
    std::vector<d::LogicalType> slots;
    struct Parameter {
        execution::PlanningBorrow<const c::NamedLambdaVariable> variable;
        d::unique_ptr<d::Expression> expression;
    };
    std::vector<Parameter> parameters;
    struct Capture {
        c::Expression::Ptr source;
        d::idx_t slot;
    };
    std::vector<Capture> captured;
    d::vector<d::unique_ptr<d::Expression>> native_captures;
};
d::unique_ptr<d::Expression> CatalystExpressionCompiler::compile(const c::Expression::Ptr &expression) const {
    if (!expression || !expression->resolved()) throw std::invalid_argument("Catalyst native compilation requires a resolved expression");
    CompilationScope scope;
    for (size_t i = 0; i < input_.size(); ++i) scope.slots.push_back(input_[i]->data_type());
    return compile_bound(c::BindReferences::bind_reference(expression, input_), scope);
}
bool CatalystExpressionCompiler::can_unwrap_numeric_cast(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            !conversion->deterministic() || conversion->child()->throwable() || conversion->child()->foldable() ||
            !conversion->native_binding()->null_intolerant) return false;
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    using Id = d::LogicalTypeId;
    const auto rank = [](Id id) {
        switch (id) {
        case Id::TINYINT: return 0; case Id::SMALLINT: return 1;
        case Id::INTEGER: return 2; case Id::BIGINT: return 3;
        case Id::FLOAT: return 4; case Id::DOUBLE: return 5;
        default: return -1;
        }
    };
    if (source.HasAlias() || target.HasAlias() ||
            (rank(target.id()) < 0 && target.id() != Id::DECIMAL)) return false;
    // Spark canUnwrapCast / UpCastRule, restricted to their numeric types.
    if (source.id() == Id::BOOLEAN) {
        if (!is_lossless_boolean_numeric_cast(conversion)) return false;
        bool builtin = false;
        connection_.context->RunFunctionInTransaction([&] {
            const auto &casts = d::CastFunctionSet::Get(*connection_.context);
            builtin = !casts.CanOverrideDefaultCast(source, target) && !casts.CanOverrideDefaultCast(target, source);
        });
        return builtin;
    }
    if (rank(source.id()) < 0 && source.id() != Id::DECIMAL) return false;
    if ((source.id() == Id::INTEGER && target.id() == Id::FLOAT) ||
            (source.id() == Id::BIGINT && (target.id() == Id::FLOAT || target.id() == Id::DOUBLE))) return false;
    bool eligible = source.EqualsIncludingCollation(target);
    if (source.id() == Id::DECIMAL || target.id() == Id::DECIMAL) {
        // Preserve Spark DecimalType eligibility first, then separately
        // require DuckDB invertibility (BIGINT decimal widths differ).
        if (rank(source.id()) >= 4 || rank(target.id()) >= 4) return false;
        const auto spark_digits = [&](const d::LogicalType &type) -> int {
            switch (type.id()) {
            case Id::TINYINT: return 3; case Id::SMALLINT: return 5;
            case Id::INTEGER: return 10; case Id::BIGINT: return 20;
            default: return d::DecimalType::GetWidth(type);
            }
        };
        const int source_scale = source.id() == Id::DECIMAL ? d::DecimalType::GetScale(source) : 0;
        const int target_scale = target.id() == Id::DECIMAL ? d::DecimalType::GetScale(target) : 0;
        const bool spark_up_cast = target.id() == Id::DECIMAL
            ? target_scale >= source_scale && spark_digits(target) - target_scale >= spark_digits(source) - source_scale
            : source_scale == 0 && spark_digits(source) < spark_digits(target);
        eligible = spark_up_cast && d::BoundCastExpression::CastIsInvertible(source, target);
    } else eligible = eligible || rank(source.id()) < rank(target.id());
    if (!eligible) return false;
    bool builtin = false;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*connection_.context);
        builtin = !casts.CanOverrideDefaultCast(source, target) && !casts.CanOverrideDefaultCast(target, source);
    });
    return builtin;
}
std::optional<std::tuple<std::optional<d::Value>, int, int, int>> CatalystExpressionCompiler::unwrap_numeric_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || !can_unwrap_numeric_cast(conversion) ||
            !literal->data_type().EqualsIncludingCollation(conversion->data_type())) return {};
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    using Id = d::LogicalTypeId;
    const auto compare = [](const d::Value &left, const d::Value &right) {
        return d::ValueOperations::Equals(left, right) ? 0 : (d::ValueOperations::LessThan(left, right) ? -1 : 1);
    };
    std::optional<std::tuple<std::optional<d::Value>, int, int, int>> result;
    connection_.context->RunFunctionInTransaction([&] {
        std::optional<std::pair<d::Value, d::Value>> range;
        switch (source.id()) {
        case Id::BOOLEAN: range = std::make_pair(d::Value::BOOLEAN(false), d::Value::BOOLEAN(true)); break;
        case Id::TINYINT: range = std::make_pair(d::Value::TINYINT(INT8_MIN), d::Value::TINYINT(INT8_MAX)); break;
        case Id::SMALLINT: range = std::make_pair(d::Value::SMALLINT(INT16_MIN), d::Value::SMALLINT(INT16_MAX)); break;
        case Id::INTEGER: range = std::make_pair(d::Value::INTEGER(INT32_MIN), d::Value::INTEGER(INT32_MAX)); break;
        case Id::BIGINT: range = std::make_pair(d::Value::BIGINT(INT64_MIN), d::Value::BIGINT(INT64_MAX)); break;
        case Id::FLOAT: range = std::make_pair(d::Value::FLOAT(-std::numeric_limits<float>::infinity()), d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN())); break;
        case Id::DOUBLE: range = std::make_pair(d::Value::DOUBLE(-std::numeric_limits<double>::infinity()), d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())); break;
        default: break; // Spark deliberately has no Decimal range.
        }
        std::string error;
        int min_cmp = 1, max_cmp = -1;
        if (range) {
            const auto low = range->first.TryCastAs(*connection_.context, target, &error, true);
            const auto high = range->second.TryCastAs(*connection_.context, target, &error, true);
            if (!low || !high || low->IsNull() || high->IsNull()) return;
            min_cmp = compare(literal->value(), *low);
            max_cmp = compare(literal->value(), *high);
            if (min_cmp <= 0 || max_cmp >= 0) {
                result = std::make_tuple(std::optional<d::Value>(max_cmp >= 0 ? range->second : range->first), min_cmp, max_cmp, 0);
                return;
            }
        }
        const auto inverse = literal->value().TryCastAs(*connection_.context, source, &error, true);
        if (!inverse || inverse->IsNull()) return;
        const auto roundtrip = inverse->TryCastAs(*connection_.context, target, &error, true);
        if (!roundtrip || roundtrip->IsNull()) return;
        result = std::make_tuple(std::optional<d::Value>(*inverse), min_cmp, max_cmp, compare(literal->value(), *roundtrip));
    });
    return result;
}
std::optional<std::pair<std::vector<d::Value>, bool>> CatalystExpressionCompiler::unwrap_temporal_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!conversion || !literal || literal->value().IsNull() || !conversion->binding_matches_input() ||
            conversion->is_try_cast() || !conversion->deterministic() || conversion->child()->throwable() ||
            conversion->child()->foldable() || !conversion->native_binding()->null_intolerant) return {};
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    using Id = d::LogicalTypeId;
    const auto timestamp = [](Id id) { return id == Id::TIMESTAMP || id == Id::TIMESTAMP_TZ; };
    if (source.HasAlias() || target.HasAlias() || !target.EqualsIncludingCollation(literal->data_type()) ||
            !((timestamp(source.id()) && target.id() == Id::DATE) ||
              (source.id() == Id::DATE && timestamp(target.id())) ||
              (timestamp(source.id()) && timestamp(target.id())))) return {};
    bool builtin = false;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*connection_.context);
        builtin = !casts.CanOverrideDefaultCast(source, target) && !casts.CanOverrideDefaultCast(target, source);
    });
    if (!builtin) return {}; // Includes ICU/time-zone custom casts: no guessed session semantics.
    // Unlike Spark, native DATE covers values outside every TIMESTAMP's
    // range. Removing this cast could suppress an overflow for an input row.
    if (source.id() == Id::DATE) return {};
    // Evaluate checked DateAdd outside the cast transaction/binding boundary.
    std::optional<d::Value> next_day;
    if (target.id() == Id::DATE) {
        auto access = execution::CurrentAccess::get();
        const auto next = evaluate_for_folding(c::NodeFactory<c::DateAdd>::make(access, literal,
            c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(1))));
        if (!next.value()) return {};
        next_day = *next.value();
    }
    std::optional<std::pair<std::vector<d::Value>, bool>> result;
    connection_.context->RunFunctionInTransaction([&] {
        std::string error;
        const auto inverse = literal->value().TryCastAs(*connection_.context, source, &error, true);
        if (!inverse || inverse->IsNull()) return;
        const auto roundtrip = inverse->TryCastAs(*connection_.context, target, &error, true);
        if (!roundtrip || roundtrip->IsNull() || !d::ValueOperations::Equals(*roundtrip, literal->value())) return;
        if (target.id() != Id::DATE) {
            result = std::make_pair(std::vector<d::Value>{*inverse}, true);
            return;
        }
        // DateAdd is the existing native checked date+INTEGER operation;
        // never increment a date/timestamp representation in C++.
        const auto upper = next_day->TryCastAs(*connection_.context, source, &error, true);
        if (!upper || upper->IsNull() || !d::ValueOperations::LessThan(*inverse, *upper)) return;
        result = std::make_pair(std::vector<d::Value>{*inverse, *upper}, true);
    });
    return result;
}
std::optional<bool> CatalystExpressionCompiler::qualify_up_cast(const d::LogicalType &source, const d::LogicalType &target) const {
    if (!source.IsComplete() || !target.IsComplete()) throw std::invalid_argument("UpCast qualification requires complete native types");
    const auto supported = [](const d::LogicalType &type) {
        return !type.HasAlias() && (type.IsIntegral() || type.id() == d::LogicalTypeId::DECIMAL);
    };
    if (!supported(source) || !supported(target)) return {};
    std::optional<bool> qualification;
    connection_.context->RunFunctionInTransaction([&] {
        if (!d::CastFunctionSet::Get(*connection_.context).CanOverrideDefaultCast(source, target))
            qualification = d::BoundCastExpression::CastIsInvertible(source, target);
    });
    return qualification;
}
bool CatalystExpressionCompiler::is_lossless_decimal_widening(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            !conversion->deterministic() || conversion->child()->throwable() || conversion->child()->foldable() ||
            !conversion->native_binding()->null_intolerant) return false;
    const auto source=conversion->child()->data_type(), target=conversion->data_type();
    if (source.id()!=d::LogicalTypeId::DECIMAL || target.id()!=d::LogicalTypeId::DECIMAL ||
            source.HasAlias() || target.HasAlias() || source.EqualsIncludingCollation(target)) return false;
    bool result=false;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts=d::CastFunctionSet::Get(*connection_.context);
        result=!casts.CanOverrideDefaultCast(source,target) && !casts.CanOverrideDefaultCast(target,source) &&
            d::BoundCastExpression::CastIsInvertible(source,target);
    });
    return result;
}
bool CatalystExpressionCompiler::is_lossless_integral_decimal_cast(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            !conversion->deterministic() || conversion->child()->throwable() || conversion->child()->foldable() ||
            !conversion->native_binding()->null_intolerant) return false;
    const auto source=conversion->child()->data_type(),target=conversion->data_type();
    using Id=d::LogicalTypeId;
    if ((source.id()!=Id::TINYINT && source.id()!=Id::SMALLINT && source.id()!=Id::INTEGER && source.id()!=Id::BIGINT) ||
            source.HasAlias() || target.HasAlias() || target.id()!=Id::DECIMAL) return false;
    bool result=false;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts=d::CastFunctionSet::Get(*connection_.context);
        result=!casts.CanOverrideDefaultCast(source,target) && !casts.CanOverrideDefaultCast(target,source) &&
            d::BoundCastExpression::CastIsInvertible(source,target);
    });
    return result;
}
std::optional<d::Value> CatalystExpressionCompiler::unwrap_decimal_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || (!is_lossless_decimal_widening(conversion) && !is_lossless_integral_decimal_cast(conversion))) return {};
    const auto source=conversion->child()->data_type(), target=conversion->data_type();
    if (!target.EqualsIncludingCollation(literal->data_type())) return {};
    std::optional<d::Value> result;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts=d::CastFunctionSet::Get(*connection_.context);
        if (casts.CanOverrideDefaultCast(source,target) || casts.CanOverrideDefaultCast(target,source) ||
                !d::BoundCastExpression::CastIsInvertible(source,target)) return;
        std::string error;
        const auto narrowed=literal->value().TryCastAs(*connection_.context,source,&error,true);
        if (!narrowed || narrowed->IsNull()) return;
        const auto roundtrip=narrowed->TryCastAs(*connection_.context,target,&error,true);
        if (roundtrip && !roundtrip->IsNull() && d::ValueOperations::Equals(*roundtrip,literal->value())) result=*narrowed;
    });
    return result;
}
std::optional<std::pair<d::Value,int>> CatalystExpressionCompiler::rounded_decimal_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || !is_lossless_decimal_widening(conversion)) return {};
    const auto source=conversion->child()->data_type(),target=conversion->data_type();
    if (!target.EqualsIncludingCollation(literal->data_type())) return {};
    std::optional<std::pair<d::Value,int>> result;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts=d::CastFunctionSet::Get(*connection_.context);
        if (casts.CanOverrideDefaultCast(source,target) || casts.CanOverrideDefaultCast(target,source) ||
                !d::BoundCastExpression::CastIsInvertible(source,target)) return;
        std::string error;
        const auto narrowed=literal->value().TryCastAs(*connection_.context,source,&error,true);
        if (!narrowed || narrowed->IsNull()) return;
        const auto roundtrip=narrowed->TryCastAs(*connection_.context,target,&error,true);
        if (!roundtrip || roundtrip->IsNull()) return;
        if (d::ValueOperations::LessThan(literal->value(),*roundtrip)) result=std::make_pair(*narrowed,-1);
        else if (d::ValueOperations::GreaterThan(literal->value(),*roundtrip)) result=std::make_pair(*narrowed,1);
    });
    return result;
}
bool CatalystExpressionCompiler::is_lossless_boolean_numeric_cast(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            !conversion->deterministic() || conversion->child()->throwable() || conversion->child()->foldable() ||
            !conversion->native_binding()->null_intolerant) return false;
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    if (source != d::LogicalType::BOOLEAN || target.HasAlias()) return false;
    using Id = d::LogicalTypeId;
    if (target.id()!=Id::TINYINT && target.id()!=Id::SMALLINT && target.id()!=Id::INTEGER && target.id()!=Id::BIGINT && target.id()!=Id::FLOAT && target.id()!=Id::DOUBLE && target.id()!=Id::DECIMAL) return false;
    bool qualified = false;
    connection_.context->RunFunctionInTransaction([&] {
        if (d::CastFunctionSet::Get(*connection_.context).CanOverrideDefaultCast(source,target)) return;
        if (target.id()!=Id::DECIMAL) { qualified=!conversion->throwable(); return; }
        // BOOLEAN has exactly two nonnull inputs. Prove their actual native
        // mapping instead of assuming decimal true is the numeric value one.
        std::string error;
        const auto low=d::Value::BOOLEAN(false).TryCastAs(*connection_.context,target,&error,true);
        const auto high=d::Value::BOOLEAN(true).TryCastAs(*connection_.context,target,&error,true);
        qualified=low && high && !low->IsNull() && !high->IsNull() && d::ValueOperations::LessThan(*low,*high);
    });
    return qualified;
}
bool CatalystExpressionCompiler::is_lossless_boolean_integral_cast(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion) return false;
    const auto id=conversion->data_type().id();
    if (id!=d::LogicalTypeId::TINYINT && id!=d::LogicalTypeId::SMALLINT && id!=d::LogicalTypeId::INTEGER && id!=d::LogicalTypeId::BIGINT) return false;
    return is_lossless_boolean_numeric_cast(conversion);
}
std::optional<std::pair<int,int>> CatalystExpressionCompiler::boolean_numeric_literal_order(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || !is_lossless_boolean_numeric_cast(conversion)) return {};
    const auto target=conversion->data_type();
    if ((target.id()!=d::LogicalTypeId::DECIMAL && target!=d::LogicalType::FLOAT && target!=d::LogicalType::DOUBLE) || !target.EqualsIncludingCollation(literal->data_type())) return {};
    std::optional<std::pair<int,int>> result;
    connection_.context->RunFunctionInTransaction([&] {
        if (d::CastFunctionSet::Get(*connection_.context).CanOverrideDefaultCast(d::LogicalType::BOOLEAN,target)) return;
        std::string error;
        const auto zero=d::Value::BOOLEAN(false).TryCastAs(*connection_.context,target,&error,true);
        const auto one=d::Value::BOOLEAN(true).TryCastAs(*connection_.context,target,&error,true);
        if (!zero || !one || zero->IsNull() || one->IsNull()) return;
        const auto compare=[&](const d::Value &bound) {
            if (d::ValueOperations::LessThan(literal->value(),bound)) return -1;
            if (d::ValueOperations::GreaterThan(literal->value(),bound)) return 1;
            return 0;
        };
        result=std::make_pair(compare(*zero),compare(*one));
    });
    return result;
}
std::optional<std::pair<int,int>> CatalystExpressionCompiler::boolean_floating_literal_order(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!conversion || (conversion->data_type()!=d::LogicalType::FLOAT && conversion->data_type()!=d::LogicalType::DOUBLE)) return {};
    return boolean_numeric_literal_order(conversion,literal);
}
bool CatalystExpressionCompiler::is_lossless_floating_widening(
        const execution::PlanningBorrow<const c::Cast> &conversion) const {
    if (!conversion || !conversion->binding_matches_input() || conversion->is_try_cast() ||
            !conversion->deterministic() || conversion->throwable() || conversion->child()->foldable()) return false;
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    if (source.HasAlias() || target.HasAlias()) return false;
    using Id = d::LogicalTypeId;
    const bool small = source.id() == Id::TINYINT || source.id() == Id::SMALLINT;
    const bool supported = (target.id() == Id::FLOAT && small) ||
        (target.id() == Id::DOUBLE && (small || source.id() == Id::INTEGER || source.id() == Id::FLOAT));
    if (!supported) return false;
    bool qualified = false;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*connection_.context);
        qualified = !casts.CanOverrideDefaultCast(source, target) && !casts.CanOverrideDefaultCast(target, source);
    });
    return qualified;
}
std::optional<d::Value> CatalystExpressionCompiler::unwrap_floating_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || !is_lossless_floating_widening(conversion)) return {};
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    if (!target.EqualsIncludingCollation(literal->data_type())) return {};
    std::optional<d::Value> result;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*connection_.context);
        // Neither proof nor optional constant evaluation may invoke an unused
        // custom bind callback. Keep the existing generic widening fact intact.
        if (casts.CanOverrideDefaultCast(source, target) || casts.CanOverrideDefaultCast(target, source)) return;
        std::string error;
        const auto narrowed = literal->value().TryCastAs(*connection_.context, source, &error, true);
        if (!narrowed || narrowed->IsNull()) return;
        const auto roundtrip = narrowed->TryCastAs(*connection_.context, target, &error, true);
        // DuckDB Equals, including NaN and signed-zero semantics; no C++ float
        // comparison or Spark truncation/rounding implementation is substituted.
        if (roundtrip && !roundtrip->IsNull() && d::ValueOperations::Equals(*roundtrip, literal->value())) result = *narrowed;
    });
    return result;
}
int CatalystExpressionCompiler::floating_comparison_endpoint(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!conversion || conversion->child()->data_type() != d::LogicalType::FLOAT ||
            conversion->data_type() != d::LogicalType::DOUBLE) return 0;
    const auto value = unwrap_floating_literal(conversion, literal);
    if (!value) return 0;
    if (d::ValueOperations::Equals(*value, d::Value::FLOAT(std::numeric_limits<float>::quiet_NaN()))) return 1;
    if (d::ValueOperations::Equals(*value, d::Value::FLOAT(-std::numeric_limits<float>::infinity()))) return -1;
    return 0;
}
std::optional<std::pair<d::Value, int>> CatalystExpressionCompiler::rounded_floating_literal(
        const execution::PlanningBorrow<const c::Cast> &conversion,
        const execution::PlanningBorrow<const c::Literal> &literal) const {
    if (!literal || literal->value().IsNull() || !is_lossless_floating_widening(conversion)) return {};
    const auto source = conversion->child()->data_type(), target = conversion->data_type();
    if (!target.EqualsIncludingCollation(literal->data_type()) || !std::isfinite(literal->value().GetValue<double>())) return {};
    std::optional<std::pair<d::Value, int>> result;
    connection_.context->RunFunctionInTransaction([&] {
        const auto &casts = d::CastFunctionSet::Get(*connection_.context);
        if (casts.CanOverrideDefaultCast(source, target) || casts.CanOverrideDefaultCast(target, source)) return;
        std::string error;
        const auto narrowed = literal->value().TryCastAs(*connection_.context, source, &error, true);
        if (!narrowed || narrowed->IsNull()) return;
        const auto roundtrip = narrowed->TryCastAs(*connection_.context, target, &error, true);
        if (!roundtrip || roundtrip->IsNull()) return;
        if (d::ValueOperations::LessThan(literal->value(), *roundtrip)) result = std::make_pair(*narrowed, -1);
        else if (d::ValueOperations::GreaterThan(literal->value(), *roundtrip)) result = std::make_pair(*narrowed, 1);
    });
    return result;
}
bool CatalystExpressionCompiler::is_safe_numeric_widening(const d::LogicalType &source, const d::LogicalType &target) const {
    if (!source.IsComplete() || !target.IsComplete()) throw std::invalid_argument("numeric cast proof requires complete native types");
    const auto numeric = [](const d::LogicalType &type) {
        return !type.HasAlias() && (type.IsIntegral() || type.id() == d::LogicalTypeId::DECIMAL ||
            type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE);
    };
    if (!numeric(source) || !numeric(target)) return false;
    bool safe = false;
    connection_.context->RunFunctionInTransaction([&] {
        // Default-only registration probing never invokes the unused user bind callback.
        safe = !d::CastFunctionSet::Get(*connection_.context).CanOverrideDefaultCast(source, target) &&
            d::BoundCastExpression::CastIsInvertible(source, target);
    });
    return safe;
}
execution::PlanningBorrow<const c::Cast> CatalystExpressionCompiler::bind_cast(const execution::PlanningBorrow<const c::Cast> &expression) const {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Cast binding requires a resolved child");
    // Type-only binding must never evaluate the actual child (including a
    // constant that would throw). Input slot 0 is a metadata binding probe.
    const auto source = expression->child()->data_type();
    auto native = bind_native_cast(connection_, d::make_uniq<d::BoundReferenceExpression>(source, 0),
        expression->data_type(), expression->is_try_cast());
    if (!native->GetReturnType().EqualsIncludingCollation(expression->data_type()))
        throw std::invalid_argument("Native cast binding returned a different target type");
    const auto facts = native_expression_properties(*native);
    c::NativeCastBinding binding{source, expression->data_type(), expression->mode(), facts.consistent,
        facts.volatile_expression, facts.can_throw, native->PropagatesNullValues()};
    const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(native.get());
    binding.identity = reference && reference->Index() == 0 && source.EqualsIncludingCollation(expression->data_type());
    binding.safe_numeric_widening = is_safe_numeric_widening(source, expression->data_type());
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::BinaryComparison> CatalystExpressionCompiler::bind_equality(const execution::PlanningBorrow<const c::BinaryComparison> &expression) const {
    if (!expression || (!dynamic_cast<const c::EqualTo *>(expression.operator->()) && !dynamic_cast<const c::EqualNullSafe *>(expression.operator->())))
        throw std::invalid_argument("Equality binding requires an equality description");
    return bind_comparison(expression);
}
execution::PlanningBorrow<const c::BinaryComparison> CatalystExpressionCompiler::bind_comparison(const execution::PlanningBorrow<const c::BinaryComparison> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("Comparison binding requires resolved operands");
    comparison_operation(*expression); // Reject unported subclasses before publishing facts.
    const auto type = expression->left()->data_type();
    if (!type.EqualsIncludingCollation(expression->right()->data_type())) throw std::invalid_argument("Comparison binding requires identically typed operands");
    const bool ordering = expression->is_ordering_comparison();
    const std::vector<d::ExpressionType> operations = ordering ? std::vector<d::ExpressionType>{
        d::ExpressionType::COMPARE_LESSTHAN,d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
        d::ExpressionType::COMPARE_GREATERTHAN,d::ExpressionType::COMPARE_GREATERTHANOREQUALTO} :
        std::vector<d::ExpressionType>{d::ExpressionType::COMPARE_EQUAL,d::ExpressionType::COMPARE_NOT_DISTINCT_FROM};
    c::NativeComparisonBinding binding{type,true,false,false,true,!ordering && type.IsIntegral() && !type.HasAlias(),ordering};
    binding.non_null_inputs_produce_non_null = comparison_preserves_non_null(type);
    // Share conservative type facts across each source canonicalization family.
    // Type-only slot probes never evaluate the user's children.
    for (auto operation : operations) {
        auto native = bind_native_comparison(connection_,d::make_uniq<d::BoundReferenceExpression>(type,0),
            d::make_uniq<d::BoundReferenceExpression>(type,1),operation);
        const auto facts = native_expression_properties(*native);
        // PushCollation can consult session defaults and user collations even
        // when input_type itself has no collation. Prove the actual operands
        // stayed direct references; unknown transformations remain conservative.
        const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(native.get());
        bool direct = function && function->GetChildren().size() == 2;
        if (direct) for (size_t i = 0; i < 2; ++i) {
            const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[i].get());
            direct = direct && reference && reference->Index() == i && reference->GetReturnType().EqualsIncludingCollation(type);
        }
        binding.non_null_inputs_produce_non_null &= direct;
        binding.consistent &= facts.consistent;
        binding.volatile_expression |= facts.volatile_expression;
        binding.can_throw |= facts.can_throw;
        if (operation != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) binding.null_intolerant &= native->PropagatesNullValues();
    }
    // Equality substitution additionally needs value-identity proof; nocase
    // strings and signed floating zero remain excluded as before.
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::SortOrder> CatalystExpressionCompiler::bind_order(const execution::PlanningBorrow<const c::SortOrder> &order) const {
    if (!order || !order->children_resolved()) throw std::invalid_argument("Native order binding requires resolved key descriptions");
    const auto type=order->data_type();
    auto native=prepare_native_order_key(connection_,d::make_uniq<d::BoundReferenceExpression>(type,0));
    return order->with_native_binding({type,native->GetReturnType()});
}
execution::PlanningBorrow<const c::InSubquery> CatalystExpressionCompiler::bind_in_subquery(const execution::PlanningBorrow<const c::InSubquery> &expression) const {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("InSubquery binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.message != "NATIVE_IN_SUBQUERY_NOT_BOUND" && check.is_failure()) throw std::invalid_argument(check.message);
    c::NativeInSubqueryBinding binding;
    for (const auto &value : expression->values()) binding.value_types.push_back(value->data_type());
    for (const auto &value : expression->query()->child_outputs()) binding.query_types.push_back(value->data_type());
    auto value = expression->value();
    if (const auto row = access.cast<const c::CreateNamedStruct>(value); expression->values().size() > 1 && row) {
        const auto prepared = bind_named_struct(row); binding.row = prepared->native_binding(); value = prepared;
    }
    const auto order = bind_order(c::NodeFactory<c::SortOrder>::make(access, value, c::SortDirection::ascending()));
    binding.ordering = *order->native_binding();
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::In> CatalystExpressionCompiler::bind_in(const execution::PlanningBorrow<const c::In> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("In binding requires resolved operands");
    const auto type = expression->value()->data_type();
    d::vector<d::unique_ptr<d::Expression>> probes;
    for (const auto &child : expression->children()) {
        if (!type.EqualsIncludingCollation(child->data_type())) throw std::invalid_argument("In binding requires identically typed operands");
        probes.push_back(d::make_uniq<d::BoundReferenceExpression>(type, probes.size()));
    }
    auto native = bind_native_in(connection_, std::move(probes), expression->legacy_null_in_empty_behavior());
    const auto facts = native_expression_properties(*native);
    return expression->with_native_binding({type, expression->list().size(), expression->legacy_null_in_empty_behavior(),
        facts.consistent, facts.volatile_expression, facts.can_throw});
}
execution::PlanningBorrow<const c::InSet> CatalystExpressionCompiler::bind_in_set(const execution::PlanningBorrow<const c::InSet> &expression) const {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("InSet binding requires a resolved child");
    const auto type = expression->child()->data_type();
    d::vector<d::unique_ptr<d::Expression>> probes;
    probes.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
    for (const auto &value : expression->hset()) {
        if (!type.EqualsIncludingCollation(value.type())) throw std::invalid_argument("InSet binding requires identically typed operands");
        // Native comparison preparation distinguishes literal constants from
        // references. Keep the real static candidates; only the user's child
        // is a non-evaluated slot probe.
        probes.push_back(d::make_uniq<d::BoundConstantExpression>(value));
    }
    auto native = bind_native_in(connection_, std::move(probes), expression->legacy_null_in_empty_behavior());
    const auto facts = native_expression_properties(*native);
    return expression->with_native_binding({type, expression->hset().size(), expression->legacy_null_in_empty_behavior(),
        facts.consistent, facts.volatile_expression, facts.can_throw});
}
execution::PlanningBorrow<const c::SpecifiedWindowFrame> CatalystExpressionCompiler::bind_window_frame(
    const execution::PlanningBorrow<const c::SpecifiedWindowFrame> &frame) const {
    auto access = execution::CurrentAccess::get();
    if (!frame) throw std::invalid_argument("null native window frame");
    const auto check = frame->check_input_data_types();
    // Structural/type failures take precedence. Never execute an expression
    // merely to check a frame that has already failed an earlier source rule.
    if (check.message != "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND") return frame;
    auto comparison = bind_comparison(c::NodeFactory<c::GreaterThan>::make(access, frame->lower(), frame->upper()));
    const auto value = evaluate_constant(comparison);
    if (value.type() != d::LogicalType::BOOLEAN) throw std::logic_error("native frame comparison is not BOOLEAN");
    return frame->with_native_comparison({frame->lower(), frame->upper(), !value.IsNull() && value.GetValue<bool>()});
}
execution::PlanningBorrow<const c::WindowSpecDefinition> CatalystExpressionCompiler::bind_window_spec(
    const execution::PlanningBorrow<const c::WindowSpecDefinition> &spec) const {
    auto access = execution::CurrentAccess::get();
    if (!spec) throw std::invalid_argument("null native window specification");
    auto frame = spec->frame_specification();
    if (auto specified = access.cast<const c::SpecifiedWindowFrame>(frame)) frame = bind_window_frame(specified);
    c::SortOrder::Ordering orders;
    for (const auto &order : spec->order_spec()) orders.push_back(order->child()->resolved() ? bind_order(order) : order);
    auto result = c::CurrentOrigin::with_origin(spec->origin(), [&] {
        return c::NodeFactory<c::WindowSpecDefinition>::make(access, c::Expression::Children(spec->partition_spec().begin(), spec->partition_spec().end()), std::move(orders), std::move(frame), spec->native_binding());
    });
    result->copy_tags_from(*spec);
    if (result->check_input_data_types().message != "NATIVE_RANGE_FRAME_NOT_BOUND") return result;
    const auto specified = access.cast<const c::SpecifiedWindowFrame>(result->frame_specification());
    if (!specified->children_resolved() || !result->order_spec()[0]->child()->resolved()) return result;
    const auto order_type = result->order_spec()[0]->data_type();
    const auto offset_type = specified->value_boundary()[0]->data_type();
    bool accepted = true;
    for (const auto &operation : {std::string("+"), std::string("-")}) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(order_type, 0));
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(offset_type, 1));
        try { bind_native_scalar(connection_, "main", operation, std::move(arguments), true); }
        catch (const std::exception &error) {
            // RunFunctionInTransaction preserves native ErrorData, but may
            // rethrow it without the original C++ exception subclass.
            const d::ErrorData native_error(error);
            const auto subtype = native_error.ExtraInfo().find("error_subtype");
            if (native_error.Type() != d::ExceptionType::BINDER || subtype == native_error.ExtraInfo().end() ||
                subtype->second != "NO_MATCHING_FUNCTION") throw;
            accepted = false; break;
        }
    }
    return result->with_native_binding({order_type, offset_type, accepted});
}
std::optional<c::AnnotatedType> CatalystExpressionCompiler::find_unpivot_type(const std::vector<c::AnnotatedType> &inputs) const {
    std::vector<d::LogicalType> types; for (const auto &input : inputs) types.push_back(input.native_type);
    const auto target = find_native_unpivot_type(connection_, types);
    if (!target) return {};
    return c::AnnotatedType(*target, c::merge_common_type_annotations(*target, inputs));
}
std::optional<c::AnnotatedType> CatalystExpressionCompiler::find_set_operation_type(const std::vector<c::AnnotatedType> &inputs,
    bool can_contain_nulls) const {
    std::vector<d::LogicalType> types;
    for (const auto &input : inputs) types.push_back(input.native_type);
    const auto target = find_native_set_operation_type(connection_, types, can_contain_nulls);
    return c::AnnotatedType(target, c::merge_common_type_annotations(target, inputs));
}
c::TypeCheckResult CatalystExpressionCompiler::check_grouping_type(const d::LogicalType &type) const {
    if (native_grouping_type_supported(connection_, type)) return {};
    return {c::TypeCheckResult::Kind::DataTypeMismatch, "native grouping key type is unsupported", {}};
}
d::BoundOrderByNode CatalystExpressionCompiler::compile_order(const c::SortOrder &order) const {
    if (!order.resolved()) throw std::invalid_argument("Native order compilation requires resolved key descriptions with capability binding");
    auto key=prepare_native_order_key(connection_,compile(order.child()));
    if (!key->GetReturnType().EqualsIncludingCollation(order.native_binding()->prepared_type))
        throw std::invalid_argument("Native order preparation differs from bound type facts");
    return d::BoundOrderByNode(order.is_ascending() ? d::OrderType::ASCENDING : d::OrderType::DESCENDING,
        order.null_ordering().is_nulls_first() ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST,std::move(key));
}
execution::PlanningBorrow<const c::UpdateFields> CatalystExpressionCompiler::bind_update_fields(const execution::PlanningBorrow<const c::UpdateFields> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native UpdateFields binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success()) return expression;
    if (check.message != "NATIVE_UPDATE_FIELDS_NOT_BOUND") throw std::invalid_argument(check.message);
    c::NativeUpdateFieldsBinding binding;
    d::vector<d::unique_ptr<d::Expression>> values;
    for (const auto &field : expression->new_fields()) {
        binding.names.push_back(field.name);
        binding.types.push_back(field.data_type);
        values.push_back(d::make_uniq<d::BoundReferenceExpression>(field.data_type, 0));
    }
    auto constructor = bind_native_struct(connection_, binding.names, std::move(values));
    binding.result_type = constructor->GetReturnType();
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::Stack> CatalystExpressionCompiler::bind_stack(const execution::PlanningBorrow<const c::Stack> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native Stack binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success() || check.message != "NATIVE_STACK_NUM_ROWS_NOT_BOUND") return expression;
    const auto value = evaluate_constant(expression->children()[0]);
    if (value.type() != d::LogicalType::INTEGER) throw std::logic_error("native Stack numRows type changed");
    return expression->with_native_binding({expression->children()[0], value.IsNull() ? 0 : value.GetValue<int32_t>()});
}
execution::PlanningBorrow<const c::CreateNamedStruct> CatalystExpressionCompiler::bind_named_struct(const execution::PlanningBorrow<const c::CreateNamedStruct> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native struct binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success() || check.message != "NATIVE_NAMED_STRUCT_NOT_BOUND") return expression;
    c::NativeNamedStructBinding binding;
    binding.name_expressions = expression->name_exprs();
    std::vector<std::string> names;
    bool has_null = false;
    for (const auto &name : binding.name_expressions) {
        const auto value = evaluate_constant(name);
        if (value.IsNull()) { binding.names.push_back({}); has_null = true; }
        else { auto text = value.GetValue<std::string>(); binding.names.push_back(text); names.push_back(std::move(text)); }
    }
    d::vector<d::unique_ptr<d::Expression>> arguments;
    for (const auto &value : expression->val_exprs()) {
        const auto type = value->data_type(); binding.value_types.push_back(type);
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
    }
    if (!has_null) binding.result_type = bind_native_struct(connection_, names, std::move(arguments))->GetReturnType();
    auto result = expression->with_native_binding(std::move(binding));
    result->check_input_data_types(); return result;
}
bool CatalystExpressionCompiler::map_lookup_rewrite_keys_safe(const c::CreateMap &map, const c::Expression::Ptr &key) const {
    auto access = execution::CurrentAccess::get();
    const auto check = map.check_input_data_types();
    if (check.is_failure()) throw std::invalid_argument(check.message);
    if (!key || !key->resolved()) throw std::invalid_argument("map rewrite requires resolved lookup key");
    const auto key_type = d::MapType::KeyType(map.data_type());
    if (!key_type.EqualsIncludingCollation(key->data_type())) throw std::invalid_argument("map lookup key type differs");
    const bool unsupported = d::TypeVisitor::Contains(key_type, [&](const d::LogicalType &type) {
        // Visit original types: VisitReplace rebuilds containers and can erase
        // their alias. UNION equality can be NULL for an active NULL member;
        // nested INTERVAL sort keys are not normalized like SQL equality.
        if (type.HasAlias() || type.id() == d::LogicalTypeId::UNION || type.id() == d::LogicalTypeId::INTERVAL)
            return true;
        // These specialized representations require a separate equality proof.
        if (type.id() == d::LogicalTypeId::BIGNUM || type.id() == d::LogicalTypeId::BIT ||
            type.id() == d::LogicalTypeId::TYPE || type.id() == d::LogicalTypeId::GEOMETRY ||
            type.id() == d::LogicalTypeId::VARIANT) return true;
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty()) return true;
        // Same physical dispatch supported by fixed ListSearchOp, which is
        // called by map_extract_value. This is a type proof, not a value kernel.
        switch (type.InternalType()) {
        case d::PhysicalType::BOOL: case d::PhysicalType::INT8: case d::PhysicalType::INT16:
        case d::PhysicalType::INT32: case d::PhysicalType::INT64: case d::PhysicalType::INT128:
        case d::PhysicalType::UINT8: case d::PhysicalType::UINT16: case d::PhysicalType::UINT32:
        case d::PhysicalType::UINT64: case d::PhysicalType::UINT128: case d::PhysicalType::FLOAT:
        case d::PhysicalType::DOUBLE: case d::PhysicalType::VARCHAR: case d::PhysicalType::INTERVAL:
        case d::PhysicalType::STRUCT: case d::PhysicalType::LIST: case d::PhysicalType::ARRAY: return false;
        default: return true;
        }
    });
    if (unsupported) return false;
    auto equality = bind_native_comparison(connection_, d::make_uniq<d::BoundReferenceExpression>(key_type, 0),
        d::make_uniq<d::BoundReferenceExpression>(key_type, 1), d::ExpressionType::COMPARE_EQUAL);
    const auto *comparison = dynamic_cast<const d::BoundFunctionExpression *>(equality.get());
    if (!comparison || !d::BoundComparisonExpression::IsComparison(*comparison) ||
        d::BoundComparisonExpression::Left(*comparison).GetExpressionClass() != d::ExpressionClass::BOUND_REF ||
        d::BoundComparisonExpression::Right(*comparison).GetExpressionClass() != d::ExpressionClass::BOUND_REF) return false;
    c::Expression::Children validation;
    for (const auto &part : map.keys()) {
        if (!part->foldable() || !part->deterministic() || part->throwable()) return false;
        validation.push_back(part);
        validation.push_back(c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(0)));
    }
    auto result = evaluate_for_folding(c::NodeFactory<c::CreateMap>::make(access, std::move(validation), map.use_string_type_when_empty()));
    return result.value() != nullptr; // NULL/duplicate keys retain original runtime validation.
}
c::ConstantEvaluation CatalystExpressionCompiler::evaluate_for_folding(const c::Expression::Ptr &expression) const {
    // Compile/rebind outside the recoverable-evaluation boundary. An invalid
    // plan, missing function or changed environment must never become a tag.
    auto native = compile(expression);
    const auto facts = native_expression_properties(*native);
    if (!facts.foldable || !facts.consistent || facts.volatile_expression)
        return c::ConstantEvaluation::not_foldable();
    try {
        return c::ConstantEvaluation::evaluated(evaluate_native_constant(connection_, *native));
    } catch (const d::Exception &error) {
        // Use the fixed engine's execution-error classification, not message
        // matching or a C++ approximation of SQL failure domains.
        if (!d::Exception::IsExecutionError(d::ErrorData(error).Type())) throw;
        return c::ConstantEvaluation::failed(std::current_exception());
    }
}
d::Value CatalystExpressionCompiler::evaluate_constant(const c::Expression::Ptr &expression) const {
    auto native = compile(expression);
    return evaluate_native_constant(connection_, *native);
}
d::unique_ptr<d::Expression> CatalystExpressionCompiler::compile_bound(const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    struct RestoreBooleanContext {
        bool &slot;
        bool previous;
        ~RestoreBooleanContext() { slot=previous; }
    } restore_boolean{scope.boolean_expression,scope.boolean_expression};
    // Native expression rewrites (including MoveConstants and IN lowering)
    // apply in value positions too. Keep checked operands opaque throughout
    // a Boolean subtree without changing numeric Project optimization.
    scope.boolean_expression = scope.boolean_expression || expression->data_type()==d::LogicalType::BOOLEAN;
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto literal = access.cast<const c::Literal>(expression)) {
        result = d::make_uniq<d::BoundConstantExpression>(literal->value());
    } else if (auto pruning = access.cast<const c::DynamicPruningExpression>(expression)) {
        // Source eval/genCode delegates directly to the child. Preserve the
        // existing native expression and scope; no extra computation layer.
        result = compile_child(pruning->child());
    } else if (auto normalized = access.cast<const c::NormalizeNaNAndZero>(expression)) {
        result = restore_native_normalize_nan_and_zero(connection_, *normalized);
        auto child = compile_child(normalized->child());
        size_t external_slots = 0;
        // Ordinary traversal excludes lambda-local references. Only the
        // singleton-list input owns an external child occurrence.
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 ||
                !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::logic_error("NormalizeNaNAndZero native operand layout changed");
            ++external_slots;
            node = child->Copy();
        });
        if (external_slots != 1) throw std::logic_error("NormalizeNaNAndZero requires exactly one external child slot");
    } else if (auto tag = access.cast<const c::TaggingExpression>(expression)) {
        // constraintExpressions.scala:24-30 delegates evaluation/codegen to
        // the child. This marker neither computes nor certifies normalization.
        result = compile_child(tag->child());
    } else if (auto least = access.cast<const c::Least>(expression)) {
        result = restore_native_least(connection_, *least);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : least->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::logic_error("Least native operand layout changed");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto concat = access.cast<const c::Concat>(expression)) {
        result = restore_native_concat(connection_,*concat);
        d::vector<d::unique_ptr<d::Expression>> arguments;for(const auto &child:concat->children())arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()>=arguments.size()||!reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))throw std::logic_error("Native Concat argument layout differs");
            node=arguments[reference.Index()]->Copy();
        });
    } else if (auto math = access.cast<const c::LeafMathExpression>(expression)) {
        result = restore_native_leaf_math(connection_, *math);
    } else if (auto math = access.cast<const c::BinaryMathExpression>(expression)) {
        result = restore_native_binary_math(connection_, *math);
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : math->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::logic_error("Native binary math argument layout differs");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto string_unary = access.cast<const c::Length>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::BitLength>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::OctetLength>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::Ascii>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::Chr>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto like = access.cast<const c::Like>(expression)) {
        if (!like->binding_matches_input())
            throw std::invalid_argument("Unsupported Catalyst expression in native compiler: Like requires native binding");
        result = restore_native_like(connection_, *like);
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : like->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() ||
                !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::logic_error("Native Like argument layout differs");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto like = access.cast<const c::MultiLikeBase>(expression)) {
        if (!like->binding_matches_input())
            throw std::invalid_argument("Unsupported Catalyst expression in native compiler: MultiLike requires native binding");
        result = restore_native_multi_like(connection_, *like);
        const auto argument = compile_child(like->child());
        size_t external_references = 0;
        // DuckDB deliberately keeps lambda-local references outside this
        // iterator. Only the list_value input is replaced, exactly once.
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native MultiLike argument layout differs");
            ++external_references;
            node = argument->Copy();
        });
        if (external_references != 1) throw std::logic_error("Native MultiLike requires exactly one input evaluation");
    } else if (auto predicate = access.cast<const c::StringPredicate>(expression)) {
        result=restore_native_string_predicate(connection_,*predicate);
        std::vector<d::unique_ptr<d::Expression>> arguments;for(const auto &child:predicate->children())arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()>=arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))throw std::logic_error("Native string predicate argument layout differs");
            node=arguments[reference.Index()]->Copy();
        });
    } else if (dynamic_cast<const c::MapSort *>(expression.operator->()) || dynamic_cast<const c::MapFromArrays *>(expression.operator->())) {
        execution::PlanningBorrow<const c::NativeMapFunctionDefinition> function;
        if (auto sort = access.cast<const c::MapSort>(expression)) {
            if (!sort->binding_matches_input()) throw std::invalid_argument("MapSort input requires rebinding");
            function = sort->definition();
        } else {
            auto arrays = access.cast<const c::MapFromArrays>(expression);
            if (!arrays->binding_matches_input()) throw std::invalid_argument("MapFromArrays input requires rebinding");
            function = arrays->definition();
        }
        result = restore_native_map_function(connection_, *function);
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : expression->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::invalid_argument("native MAP function argument layout differs");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto key = access.cast<const c::CollationKey>(expression)) {
        result=restore_native_collation_key(connection_,*key);
        auto argument=compile_child(key->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::invalid_argument("Native collation key argument layout differs");
            node=argument->Copy();
        });
    } else if (auto conversion = access.cast<const c::CaseConversionExpression>(expression)) {
        result = restore_native_case_conversion(connection_,*conversion);
        const auto argument = compile_child(conversion->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0||!reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native case conversion argument layout differs");
            node=argument->Copy();
        });
    } else if (auto tagged = access.cast<const c::KnownNotNull>(expression)) {
        result = compile_child(tagged->child());
    } else if (auto format = access.cast<const c::FormatExpression>(expression)) {
        result = restore_native_format_expression(connection_, *format);
        const auto input = compile_child(format->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native format input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto unscaled = access.cast<const c::UnscaledValue>(expression)) {
        result = restore_native_unscaled_value(connection_, *unscaled);
        const auto input = compile_child(unscaled->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native UnscaledValue input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto decimal = access.cast<const c::MakeDecimal>(expression)) {
        result = restore_native_make_decimal(connection_, *decimal);
        const auto input = compile_child(decimal->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native MakeDecimal input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto transform = access.cast<const c::TransformExpression>(expression)) {
        result = compile_child(transform->resolved_function());
    } else if (auto apply = access.cast<const c::ApplyFunctionExpression>(expression)) {
        if (!apply->resolved()) throw std::invalid_argument("Native scalar arguments require rebinding");
        result = restore_native_scalar_function(connection_,*apply->function());
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : apply->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference,d::unique_ptr<d::Expression> &node) {
                if (reference.Index() >= arguments.size() ||
                    !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                    throw std::invalid_argument("Native scalar function slot/type mismatch");
                node = arguments[reference.Index()]->Copy();
            });
    } else if (auto reference = access.cast<const c::BoundReference>(expression)) {
        if (reference->ordinal() < 0 || static_cast<size_t>(reference->ordinal()) >= input_.size()) throw std::invalid_argument("Catalyst bound reference outside input layout");
        const auto &attribute = input_[static_cast<size_t>(reference->ordinal())];
        if (!reference->data_type().EqualsIncludingCollation(attribute->data_type())) throw std::invalid_argument("Catalyst bound reference type differs from input layout");
        if (!scope.parent) {
            result = d::make_uniq<d::BoundReferenceExpression>(reference->data_type(), static_cast<d::storage_t>(reference->ordinal()));
        }
    } else if (auto variable = access.cast<const c::NamedLambdaVariable>(expression)) {
        for (size_t i = 0; i < scope.parameters.size(); ++i) {
            const auto &parameter = scope.parameters[i];
            if (parameter.variable->expr_id() != variable->expr_id()) continue;
            if (!parameter.variable->data_type().EqualsIncludingCollation(variable->data_type()) ||
                !parameter.expression || !parameter.expression->GetReturnType().EqualsIncludingCollation(variable->data_type()))
                throw std::invalid_argument("lambda variable type differs from lexical parameter");
            result = parameter.expression->Copy();
            break;
        }
        if (!result && !scope.parent) throw std::invalid_argument("lambda variable outside lexical scope");
    } else if (auto transform = access.cast<const c::ArrayTransform>(expression)) {
        if (!transform->check_argument_data_types().is_success())
            throw std::invalid_argument("ArrayTransform native compilation requires valid argument types");
        auto argument = compile_child(transform->argument());
        auto element = transform->element_variable();
        auto index = transform->index_variable();
        CompilationScope local;
        local.parent = &scope;
        if (index) {
            if (index->expr_id() == element->expr_id()) throw std::invalid_argument("duplicate lambda parameter identity");
            local.slots.push_back(d::LogicalType::BIGINT);
        }
        const auto type = argument->GetReturnType();
        const auto element_type = type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
        if (!element->data_type().EqualsIncludingCollation(element_type) || (index && index->data_type() != d::LogicalType::INTEGER))
            throw std::invalid_argument("lambda parameter type differs from native input layout");
        local.slots.push_back(element_type);
        local.parameters.push_back({element,d::make_uniq<d::BoundReferenceExpression>(element_type,index?1:0)});
        if (index) local.parameters.push_back({index,bind_native_zero_based_lambda_index(connection_,0)});
        const auto physical_parameter_count=local.slots.size();
        auto body = compile_bound(transform->function_for_eval(), local);
        result = bind_native_list_transform(connection_, std::move(argument), std::move(body), physical_parameter_count, std::move(local.native_captures));
    } else if (auto transform = access.cast<const c::TransformValues>(expression)) {
        if (!transform->check_argument_data_types().is_success())
            throw std::invalid_argument("TransformValues native compilation requires valid MAP argument");
        auto argument=compile_child(transform->argument());
        auto key=transform->key_variable(), value=transform->value_variable();
        if (key->expr_id()==value->expr_id()) throw std::invalid_argument("duplicate lambda parameter identity");
        const auto map_type=argument->GetReturnType();
        if (map_type.id()!=d::LogicalTypeId::MAP ||
            !key->data_type().EqualsIncludingCollation(d::MapType::KeyType(map_type)) ||
            !value->data_type().EqualsIncludingCollation(d::MapType::ValueType(map_type)))
            throw std::invalid_argument("TransformValues parameter type differs from native MAP layout");
        d::vector<d::unique_ptr<d::Expression>> entry_args;entry_args.push_back(std::move(argument));
        auto entries=bind_native_scalar(connection_,"main","map_entries",std::move(entry_args));
        const auto entry_type=d::ListType::GetChildType(entries->GetReturnType());
        CompilationScope local;local.parent=&scope;local.slots.push_back(entry_type);
        const auto field=[&](int ordinal) {
            d::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(d::make_uniq<d::BoundReferenceExpression>(entry_type,0));
            args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(ordinal)));
            return bind_native_scalar(connection_,"main","struct_extract_at",std::move(args));
        };
        local.parameters.push_back({key,field(1)});
        local.parameters.push_back({value,field(2)});
        const auto physical_parameter_count=local.slots.size();
        auto body=compile_bound(transform->function_for_eval(),local);
        d::vector<d::unique_ptr<d::Expression>> fields;
        fields.push_back(local.parameters[0].expression->Copy());fields.push_back(std::move(body));
        auto entry=bind_native_struct(connection_,{"key","value"},std::move(fields));
        auto transformed=bind_native_list_transform(connection_,std::move(entries),std::move(entry),
            physical_parameter_count,std::move(local.native_captures));
        d::vector<d::unique_ptr<d::Expression>> map_args;map_args.push_back(std::move(transformed));
        result=bind_native_scalar(connection_,"main","map_from_entries",std::move(map_args));
    } else if (auto encoding = access.cast<const c::Bin>(expression)) {
        result=restore_native_bin(connection_,*encoding);
        const auto argument=compile_child(encoding->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native encoding argument layout differs");
            node=argument->Copy();
        });
    } else if (auto encoding = access.cast<const c::Hex>(expression)) {
        result=restore_native_hex(connection_,*encoding);
        const auto argument=compile_child(encoding->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native encoding argument layout differs");
            node=argument->Copy();
        });
    } else if (auto round = access.cast<const c::RoundBase>(expression)) {
        result=restore_native_round(connection_,*round);
        const auto argument=compile_child(round->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native round argument layout differs");
            node=argument->Copy();
        });
    } else if (auto factorial = access.cast<const c::Factorial>(expression)) {
        result=restore_native_factorial(connection_,*factorial);
        const auto argument=compile_child(factorial->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native factorial argument layout differs");
            node=argument->Copy();
        });
    } else if (auto math = access.cast<const c::UnaryMathExpression>(expression)) {
        result = restore_native_unary_math(connection_, *math);
        auto child = compile_child(math->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::invalid_argument("native unary math argument differs from bound input");
            node = child->Copy();
        });
    } else if (auto date = access.cast<const c::DateAdd>(expression)) {
        if (!date->resolved()) throw std::invalid_argument("DateAdd requires DATE and prepared day count");
        result = bind_native_date_days(connection_, false, compile_child(date->start_date()), compile_child(date->days()));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow()) result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto date = access.cast<const c::DateSub>(expression)) {
        if (!date->resolved()) throw std::invalid_argument("DateSub requires DATE and prepared day count");
        result = bind_native_date_days(connection_, true, compile_child(date->start_date()), compile_child(date->days()));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow()) result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto arithmetic = access.cast<const c::BinaryArithmetic>(expression)) {
        result = restore_native_binary_arithmetic(connection_, *arithmetic);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : arithmetic->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::invalid_argument("native binary arithmetic slot differs from bound input");
            node = arguments[reference.Index()]->Copy();
        });
        // Filters/Join predicates must retain checked arithmetic in their
        // candidate-row domain. This includes nested and non-offset arithmetic.
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && arithmetic->eval_mode()==c::EvalMode::Ansi && result->CanThrow())
            result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto arithmetic = access.cast<const c::UnaryArithmeticExpression>(expression)) {
        result = restore_native_unary_arithmetic(connection_, *arithmetic);
        auto child = compile_child(arithmetic->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::invalid_argument("native unary arithmetic slot differs from bound input");
            node = child->Copy();
        });
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && arithmetic->fail_on_error() && result->CanThrow())
            result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto positive = access.cast<const c::UnaryPositive>(expression)) {
        if (!positive->resolved()) throw std::invalid_argument("UnaryPositive requires prepared numeric or interval input");
        result = compile_child(positive->replacement());
    } else if (auto updated = access.cast<const c::UpdateFields>(expression)) {
        // Same symbolic evalExpr as upstream; all value computation stays in
        // native CASE/struct construction/extraction, with no row interpreter.
        auto rebound = bind_update_fields(updated);
        if (!(rebound->native_binding() == updated->native_binding()))
            throw std::invalid_argument("Native UpdateFields binding changed since analysis");
        result = compile_child(updated->eval_expr());
    } else if (auto array = access.cast<const c::CreateArray>(expression)) {
        const auto check = array->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &element : array->children()) arguments.push_back(compile_child(element));
        result = bind_native_scalar(connection_, "main", "list_value", std::move(arguments));
        if (array->children().empty() && array->use_string_type_when_empty())
            result = bind_native_cast(connection_, std::move(result), array->data_type());
    } else if (auto map = access.cast<const c::CreateMap>(expression)) {
        const auto check = map->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        auto keys = compile_child(c::NodeFactory<c::CreateArray>::make(access, map->keys(), map->use_string_type_when_empty()));
        auto values = compile_child(c::NodeFactory<c::CreateArray>::make(access, map->values(), map->use_string_type_when_empty()));
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(keys));
        arguments.push_back(std::move(values));
        result = bind_native_scalar(connection_, "main", "map", std::move(arguments));
    } else if (auto keys = access.cast<const c::MapKeys>(expression)) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(keys->child()));
        result = bind_native_scalar(connection_, "main", "map_keys", std::move(arguments));
    } else if (auto values = access.cast<const c::MapValues>(expression)) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(values->child()));
        result = bind_native_scalar(connection_, "main", "map_values", std::move(arguments));
    } else if (auto size = access.cast<const c::Size>(expression)) {
        const auto check = size->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(size->child()));
        result = bind_native_scalar(connection_, "main", "cardinality", std::move(arguments));
        result = bind_native_cast(connection_, std::move(result), d::LogicalType::INTEGER);
        if (size->legacy_size_of_null()) {
            auto coalesce = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::INTEGER);
            coalesce->GetChildrenMutable().push_back(std::move(result));
            coalesce->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(-1)));
            result = std::move(coalesce);
        }
    } else if (auto named = access.cast<const c::CreateNamedStruct>(expression)) {
        std::vector<std::string> names;
        for (const auto &name : named->names()) names.push_back(*name);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &value : named->val_exprs()) arguments.push_back(compile_child(value));
        result = bind_native_struct(connection_, names, std::move(arguments));
    } else if (auto alias = access.cast<const c::Alias>(expression)) {
        result = compile_child(alias->child());
        result->SetAlias(d::Identifier(alias->name()));
    } else if (dynamic_cast<const c::And *>(expression.operator->()) || dynamic_cast<const c::Or *>(expression.operator->())) {
        result = d::make_uniq<d::BoundConjunctionExpression>(dynamic_cast<const c::And *>(expression.operator->()) ?
            d::ExpressionType::CONJUNCTION_AND : d::ExpressionType::CONJUNCTION_OR,
            compile_child(expression->children()[0]),compile_child(expression->children()[1]));
    } else if (auto in_set = access.cast<const c::InSet>(expression)) {
        const auto rebound = bind_in_set(in_set);
        if (!(rebound->native_binding() == in_set->native_binding())) throw std::invalid_argument("InSet native binding changed after analysis");
        d::vector<d::unique_ptr<d::Expression>> children;
        children.push_back(compile_child(in_set->child()));
        for (const auto &value : in_set->hset()) children.push_back(d::make_uniq<d::BoundConstantExpression>(value));
        result = bind_native_in(connection_, std::move(children), in_set->legacy_null_in_empty_behavior());
    } else if (auto in = access.cast<const c::In>(expression)) {
        const auto rebound = bind_in(in);
        if (!(rebound->native_binding() == in->native_binding())) throw std::invalid_argument("In native binding changed after analysis");
        d::vector<d::unique_ptr<d::Expression>> children;
        // Current empty-list behavior never evaluates its value expression.
        // Still compile it to validate its description/environment, then let
        // native lowering discard it. No planning-time evaluation occurs.
        for (const auto &child : in->children()) children.push_back(compile_child(child));
        result = bind_native_in(connection_, std::move(children), in->legacy_null_in_empty_behavior());
    } else if (auto negation = access.cast<const c::Not>(expression)) {
        auto native = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_NOT,d::LogicalType::BOOLEAN);
        native->GetChildrenMutable().push_back(compile_child(negation->child()));
        result = std::move(native);
    } else if (auto empty = access.cast<const c::Empty2Null>(expression)) {
        const auto type = empty->data_type();
        if (type.id() != d::LogicalTypeId::VARCHAR)
            throw std::invalid_argument("Empty2Null requires an analyzed STRING child");
        auto child = compile_child(empty->child());
        if (!child->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Empty2Null native child type differs from its analyzed type");
        // Spark stringExpressions.scala:3663-3681 checks UTF8String.numBytes,
        // independent of collation. DuckDB strlen checks string_t::GetSize();
        // comparing strings to '' would incorrectly involve trim collations.
        // Invoke evaluates the child once, then CASE references that value.
        auto input = [&] { return d::make_uniq<d::BoundReferenceExpression>(type,0); };
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(input());
        auto length = bind_native_scalar(connection_,"main","strlen",std::move(arguments));
        auto condition = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,std::move(length),
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));
        auto body = d::make_uniq<d::BoundCaseExpression>(std::move(condition),d::make_uniq<d::BoundConstantExpression>(d::Value(type)),input());
        auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA,d::LogicalType::LAMBDA,std::move(body),1);
        d::vector<d::unique_ptr<d::Expression>> invoke;
        invoke.push_back(std::move(lambda));invoke.push_back(std::move(child));
        result = bind_native_scalar(connection_,"main","invoke",std::move(invoke));
        if (!result->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Empty2Null native binding changed the output type");
    } else if (auto comparison = access.cast<const c::BinaryComparison>(expression)) {
        auto rebound = bind_comparison(comparison);
        if (!(rebound->native_binding() == comparison->native_binding())) throw std::invalid_argument("Native comparison properties changed since analysis");
        result = bind_native_comparison(connection_,compile_child(comparison->left()),compile_child(comparison->right()),comparison_operation(*comparison));
    } else if (auto cast = access.cast<const c::Cast>(expression)) {
        // Recheck the type-only facts in the consuming context. Complete
        // environment/function identity is a separate pre-production contract.
        auto rebound = bind_cast(cast);
        if (!(rebound->native_binding() == cast->native_binding()))
            throw std::invalid_argument("Native cast properties changed since analysis");
        result = bind_native_cast(connection_, compile_child(cast->child()), cast->data_type(), cast->is_try_cast());
    } else if (auto element = access.cast<const c::ElementAt>(expression)) {
        auto collection = compile_child(element->left());
        auto extraction = compile_child(element->right());
        result = bind_native_element_at(connection_, *element, std::move(collection), std::move(extraction), scope.slots);
    } else if (auto item = access.cast<const c::GetArrayItem>(expression)) {
        auto child = compile_child(item->child());
        auto ordinal = compile_child(item->ordinal());
        result = bind_native_array_item(connection_, std::move(child), std::move(ordinal),
            scope.slots, item->fail_on_error());
    } else if (auto map = access.cast<const c::GetMapValue>(expression)) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(map->child()));
        arguments.push_back(compile_child(map->key()));
        result = bind_native_scalar(connection_, "main", "map_extract_value", std::move(arguments));
    } else if (auto field = access.cast<const c::GetArrayStructFields>(expression)) {
        const auto input_type = field->child()->data_type();
        if (input_type.id() != d::LogicalTypeId::LIST && input_type.id() != d::LogicalTypeId::ARRAY)
            throw std::invalid_argument("GetArrayStructFields requires a native LIST/ARRAY child");
        const auto element_type = input_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(input_type) : d::ArrayType::GetChildType(input_type);
        if (!d::StructType::IsStruct(element_type)) throw std::invalid_argument("GetArrayStructFields requires STRUCT/TUPLE elements");
        const auto count = d::StructType::GetChildCount(element_type);
        if (field->ordinal() < 0 || static_cast<d::idx_t>(field->ordinal()) >= count)
            throw std::invalid_argument("GetArrayStructFields ordinal outside element schema");
        if (field->num_fields() < 0 || static_cast<d::idx_t>(field->num_fields()) != count)
            throw std::invalid_argument("GetArrayStructFields numFields differs from element schema");
        if (!field->field().data_type.EqualsIncludingCollation(d::StructType::GetChildType(element_type, field->ordinal())))
            throw std::invalid_argument("GetArrayStructFields field type differs from element schema");
        d::vector<d::unique_ptr<d::Expression>> body_arguments;
        body_arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(element_type, 0));
        body_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(field->ordinal()) + 1)));
        auto body = bind_native_scalar(connection_, "main", "struct_extract_at", std::move(body_arguments));
        auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA, std::move(body), 1);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(field->child()));
        arguments.push_back(std::move(lambda));
        result = bind_native_scalar(connection_, "main", "list_transform", std::move(arguments));
    } else if (auto field = access.cast<const c::GetStructField>(expression)) {
        // Spark ordinals are zero-based; DuckDB's native positional extractor is
        // one-based. Bind by ordinal, never by the diagnostic name override.
        field->data_type();
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(field->child()));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(field->ordinal()) + 1)));
        result = bind_native_scalar(connection_, "main", "struct_extract_at", std::move(arguments));
    } else if (auto conditional = access.cast<const c::If>(expression)) {
        result = d::make_uniq<d::BoundCaseExpression>(compile_child(conditional->predicate()),
            compile_child(conditional->true_value()), compile_child(conditional->false_value()));
    } else if (auto conditional = access.cast<const c::CaseWhen>(expression)) {
        auto native = d::make_uniq<d::BoundCaseExpression>(conditional->data_type());
        for (const auto &branch : conditional->branches())
            native->CaseChecksMutable().push_back({compile_child(branch.first), compile_child(branch.second)});
        native->ElseMutable() = conditional->else_value() ? compile_child(conditional->else_value()) :
            d::make_uniq<d::BoundConstantExpression>(d::Value(conditional->data_type()));
        result = std::move(native);
    } else if (auto coalesce = access.cast<const c::Coalesce>(expression)) {
        auto native = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, coalesce->data_type());
        for (const auto &child : coalesce->children()) native->GetChildrenMutable().push_back(compile_child(child));
        result = std::move(native);
    } else {
        const auto *is_null = dynamic_cast<const c::IsNull *>(expression.operator->());
        const auto *is_not_null = dynamic_cast<const c::IsNotNull *>(expression.operator->());
        if (!is_null && !is_not_null) throw std::invalid_argument("Unsupported Catalyst expression in native compiler: " + expression->node_name());
        auto native = d::make_uniq<d::BoundOperatorExpression>(is_null ? d::ExpressionType::OPERATOR_IS_NULL : d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
        native->GetChildrenMutable().push_back(compile_child(expression->children()[0]));
        result = std::move(native);
    }
    if (!result) {
        // Only a root column or an outer lambda variable can reach this path.
        // Capture it once in the immediate parent, chaining through any nested
        // frames. Identity uses complete ExprId, never variable display names.
        d::idx_t slot = scope.slots.size();
        bool found = false;
        for (const auto &capture : scope.captured) {
            bool same = false;
            if (auto reference = access.cast<const c::BoundReference>(expression)) {
                auto other = access.cast<const c::BoundReference>(capture.source);
                same = other && other->ordinal() == reference->ordinal();
            } else if (auto variable = access.cast<const c::NamedLambdaVariable>(expression)) {
                auto other = access.cast<const c::NamedLambdaVariable>(capture.source);
                same = other && other->expr_id() == variable->expr_id();
            }
            if (same) {
                if (!expression->data_type().EqualsIncludingCollation(capture.source->data_type()))
                    throw std::invalid_argument("lambda capture type differs from lexical definition");
                slot = capture.slot; found = true; break;
            }
        }
        if (!found) {
            if (!scope.parent) throw std::invalid_argument("lambda capture has no parent scope");
            auto native = compile_bound(expression, *scope.parent);
            scope.slots.push_back(native->GetReturnType());
            scope.captured.push_back({expression, slot});
            scope.native_captures.push_back(std::move(native));
        }
        result = d::make_uniq<d::BoundReferenceExpression>(expression->data_type(), slot);
    }
    if (!expression->data_type().EqualsIncludingCollation(result->GetReturnType())) throw std::invalid_argument("Catalyst expression type differs from native result");
    return result;
}
} // namespace lemo
