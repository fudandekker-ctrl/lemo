#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/common/value_operations/value_operations.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <cmath>
#include <limits>
#include <stdexcept>

namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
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
        if (target.id() != Id::DECIMAL && !conversion->throwable()) {
            qualified = true;
            return;
        }
        // BOOLEAN has exactly two nonnull inputs. Prove the actual built-in
        // mapping when the native descriptor carries general cast errors.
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
} // namespace lemo
