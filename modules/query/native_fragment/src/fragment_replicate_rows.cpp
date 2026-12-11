#include "fragment_internal.hpp"
#include "lemo/native_planning/state.hpp"
#include <algorithm>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
namespace lemo::native_fragment_detail {
NativePartitionContract replicate_rows_contract(d::LogicalOperator &root, bool wide_multiplier) {
    using O = d::LogicalOperatorType;
    // The public output is sealed in the same business ordinal order as all
    // native Task regions. No ordinal, multiplier or seed value may leak.
    require(root.type == O::LOGICAL_PROJECTION && root.children.size() == 1 && !root.expressions.empty(),
        "ReplicateRows requires its sealed output projection");
    auto &payload = *root.children[0];
    require(payload.type == O::LOGICAL_PROJECTION && payload.children.size() == 1 &&
        payload.expressions.size() == root.expressions.size(), "ReplicateRows payload projection shape");
    const auto sealed = payload.GetColumnBindings();
    for (size_t i = 0; i < root.expressions.size(); ++i) {
        const auto &value = *root.expressions[i];
        require(value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            !value.Cast<d::BoundColumnRefExpression>().Depth() &&
            value.Cast<d::BoundColumnRefExpression>().Binding() == sealed.at(i) &&
            value.GetReturnType().EqualsIncludingCollation(payload.types.at(i)),
            "ReplicateRows sealed output changed its ordinal/type");
    }
    auto &op = *payload.children[0];
    require(op.type == O::LOGICAL_GET, "ReplicateRows requires its native streaming range");
    auto &get = op.Cast<d::LogicalGet>();
    require(validate_if_integer_series(get) && get.function.GetName().GetIdentifierName() == "range" &&
        !get.ordinality_idx.IsValid() && get.GetColumnIds().size() == 1 &&
        get.GetColumnIds()[0].GetPrimaryIndex() == 0 && get.projection_ids.empty() &&
        get.projected_input.size() == payload.expressions.size(), "ReplicateRows range identity/layout differs");
    auto &seed = *get.children[0];
    require(seed.type == O::LOGICAL_PROJECTION && seed.children.size() == 1 &&
        seed.expressions.size() == 3 + payload.expressions.size(), "ReplicateRows parameter projection shape");
    const auto constant = [&](size_t i, int64_t expected) {
        const auto &expression = *seed.expressions[i];
        require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT,
            "ReplicateRows range endpoint must be constant");
        const auto &value = expression.Cast<d::BoundConstantExpression>().GetValue();
        require(value.type() == d::LogicalType::BIGINT && !value.IsNull() && value.GetValue<int64_t>() == expected,
            "ReplicateRows range endpoint differs");
    };
    constant(0, 0); constant(2, 1);
    const auto input = seed.children[0]->GetColumnBindings();
    const auto reference = [&](const d::Expression &expression) {
        require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF,
            "ReplicateRows requires captured input columns");
        const auto &ref = expression.Cast<d::BoundColumnRefExpression>();
        const auto found = std::find(input.begin(), input.end(), ref.Binding());
        require(!ref.Depth() && found != input.end() &&
            ref.GetReturnType().EqualsIncludingCollation(seed.children[0]->types.at(size_t(found - input.begin()))),
            "ReplicateRows column differs from its actual input occurrence");
    };
    const auto &count = *seed.expressions[1];
    require(count.GetReturnType() == d::LogicalType::BIGINT, "ReplicateRows count must be BIGINT");
    if (d::BoundCastExpression::IsCast(count)) {
        const auto &cast = count.Cast<d::BoundFunctionExpression>();
        require(!d::BoundCastExpression::IsTryCast(cast) && d::BoundCastExpression::IsDefaultCast(cast) && d::BoundCastExpression::Child(cast).GetReturnType() == d::LogicalType::HUGEINT,
            "ReplicateRows count cast must check native SUM overflow");
        reference(d::BoundCastExpression::Child(cast));
    } else reference(count);
    if (wide_multiplier) {
        require(d::BoundCastExpression::IsCast(count), "ReplicateRows codec requires a checked HUGEINT multiplier");
        const auto &cast = count.Cast<d::BoundFunctionExpression>();
        const auto &multiplier = d::BoundCastExpression::Child(cast).Cast<d::BoundColumnRefExpression>();
        const auto slot = source_key(*seed.children[0], multiplier.Binding());
        const auto sources = native_fragment_sources(root);
        require(sources.size() == 1 && slot && slot->port == sources.front().port,
            "ReplicateRows multiplier codec requires a direct source field");
        const auto &types = sources.front().types;
        require(slot->field < types.size() && types[slot->field].EqualsIncludingCollation(d::LogicalType::HUGEINT) &&
            std::count_if(types.begin(), types.end(), native_value_codec_type) == 1 &&
            std::none_of(root.types.begin(), root.types.end(), native_value_codec_type),
            "ReplicateRows codec is restricted to the HUGEINT multiplier");
    }
    const auto generated = get.GetColumnBindings();
    for (size_t i = 0; i < payload.expressions.size(); ++i) {
        require(get.projected_input[i] == 3 + i, "ReplicateRows input payload order differs");
        reference(*seed.expressions[3 + i]);
        const auto &expression = *payload.expressions[i];
        require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            !expression.Cast<d::BoundColumnRefExpression>().Depth() &&
            expression.Cast<d::BoundColumnRefExpression>().Binding() == generated.at(1 + i) &&
            expression.GetReturnType().EqualsIncludingCollation(seed.types.at(3 + i)),
            "ReplicateRows output differs from its captured payload");
    }
    std::vector<uint32_t> ports;
    require(row_local(*seed.children[0], ports) && ports.size() == 1,
        "ReplicateRows requires one complete row-local source");
    return {NativePartitionScope::RowLocal, {}};
}
}
