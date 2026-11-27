#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/distribution.hpp"
namespace lemo {
namespace c = catalyst;
c::PlanningBorrow<const c::Literal> native_null_safe_join_default_literal(const c::Expression::Ptr &key) {
    if (!key || !key->resolved() || key->data_type().HasAlias() || key->type_annotations() ||
            (key->data_type() != duckdb::LogicalType::INTEGER && key->data_type() != duckdb::LogicalType::BIGINT))
        throw std::invalid_argument("native NULL-safe Join default requires its qualified INTEGER/BIGINT key");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::Literal>::make(access,
        duckdb::Value::Numeric(key->data_type(), int64_t(0)));
}
bool native_all_set_key_attributes(const c::LogicalPlan::Attributes &keys) {
    if (keys.empty()) return false;
    auto access = c::CurrentAccess::get();
    for (const auto &key : keys) {
        if (!key || !access.cast<const c::AttributeReference>(key) || !key->resolved() ||
                !key->data_type().IsIntegral() || !native_join_hash_type(key->data_type(), true) ||
                key->data_type().HasAlias() || key->type_annotations())
            return false;
    }
    return true;
}
void NativeSetOperationBackend::validate_all_keys(const c::LogicalPlan::Attributes &keys) const {
    if (!native_all_set_key_attributes(keys))
        throw std::invalid_argument("ALL set-operation keys require a nonempty plain integral tuple in the native Hash domain");
}

execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::first(c::Expression::Ptr e) const { return bind_native_first(*owner(), std::move(e), false); }
execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::sum(c::Expression::Ptr e) const { return bind_native_sum(*owner(), std::move(e)); }
execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::count(c::Expression::Ptr e) const { return bind_native_count(*owner(), std::move(e)); }
execution::PlanningBorrow<const c::BinaryComparison> NativeSetOperationBackend::comparison(execution::PlanningBorrow<const c::BinaryComparison> e) const {
    auto access = execution::CurrentAccess::get();
    if (!e) throw std::invalid_argument("missing set-operation comparison");
    CatalystExpressionCompiler compiler(*owner(), c::AttributeSeq({}));
    // Native SUM(BIGINT) yields HUGEINT. Preserve it and bind the generated
    // numeric threshold through DuckDB instead of imposing Spark LongType.
    if (!e->left()->data_type().EqualsIncludingCollation(e->right()->data_type()) && e->is_ordering_comparison()) {
        if (!e->left()->data_type().IsNumeric() || !e->right()->data_type().IsNumeric())
            throw std::invalid_argument("set-operation comparison operands require prior type coercion");
        auto right = compiler.bind_cast(c::NodeFactory<c::Cast>::make(access, e->right(), e->left()->data_type(), c::CastMode::Native));
        e = access.cast<const c::BinaryComparison>(e->with_new_children({e->left(), right}));
    }
    return compiler.bind_comparison(e);
}
} // namespace lemo
