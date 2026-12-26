#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/distribution.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
namespace lemo {
namespace c = catalyst;
c::PlanningBorrow<const c::Literal> native_null_safe_join_default_literal(const c::Expression::Ptr &key) {
    if (!key || !key->resolved() || key->data_type().HasAlias() || key->type_annotations() ||
            !native_join_hash_type(key->data_type(), true))
        throw std::invalid_argument("native NULL-safe Join default requires a qualified scalar key");
    const auto type=key->data_type();
    auto value=type.id()==duckdb::LogicalTypeId::VARCHAR?duckdb::Value(std::string{}):
        type.id()==duckdb::LogicalTypeId::BLOB?duckdb::Value::BLOB_RAW(std::string{}):
        type.id()==duckdb::LogicalTypeId::UUID?duckdb::Value::UUID("00000000-0000-0000-0000-000000000000"):
        duckdb::Value::Numeric(type,int64_t(0));
    // The paired IsNull component distinguishes NULL from a real zero/empty
    // value. Keep the native type, including DECIMAL width and scale.
    if(value.IsNull() || !value.type().EqualsIncludingCollation(type))
        throw std::invalid_argument("native NULL-safe Join sentinel changed its type or NULL contract");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::Literal>::make(access,std::move(value));
}
static bool grouping_key_attributes(duckdb::Connection &connection, const c::LogicalPlan::Attributes &keys,
        bool allow_dialect_key) {
    if (keys.empty()) return false;
    auto access = c::CurrentAccess::get();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    for (const auto &key : keys) {
        if (!key || !access.cast<const c::AttributeReference>(key) || !key->resolved()) return false;
        const auto type = key->data_type();
        if (!native_join_hash_type(type, true) || type.HasAlias() || key->type_annotations())
            return false;
        // Match the actual Planner/RDD direct scalar grouping domain. A plain
        // VARCHAR may still require a session-default collation transform.
        const auto equality = compiler.bind_equality(c::NodeFactory<c::EqualTo>::make(access, key, key));
        const auto &facts = equality->native_binding();
        if (!facts || !facts->consistent || facts->volatile_expression || facts->can_throw)
            throw std::invalid_argument("set-operation equality is inconsistent or observable");
        if (allow_dialect_key && native_dialect_transforms_key(*connection.context, type, ComparisonKeyUse::Hash)) {
            // Probe the same snapshot-producing binder as the later Aggregate.
            // Never authorize raw VARCHAR routing for a transformed key.
            (void)bind_native_collation_key(connection, c::NodeFactory<c::CollationKey>::make(access, key));
            continue;
        }
        auto grouped = prepare_native_grouping_key(connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
        const auto *reference = dynamic_cast<const duckdb::BoundReferenceExpression *>(grouped.key.get());
        if (grouped.requires_representative || !facts->non_null_inputs_produce_non_null || !reference ||
                reference->Index() != 0 || !reference->GetReturnType().EqualsIncludingCollation(type))
            return false;
    }
    return true;
}
bool native_distinct_grouping_key_attributes(duckdb::Connection &connection, const c::LogicalPlan::Attributes &keys) {
    return grouping_key_attributes(connection, keys, true);
}
bool native_direct_grouping_key_attributes(duckdb::Connection &connection, const c::LogicalPlan::Attributes &keys) {
    return grouping_key_attributes(connection, keys, false);
}
void NativeSetOperationBackend::validate_all_keys(const c::LogicalPlan::Attributes &keys) const {
    if (!native_direct_grouping_key_attributes(*owner(), keys))
        throw std::invalid_argument("ALL set-operation keys require a nonempty qualified direct scalar grouping tuple");
}

execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::first(c::Expression::Ptr e) const { return bind_native_first(*owner(), std::move(e), false); }
execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::sum(c::Expression::Ptr e) const { return bind_native_sum(*owner(), std::move(e)); }
execution::PlanningBorrow<const c::AggregateFunction> NativeSetOperationBackend::count(c::Expression::Ptr e) const { return bind_native_count(*owner(), std::move(e)); }
c::Expression::Ptr NativeSetOperationBackend::checked_replication_count(c::Expression::Ptr count) const {
    auto access = c::CurrentAccess::get();
    return CatalystExpressionCompiler(*owner(), c::AttributeSeq({})).bind_cast(
        c::NodeFactory<c::Cast>::make(access, std::move(count), duckdb::LogicalType::BIGINT, c::CastMode::Native));
}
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
