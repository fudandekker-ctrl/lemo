#include "cspark/native_planning/catalyst_set_operations.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
namespace cspark {
namespace c = catalyst;
void NativeSetOperationBackend::validate_all_keys(const c::LogicalPlan::Attributes &keys) const {
    for (const auto &key : keys) {
        const auto type = key->data_type();
        if (!type.IsIntegral() || type.HasAlias())
            throw std::invalid_argument("ALL set-operation key domain requires native representative-value equivalence qualification");
    }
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
} // namespace cspark
