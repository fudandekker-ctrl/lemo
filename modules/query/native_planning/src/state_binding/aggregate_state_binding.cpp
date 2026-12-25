#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/native_planning/detail/aggregate_restoration.hpp"
#include "lemo/native_planning/state.hpp"
#include <duckdb/main/database.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <stdexcept>
#include <utility>
namespace lemo {
namespace {
namespace d=duckdb;namespace c=catalyst;
// An exportable state and a combine callback alone do not prove that the
// catalog can reconstruct its parameterized aggregate. Bind both consumers
// to a typed slot, without touching data or running the user aggregate.
void check_merge_contract(d::Connection &connection, const d::LogicalType &state, const d::LogicalType &result) {
    const auto argument = [&] {
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(d::make_uniq<d::BoundReferenceExpression>(state, 0));
        return args;
    };
    const auto merge = bind_native_aggregate(connection, "main", "combine_aggr", argument());
    if (!merge->GetReturnType().EqualsIncludingCollation(state))
        throw std::invalid_argument("Native aggregate merge changed exported state type");
    const auto finalized = bind_native_scalar(connection, "main", "finalize", argument());
    if (!finalized->GetReturnType().EqualsIncludingCollation(result))
        throw std::invalid_argument("Native aggregate finalization changed native result type");
}
bool same_native_facts(const NativeAggregateProperties &a,const NativeAggregateProperties &b) {
    if(!a.expression.type.EqualsIncludingCollation(b.expression.type) || a.expression.foldable!=b.expression.foldable ||
        a.expression.consistent!=b.expression.consistent || a.expression.volatile_expression!=b.expression.volatile_expression ||
        a.expression.can_throw!=b.expression.can_throw || a.argument_types.size()!=b.argument_types.size() ||
        a.stability!=b.stability || a.declared_errors!=b.declared_errors || a.order_dependency!=b.order_dependency ||
        a.distinct_dependency!=b.distinct_dependency || a.has_combine!=b.has_combine || a.distinct!=b.distinct ||
        a.has_filter!=b.has_filter || a.has_order_by!=b.has_order_by)return false;
    for(size_t i=0;i<a.argument_types.size();++i)
        if(!a.argument_types[i].EqualsIncludingCollation(b.argument_types[i]))return false;
    return true;
}
}
NativeAggregateStateBinding::GCArgs NativeAggregateStateBinding::prepare(execution::PlanningOwnerAccess &access,
        d::Connection &connection, execution::PlanningBorrow<const c::NativeAggregateFunction> function) {
    // Restore through the actual private provider before any certificate is
    // allocated. Display names and exported signatures cannot authenticate it.
    auto [call, state_expression, issued] = aggregate_detail::restore_for_qualification(connection, *function);
    auto native_facts = native_aggregate_properties(*call);
    auto definition = function->definition();
    auto state = definition->state_type();
    if (!state.IsAggregateState() || !state.IsComplete() ||
        !state_expression->GetReturnType().EqualsIncludingCollation(state) || !native_facts.has_combine ||
        !call->Function().HasGetStateTypeCallback() || !call->Function().HasStateCombineCallback() ||
        !call->Function().HasStateInitCallback() || !call->Function().HasStateFinalizeCallback() ||
        call->Function().HasExportAggregateStateCallback() != call->Function().HasImportAggregateStateCallback())
        throw std::invalid_argument("Native aggregate state does not have a qualified native restoration/codec contract");
    // Compare to the actual aggregate, before any outer result projection
    // (notably the private NDV register projection).
    check_merge_contract(connection, state, call->GetReturnType());
    auto carrier = native_boundary_vector_type(state);
    auto arguments = native_facts.argument_types;
    auto stored_definition = access.member(definition);
    auto stored_facts = c::qualify_native(std::move(native_facts));
    auto stored_state = c::qualify_native(std::move(state));
    auto stored_carrier = c::qualify_native(std::move(carrier));
    auto stored_arguments = c::qualify_native(std::move(arguments));
    auto engine = std::string(d::DuckDB::LibraryVersion());
    auto codec = std::string("LEMO_NATIVE_IO_1:") + native_fragment_build_id;
    return {{stored_definition, std::move(stored_facts), std::move(stored_state), std::move(stored_carrier),
        std::move(stored_arguments), std::move(engine), std::move(issued), std::move(codec)}};
}
NativeAggregateStateBinding::NativeAggregateStateBinding(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
bool NativeAggregateStateBinding::equals(const NativeAggregateStateBinding &other) const {
    return definition()->equals(*other.definition()) && function_identity() == other.function_identity() &&
        same_native_facts(facts(), other.facts()) && state_type().EqualsIncludingCollation(other.state_type()) &&
        engine_version() == other.engine_version() && codec_identity() == other.codec_identity() &&
        carrier_type().EqualsIncludingCollation(other.carrier_type());
}
NativeAggregateStateBinding::Ptr qualify_native_aggregate_state(d::Connection &connection,
        const c::NativeAggregateFunction &function) {
    auto access = execution::CurrentAccess::get();
    auto local = access.cast<const c::NativeAggregateFunction>(function.self());
    return c::NodeFactory<NativeAggregateStateBinding>::make(access, connection, local);
}
void NativeAggregateStateBinding::revalidate(d::Connection &connection,const c::NativeAggregateFunction &function) const {
    // Repeat provider restoration and exact identity issuance in the supplied
    // planning environment before sealing. The exported string is never the sole proof.
    const auto actual=qualify_native_aggregate_state(connection,function);
    if(!equals(*actual))throw std::invalid_argument("Native aggregate state binding differs from its actual definition");
}
} // namespace lemo
