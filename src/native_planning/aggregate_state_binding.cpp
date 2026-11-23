#include "cspark/native_planning/aggregate_state_binding.hpp"
#include "cspark/native_planning/state.hpp"
#include <duckdb/main/database.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <stdexcept>
#include <utility>
namespace cspark {
namespace {
namespace d=duckdb;namespace c=catalyst;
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
struct NativeAggregateStateBinding::Impl {
    // The authentic Definition owns both complete snapshots and all original
    // annotation/default/CountRole facts. Never replace it with signature text.
    const std::shared_ptr<const c::NativeAggregateDefinition> definition;
    const NativeAggregateProperties facts;
    const d::LogicalType state,carrier;
    const std::vector<d::LogicalType> arguments;
    const std::string engine_version,identity,codec;
    Impl(std::shared_ptr<const c::NativeAggregateDefinition> value,NativeAggregateProperties actual,std::string issued)
        : definition(std::move(value)),facts(std::move(actual)),state(definition->state_type()),
          carrier(native_boundary_storage_type(state)),arguments(facts.argument_types),
          engine_version(d::DuckDB::LibraryVersion()),identity(std::move(issued)),
          codec(std::string("CSPARK_NATIVE_IO_1:")+native_fragment_build_id) {}
};
NativeAggregateStateBinding::NativeAggregateStateBinding(std::shared_ptr<const Impl> impl) : impl_(std::move(impl)) {}
const d::LogicalType &NativeAggregateStateBinding::state_type() const {return impl_->state;}
const d::LogicalType &NativeAggregateStateBinding::carrier_type() const {return impl_->carrier;}
const std::vector<d::LogicalType> &NativeAggregateStateBinding::arguments() const {return impl_->arguments;}
const std::string &NativeAggregateStateBinding::engine_version() const {return impl_->engine_version;}
const std::string &NativeAggregateStateBinding::function_identity() const {return impl_->identity;}
const std::string &NativeAggregateStateBinding::codec_identity() const {return impl_->codec;}
bool NativeAggregateStateBinding::equals(const NativeAggregateStateBinding &other) const {
    return impl_->definition->equals(*other.impl_->definition) && impl_->identity==other.impl_->identity &&
        same_native_facts(impl_->facts,other.impl_->facts) && impl_->state.EqualsIncludingCollation(other.impl_->state) &&
        impl_->engine_version==other.impl_->engine_version && impl_->codec==other.impl_->codec &&
        impl_->carrier.EqualsIncludingCollation(other.impl_->carrier);
}
std::shared_ptr<const NativeAggregateStateBinding> qualify_native_aggregate_state(d::Connection &connection,const c::NativeAggregateFunction &function) {
    // Low-level restoration authenticates the actual private provider first.
    // Higher planning owns only materialization capability and codec metadata.
    auto call=restore_native_aggregate_function(connection,function,false);
    auto state=restore_native_aggregate_function(connection,function,true);
    const auto issued=native_aggregate_definition_identity(connection,function);
    auto facts=native_aggregate_properties(*call);
    const auto &type=function.definition()->state_type();
    if(!type.IsAggregateState() || !type.IsComplete() || !state->GetReturnType().EqualsIncludingCollation(type) ||
        !facts.has_combine || !call->Function().HasGetStateTypeCallback() || !call->Function().HasStateCombineCallback() ||
        call->Function().HasExportAggregateStateCallback()!=call->Function().HasImportAggregateStateCallback())
        throw std::invalid_argument("Native aggregate state does not have a qualified native restoration/codec contract");
    return std::shared_ptr<const NativeAggregateStateBinding>(new NativeAggregateStateBinding(
        std::make_shared<NativeAggregateStateBinding::Impl>(function.definition(),std::move(facts),issued)));
}
void NativeAggregateStateBinding::revalidate(d::Connection &connection,const c::NativeAggregateFunction &function) const {
    // Both owner restoration and exact identity issuance are repeated in the
    // actual Task environment. The exported string is never the sole proof.
    const auto actual=qualify_native_aggregate_state(connection,function);
    if(!equals(*actual))throw std::invalid_argument("Native aggregate state binding differs from its actual definition");
}
} // namespace cspark
