#pragma once
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/planning_native_snapshot.hpp"
namespace cspark {
// Planning certificate: its authentic Definition is a traced graph edge. Pure
// native Task state descriptors are sealed separately by the planning owner.
class NativeAggregateStateBinding final : public execution::PlanningHeapObject {
    using Stored = std::tuple<cppgc::Member<const catalyst::NativeAggregateDefinition>,
        catalyst::QualifiedNative<NativeAggregateProperties>,
        catalyst::QualifiedNative<duckdb::LogicalType>, catalyst::QualifiedNative<duckdb::LogicalType>,
        catalyst::QualifiedNative<std::vector<duckdb::LogicalType>>, std::string, std::string, std::string>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeAggregateStateBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const catalyst::NativeAggregateFunction>);
public:
    using Ptr = execution::PlanningBorrow<const NativeAggregateStateBinding>;
    NativeAggregateStateBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    bool equals(const NativeAggregateStateBinding &) const;
    void revalidate(duckdb::Connection &, const catalyst::NativeAggregateFunction &) const;
    const duckdb::LogicalType &state_type() const { return std::get<2>(fields_.get<0>()).get(); }
    const duckdb::LogicalType &carrier_type() const { return std::get<3>(fields_.get<0>()).get(); }
    const std::vector<duckdb::LogicalType> &arguments() const { return std::get<4>(fields_.get<0>()).get(); }
    const std::string &engine_version() const { return std::get<5>(fields_.get<0>()); }
    const std::string &function_identity() const { return std::get<6>(fields_.get<0>()); }
    const std::string &codec_identity() const { return std::get<7>(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    execution::PlanningBorrow<const catalyst::NativeAggregateDefinition> definition() const {
        return execution::CurrentAccess::get().local(std::get<0>(fields_.get<0>()));
    }
    const NativeAggregateProperties &facts() const { return std::get<1>(fields_.get<0>()).get(); }
    catalyst::PlanningFields<Stored> fields_;
};
NativeAggregateStateBinding::Ptr qualify_native_aggregate_state(
    duckdb::Connection &, const catalyst::NativeAggregateFunction &);
} // namespace cspark
