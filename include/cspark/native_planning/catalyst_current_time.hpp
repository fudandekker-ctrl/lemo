#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/optimizer/compute_current_time.hpp"
#include <duckdb.hpp>
namespace cspark {
// An immutable native snapshot can be supplied by a query planning context.
catalyst::PlanningBorrow<const catalyst::CurrentTimeSnapshot> native_current_time_snapshot(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection, duckdb::Value timestamp, duckdb::Value timezone);
class NativeCurrentTimeProvider final : public catalyst::CurrentTimeProvider {
private:
    using Stored = catalyst::QualifiedNative<NativePlanningConnection>;
    struct GCArgs { std::tuple<Stored> fields; };
    friend struct catalyst::NodeFactory<NativeCurrentTimeProvider>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
public:
    NativeCurrentTimeProvider(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CurrentTimeProvider(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { CurrentTimeProvider::Trace(visitor); fields_.Trace(visitor); }
    catalyst::PlanningBorrow<const catalyst::CurrentTimeSnapshot> capture() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
} // namespace cspark
