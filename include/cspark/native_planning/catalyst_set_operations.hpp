#pragma once
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/plans/logical/set_operation_backend.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeSetOperationBackend final : public catalyst::SetOperationBackend {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&value) noexcept : fields(std::move(value)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<NativeSetOperationBackend>;
    static Prepared prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection connection) {
        if (!connection || !connection.get()->context) throw std::invalid_argument("missing native set-operation connection");
        return {GCArgs(Fields(std::make_tuple(catalyst::qualify_native(std::move(connection)))))};
    }
public:
    NativeSetOperationBackend(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::SetOperationBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::SetOperationBackend::Trace(visitor); fields_.Trace(visitor); }
    void validate_all_keys(const catalyst::LogicalPlan::Attributes &) const override;
    execution::PlanningBorrow<const catalyst::AggregateFunction> first(catalyst::Expression::Ptr) const override;
    execution::PlanningBorrow<const catalyst::AggregateFunction> sum(catalyst::Expression::Ptr) const override;
    execution::PlanningBorrow<const catalyst::AggregateFunction> count(catalyst::Expression::Ptr) const override;
    execution::PlanningBorrow<const catalyst::BinaryComparison> comparison(execution::PlanningBorrow<const catalyst::BinaryComparison>) const override;
private:
    const Fields fields_;
    std::shared_ptr<duckdb::Connection> owner() const { return fields_.get<0>().get().get(); }
};
} // namespace cspark
