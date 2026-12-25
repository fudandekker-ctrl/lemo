#pragma once
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/plans/logical/set_operation_backend.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb.hpp>
namespace lemo {
// ExtractEquiJoinKeys needs a typed non-NULL sentinel, paired with IsNull.
// This preserves the installed direct scalar Hash domain, without type coercion.
catalyst::PlanningBorrow<const catalyst::Literal> native_null_safe_join_default_literal(
    const catalyst::Expression::Ptr &);
// ReplaceDistinctWithAggregate can preserve representatives for prepared
// dialect keys. Set joins and ALL lowering still require direct keys.
bool native_distinct_grouping_key_attributes(duckdb::Connection &, const catalyst::LogicalPlan::Attributes &);
bool native_direct_grouping_key_attributes(duckdb::Connection &, const catalyst::LogicalPlan::Attributes &);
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
    catalyst::Expression::Ptr checked_replication_count(catalyst::Expression::Ptr) const override;
    execution::PlanningBorrow<const catalyst::BinaryComparison> comparison(execution::PlanningBorrow<const catalyst::BinaryComparison>) const override;
private:
    const Fields fields_;
    std::shared_ptr<duckdb::Connection> owner() const { return fields_.get<0>().get().get(); }
};
} // namespace lemo
