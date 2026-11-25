#pragma once
#include "lemo/catalyst/expressions/format_expressions.hpp"
#include "lemo/catalyst/expressions/decimal_expressions.hpp"
#include "lemo/catalyst/optimizer/optimize_csv_json_exprs.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include <duckdb/main/connection.hpp>
namespace lemo {
catalyst::PlanningBorrow<const catalyst::FormatExpression> bind_native_format_expression(
    duckdb::Connection &, const catalyst::PlanningBorrow<const catalyst::FormatExpression> &);
catalyst::PlanningBorrow<const catalyst::UnscaledValue> bind_native_unscaled_value(
    duckdb::Connection &, const catalyst::PlanningBorrow<const catalyst::UnscaledValue> &);
catalyst::PlanningBorrow<const catalyst::MakeDecimal> bind_native_make_decimal(
    duckdb::Connection &, const catalyst::PlanningBorrow<const catalyst::MakeDecimal> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_format_expression(duckdb::Connection &, const catalyst::FormatExpression &);
duckdb::unique_ptr<duckdb::Expression> restore_native_unscaled_value(duckdb::Connection &, const catalyst::UnscaledValue &);
duckdb::unique_ptr<duckdb::Expression> restore_native_make_decimal(duckdb::Connection &, const catalyst::MakeDecimal &);
class NativeFormatOptimizerBackend final : public catalyst::FormatOptimizerBackend {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeFormatOptimizerBackend>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection connection) {
        return {Fields(std::make_tuple(catalyst::qualify_native(std::move(connection))))};
    }
public:
    NativeFormatOptimizerBackend(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : catalyst::FormatOptimizerBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { catalyst::FormatOptimizerBackend::Trace(v); fields_.Trace(v); }
    catalyst::PlanningBorrow<const catalyst::FormatExpression> bind(
        const catalyst::PlanningBorrow<const catalyst::FormatExpression> &) const override;
    catalyst::PlanningBorrow<const catalyst::CreateNamedStruct> bind_struct(
        const catalyst::PlanningBorrow<const catalyst::CreateNamedStruct> &) const override;
private:
    const Fields fields_;
};
} // namespace lemo
