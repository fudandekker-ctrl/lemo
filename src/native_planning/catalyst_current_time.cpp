#include "cspark/native_planning/catalyst_current_time.hpp"
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
namespace cspark {
namespace d=duckdb;
namespace c=catalyst;
namespace {
class NativeSnapshot final : public catalyst::CurrentTimeSnapshot {
    using Lease = c::QualifiedNative<NativePlanningConnection>;
    using Value = c::QualifiedNative<d::Value>;
    struct GCArgs { std::tuple<Lease, Value, Value> fields; };
    friend struct c::NodeFactory<NativeSnapshot>;
    static GCArgs prepare(c::PlanningOwnerAccess &, NativePlanningConnection connection, d::Value timestamp, d::Value timezone) {
        const auto owner = connection.get();
        if (!owner->context || timestamp.IsNull() || timezone.IsNull() ||
            timestamp.type()!=d::LogicalType::TIMESTAMP_TZ || timezone.type()!=d::LogicalType::VARCHAR)
            throw std::invalid_argument("invalid native time snapshot");
        return {{c::qualify_native(std::move(connection)), c::qualify_native(std::move(timestamp)), c::qualify_native(std::move(timezone))}};
    }
public:
    NativeSnapshot(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CurrentTimeSnapshot(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { CurrentTimeSnapshot::Trace(visitor); fields_.Trace(visitor); }
    d::Value timestamp() const override { return fields_.get<1>().get(); }
    d::Value timezone() const override { return fields_.get<2>().get(); }
    d::Value local_timestamp(const std::string &zone) const override {
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(zone)));
        args.push_back(d::make_uniq<d::BoundConstantExpression>(timestamp()));
        const auto native=bind_native_scalar(*fields_.get<0>().get().get(),"main","timezone",std::move(args));
        return evaluate_native_constant(*fields_.get<0>().get().get(),*native);
    }
    d::Value date(const std::string &zone) const override {
        auto native=bind_native_cast(*fields_.get<0>().get().get(),d::make_uniq<d::BoundConstantExpression>(local_timestamp(zone)),d::LogicalType::DATE);
        return evaluate_native_constant(*fields_.get<0>().get().get(),*native);
    }
private:
    c::PlanningFields<Lease, Value, Value> fields_;
};
}
c::PlanningBorrow<const c::CurrentTimeSnapshot> native_current_time_snapshot(c::PlanningOwnerAccess &access,
    NativePlanningConnection connection, d::Value timestamp, d::Value timezone) {
    return c::NodeFactory<NativeSnapshot>::make(access, std::move(connection), std::move(timestamp), std::move(timezone));
}
NativeCurrentTimeProvider::GCArgs NativeCurrentTimeProvider::prepare(c::PlanningOwnerAccess &, NativePlanningConnection connection) {
    if (!connection.get()->context) throw std::invalid_argument("native clock requires live owner");
    return {{c::qualify_native(std::move(connection))}};
}
c::PlanningBorrow<const c::CurrentTimeSnapshot> NativeCurrentTimeProvider::capture() const {
    auto access = c::CurrentAccess::get();
    const auto connection = fields_.get<0>().get().get();
    d::Value timestamp,timezone;
    connection->context->RunFunctionInTransaction([&] {
        if (!connection->context->TryGetCurrentSetting(d::Identifier("TimeZone"),timezone))
            throw std::invalid_argument("native session TimeZone is unavailable");
        timestamp=d::Value::TIMESTAMPTZ(d::timestamp_tz_t(d::MetaTransaction::Get(*connection->context).start_timestamp));
    });
    return native_current_time_snapshot(access, fields_.get<0>().get(),std::move(timestamp),std::move(timezone));
}
} // namespace cspark
