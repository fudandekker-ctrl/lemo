#include "cspark/native_planning/catalyst_current_time.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
namespace cspark {
namespace d=duckdb;
namespace {
class NativeSnapshot final : public catalyst::CurrentTimeSnapshot {
public:
    NativeSnapshot(std::shared_ptr<d::Connection> connection,d::Value timestamp,d::Value timezone)
        : connection_(std::move(connection)),timestamp_(std::move(timestamp)),timezone_(std::move(timezone)) {
        if (!connection_ || !connection_->context || timestamp_.IsNull() || timezone_.IsNull() ||
            timestamp_.type()!=d::LogicalType::TIMESTAMP_TZ || timezone_.type()!=d::LogicalType::VARCHAR)
            throw std::invalid_argument("invalid native time snapshot");
    }
    d::Value timestamp() const override { return timestamp_; }
    d::Value timezone() const override { return timezone_; }
    d::Value local_timestamp(const std::string &zone) const override {
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(zone)));
        args.push_back(d::make_uniq<d::BoundConstantExpression>(timestamp_));
        const auto native=bind_native_scalar(*connection_,"main","timezone",std::move(args));
        return evaluate_native_constant(*connection_,*native);
    }
    d::Value date(const std::string &zone) const override {
        auto native=bind_native_cast(*connection_,d::make_uniq<d::BoundConstantExpression>(local_timestamp(zone)),d::LogicalType::DATE);
        return evaluate_native_constant(*connection_,*native);
    }
private:
    const std::shared_ptr<d::Connection> connection_;
    const d::Value timestamp_,timezone_;
};
}
std::shared_ptr<const catalyst::CurrentTimeSnapshot> native_current_time_snapshot(std::shared_ptr<d::Connection> connection,
    d::Value timestamp,d::Value timezone) {
    return std::make_shared<NativeSnapshot>(std::move(connection),std::move(timestamp),std::move(timezone));
}
NativeCurrentTimeProvider::NativeCurrentTimeProvider(std::shared_ptr<d::Connection> connection) : connection_(std::move(connection)) {
    if (!connection_ || !connection_->context) throw std::invalid_argument("native clock requires live owner");
}
std::shared_ptr<const catalyst::CurrentTimeSnapshot> NativeCurrentTimeProvider::capture() const {
    d::Value timestamp,timezone;
    connection_->context->RunFunctionInTransaction([&] {
        if (!connection_->context->TryGetCurrentSetting(d::Identifier("TimeZone"),timezone))
            throw std::invalid_argument("native session TimeZone is unavailable");
        timestamp=d::Value::TIMESTAMPTZ(d::timestamp_tz_t(d::MetaTransaction::Get(*connection_->context).start_timestamp));
    });
    return native_current_time_snapshot(connection_,std::move(timestamp),std::move(timezone));
}
} // namespace cspark
