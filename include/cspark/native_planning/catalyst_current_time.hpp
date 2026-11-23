#pragma once
#include "cspark/catalyst/optimizer/compute_current_time.hpp"
#include <duckdb.hpp>
namespace cspark {
// An immutable native snapshot can be supplied by a query planning context.
std::shared_ptr<const catalyst::CurrentTimeSnapshot> native_current_time_snapshot(
    std::shared_ptr<duckdb::Connection>, duckdb::Value timestamp, duckdb::Value timezone);
class NativeCurrentTimeProvider final : public catalyst::CurrentTimeProvider {
public:
    explicit NativeCurrentTimeProvider(std::shared_ptr<duckdb::Connection> connection);
    std::shared_ptr<const catalyst::CurrentTimeSnapshot> capture() const override;
private:
    const std::shared_ptr<duckdb::Connection> connection_;
};
} // namespace cspark
