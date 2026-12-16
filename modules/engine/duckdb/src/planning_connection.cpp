#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include <stdexcept>

namespace lemo {
void NativePlanningCancellation::check() const {
    if (const auto cancelled = cancelled_.lock()) (*cancelled)();
}
std::shared_ptr<void> NativePlanningCancellation::subscribe(duckdb::Connection &connection) const {
    const auto cancelled = cancelled_.lock();
    if (!cancelled) return {};
    (*cancelled)();
    auto subscription = cancelled->subscribe([weak = cancelled_, &connection] {
        // Only signal this session's connection; do not retain the request or
        // enter the planning owner. An expired compilation cannot cancel AQE.
        if (const auto active = weak.lock()) connection.Interrupt();
    });
    (*cancelled)();
    return subscription;
}
NativePlanningConnection NativePlanningConnection::create(std::unique_ptr<duckdb::Connection> connection) {
    if (!connection) throw std::invalid_argument("native read requires an actual Connection");
    freeze_native_binding_environment(*connection);
    return NativePlanningConnection(std::shared_ptr<duckdb::Connection>(std::move(connection)));
}
std::shared_ptr<duckdb::Connection> NativePlanningConnection::get() const {
    if (!connection_) throw std::logic_error("empty native read Connection attachment");
    if (const auto cancelled=cancellation_.lock()) (*cancelled)();
    check_native_binding_environment(*connection_);
    return connection_;
}
NativePlanningCancellationScope::NativePlanningCancellationScope(CancellationContext cancelled)
    : cancelled_(std::make_shared<const CancellationContext>(std::move(cancelled))) {
    (*cancelled_)();
}
NativePlanningConnection NativePlanningCancellationScope::create_connection(std::unique_ptr<duckdb::Connection> connection) {
    (*cancelled_)();
    if (!connection) throw std::invalid_argument("native read requires an actual Connection");
    auto attachment=NativePlanningConnection(std::shared_ptr<duckdb::Connection>(std::move(connection)));
    attachment.cancellation_=cancelled_;
    // Do not enter the planning owner or role locks from the cancel callback.
    // DuckDB Interrupt only sets this connection's atomic interruption state.
    subscriptions_.push_back(cancelled_->subscribe([connection=attachment.connection_] {connection->Interrupt();}));
    (*cancelled_)();
    freeze_native_binding_environment(*attachment.connection_);
    (*cancelled_)();
    return attachment;
}
} // namespace lemo
