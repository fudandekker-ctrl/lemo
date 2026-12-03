#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include <stdexcept>

namespace lemo {
NativePlanningConnection NativePlanningConnection::create(std::unique_ptr<duckdb::Connection> connection) {
    if (!connection) throw std::invalid_argument("native read requires an actual Connection");
    freeze_native_binding_environment(*connection);
    return NativePlanningConnection(std::shared_ptr<duckdb::Connection>(std::move(connection)));
}
std::shared_ptr<duckdb::Connection> NativePlanningConnection::get() const {
    if (!connection_) throw std::logic_error("empty native read Connection attachment");
    (void)capture_native_binding_environment(*connection_);
    return connection_;
}
} // namespace lemo
