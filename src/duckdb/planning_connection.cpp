#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/main/connection.hpp>
#include <stdexcept>

namespace lemo {
NativePlanningConnection NativePlanningConnection::create(std::unique_ptr<duckdb::Connection> connection) {
    if (!connection) throw std::invalid_argument("native read requires an actual Connection");
    return NativePlanningConnection(std::shared_ptr<duckdb::Connection>(std::move(connection)));
}
std::shared_ptr<duckdb::Connection> NativePlanningConnection::get() const {
    if (!connection_) throw std::logic_error("empty native read Connection attachment");
    return connection_;
}
} // namespace lemo
