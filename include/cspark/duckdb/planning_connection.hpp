#pragma once
#include <duckdb.hpp>
#include <memory>
#include <stdexcept>

namespace cspark {
// Copies retain only this role's standard-owned native Connection block; an
// outside alias/custom-deleter control block is never a planning field.
class NativePlanningConnection final {
public:
    NativePlanningConnection() = default;
    static NativePlanningConnection create(std::unique_ptr<duckdb::Connection> connection) {
        if (!connection) throw std::invalid_argument("native read requires an actual Connection");
        return NativePlanningConnection(std::shared_ptr<duckdb::Connection>(std::move(connection)));
    }
    explicit operator bool() const noexcept { return bool(connection_); }
    std::shared_ptr<duckdb::Connection> get() const {
        if (!connection_) throw std::logic_error("empty native read Connection attachment");
        return connection_;
    }
private:
    explicit NativePlanningConnection(std::shared_ptr<duckdb::Connection> value) noexcept
        : connection_(std::move(value)) {}
    std::shared_ptr<duckdb::Connection> connection_;
};
} // namespace cspark
