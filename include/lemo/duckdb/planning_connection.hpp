#pragma once
#include <memory>
#include <utility>

namespace duckdb { class Connection; }

namespace lemo {
// Copies retain only this role's standard-owned native Connection block; an
// outside alias/custom-deleter control block is never a planning field.
class NativePlanningConnection final {
public:
    NativePlanningConnection() = default;
    static NativePlanningConnection create(std::unique_ptr<duckdb::Connection> connection);
    explicit operator bool() const noexcept { return bool(connection_); }
    std::shared_ptr<duckdb::Connection> get() const;
private:
    explicit NativePlanningConnection(std::shared_ptr<duckdb::Connection> value) noexcept
        : connection_(std::move(value)) {}
    std::shared_ptr<duckdb::Connection> connection_;
};
} // namespace lemo
