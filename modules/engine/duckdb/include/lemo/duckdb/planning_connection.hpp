#pragma once
#include "lemo/common/cancellation.hpp"
#include <memory>
#include <vector>
#include <utility>

namespace duckdb { class Connection; }

namespace lemo {
// Non-owning access to a compilation's cancellation. A session owns the
// returned subscription and must destroy it before its Connection.
class NativePlanningCancellation final {
public:
    NativePlanningCancellation() = default;
    void check() const;
    std::shared_ptr<void> subscribe(duckdb::Connection &) const;
private:
    friend class NativePlanningCancellationScope;
    explicit NativePlanningCancellation(std::weak_ptr<const CancellationContext> value)
        : cancelled_(std::move(value)) {}
    std::weak_ptr<const CancellationContext> cancelled_;
};
// Copies retain only this role's standard-owned native Connection block; an
// outside alias/custom-deleter control block is never a planning field.
class NativePlanningConnection final {
public:
    NativePlanningConnection() = default;
    static NativePlanningConnection create(std::unique_ptr<duckdb::Connection> connection);
    explicit operator bool() const noexcept { return bool(connection_); }
    std::shared_ptr<duckdb::Connection> get() const;
private:
    friend class NativePlanningCancellationScope;
    std::weak_ptr<const CancellationContext> cancellation_;
    explicit NativePlanningConnection(std::shared_ptr<duckdb::Connection> value) noexcept
        : connection_(std::move(value)) {}
    std::shared_ptr<duckdb::Connection> connection_;
};
// Compilation-local subscriptions; escaped planning attachments retain only a
// weak cancellation check. Destroy before handing the compiled plan to execution.
class NativePlanningCancellationScope final {
public:
    explicit NativePlanningCancellationScope(CancellationContext cancelled);
    NativePlanningCancellationScope(const NativePlanningCancellationScope &) = delete;
    NativePlanningCancellationScope &operator=(const NativePlanningCancellationScope &) = delete;
    NativePlanningConnection create_connection(std::unique_ptr<duckdb::Connection> connection);
    NativePlanningCancellation cancellation() const { return NativePlanningCancellation(cancelled_); }
private:
    std::shared_ptr<const CancellationContext> cancelled_;
    // Withdraw and drain interrupt callbacks before the check context expires.
    std::vector<std::shared_ptr<void>> subscriptions_;
};
} // namespace lemo
