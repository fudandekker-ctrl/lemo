#pragma once
#include "cspark/catalyst/plans/logical/set_operation_backend.hpp"
#include <duckdb.hpp>
namespace cspark {
class NativeSetOperationBackend final : public catalyst::SetOperationBackend {
public:
    explicit NativeSetOperationBackend(std::shared_ptr<duckdb::Connection> owner) : owner_(std::move(owner)) {
        if (!owner_ || !owner_->context) throw std::invalid_argument("missing native set-operation connection");
    }
    void validate_all_keys(const catalyst::LogicalPlan::Attributes &) const override;
    std::shared_ptr<const catalyst::AggregateFunction> first(catalyst::Expression::Ptr) const override;
    std::shared_ptr<const catalyst::AggregateFunction> sum(catalyst::Expression::Ptr) const override;
    std::shared_ptr<const catalyst::AggregateFunction> count(catalyst::Expression::Ptr) const override;
    std::shared_ptr<const catalyst::BinaryComparison> comparison(std::shared_ptr<const catalyst::BinaryComparison>) const override;
private:
    const std::shared_ptr<duckdb::Connection> owner_;
};
} // namespace cspark
