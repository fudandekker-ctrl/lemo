#pragma once
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst::connector::filter {
class AlwaysFalse final : public PredicateValue {
    friend struct catalyst::NodeFactory<AlwaysFalse>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare_value(access, "ALWAYS_FALSE", {}); }
public:
    AlwaysFalse(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PredicateValue(access, std::move(args)) {}
    bool value() const { return false; }
    duckdb::LogicalType data_type() const { return duckdb::LogicalType::BOOLEAN; }
    std::string describe() const override { return "FALSE"; }
};
} // namespace lemo::catalyst::connector::filter
