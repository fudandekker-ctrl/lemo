#pragma once
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst::connector::filter {
class AlwaysTrue final : public PredicateValue {
    friend struct catalyst::NodeFactory<AlwaysTrue>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare_value(access, "ALWAYS_TRUE", {}); }
public:
    AlwaysTrue(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PredicateValue(access, std::move(args)) {}
    bool value() const { return true; }
    duckdb::LogicalType data_type() const { return duckdb::LogicalType::BOOLEAN; }
    std::string describe() const override { return "TRUE"; }
};
} // namespace lemo::catalyst::connector::filter
