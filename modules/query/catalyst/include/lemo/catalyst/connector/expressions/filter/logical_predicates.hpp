#pragma once
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst::connector::filter {
class And final : public PredicateValue {
    friend struct catalyst::NodeFactory<And>;
    static GCArgs prepare(PlanningOwnerAccess &access, PredicatePtr left, PredicatePtr right) {
        return prepare_value(access, "AND", {left, right});
    }
public:
    And(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PredicateValue(access, std::move(args)) {}
    PredicatePtr left() const { return CurrentAccess::get().cast<const Predicate>(children().at(0)); }
    PredicatePtr right() const { return CurrentAccess::get().cast<const Predicate>(children().at(1)); }
};
class Or final : public PredicateValue {
    friend struct catalyst::NodeFactory<Or>;
    static GCArgs prepare(PlanningOwnerAccess &access, PredicatePtr left, PredicatePtr right) {
        return prepare_value(access, "OR", {left, right});
    }
public:
    Or(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PredicateValue(access, std::move(args)) {}
    PredicatePtr left() const { return CurrentAccess::get().cast<const Predicate>(children().at(0)); }
    PredicatePtr right() const { return CurrentAccess::get().cast<const Predicate>(children().at(1)); }
};
class Not final : public PredicateValue {
    friend struct catalyst::NodeFactory<Not>;
    static GCArgs prepare(PlanningOwnerAccess &access, PredicatePtr child) { return prepare_value(access, "NOT", {child}); }
public:
    Not(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PredicateValue(access, std::move(args)) {}
    PredicatePtr child() const { return CurrentAccess::get().cast<const Predicate>(children().at(0)); }
};
} // namespace lemo::catalyst::connector::filter
