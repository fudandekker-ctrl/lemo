#pragma once
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule.hpp"

namespace lemo {
class MergeCountBranches final : public catalyst::Rule<catalyst::LogicalPlan> {
    friend struct catalyst::NodeFactory<MergeCountBranches>;
    struct GCArgs { std::string rule_name; };
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {name}; }
public:
    static constexpr const char *name = "lemo.native.MergeCountBranches";
    MergeCountBranches(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
};
} // namespace lemo
