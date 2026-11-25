// Spark 4.0.1 catalyst/planning/patterns.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"

namespace lemo::catalyst {
class GroupBasedRowLevelOperation final {
public:
    struct Result {
        PlanningBorrow<const ReplaceData> command;
        Expression::Ptr condition;
        std::optional<Expression::Ptr> group_filter_condition;
        LogicalPlan::Ptr read_relation;
    };
    static std::optional<Result> unapply(const LogicalPlan::Ptr &);
};
} // namespace lemo::catalyst
