// Spark 4.0.1 DistributionAndOrderingUtils.scala; Apache-2.0.
// fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_expression_utils.hpp"
#include "lemo/catalyst/connector/write/requires_distribution_and_ordering.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
namespace lemo::execution::datasources::v2 {
// Type policy remains with the actual native analysis adapter. It must supply
// the complete source-ordered ANSI/non-ANSI rule list for its supported domain;
// an absent provider is never represented by an empty successful executor.
class DistributionAndOrderingResolution : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const DistributionAndOrderingResolution>;
    using Rules = std::vector<PlanningBorrow<const catalyst::Rule<catalyst::LogicalPlan>>>;
    virtual Rules type_coercion_rules(bool ansi_enabled) const = 0;
protected:
    explicit DistributionAndOrderingResolution(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class DistributionAndOrderingUtils {
public:
    static catalyst::LogicalPlan::Ptr prepare_query(
        catalyst::connector::Write::Ptr, catalyst::LogicalPlan::Ptr,
        V2ExpressionUtils::Catalog = {}, DistributionAndOrderingResolution::Ptr = {});
};
} // namespace lemo::execution::datasources::v2
