// Apache Spark 4.0.1 ViewResolution.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/view.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::catalyst {
class ViewResolution {
public:
    using ResolveChild = PlanningClosure<LogicalPlan::Ptr(const LogicalPlan::Ptr &)>;
    using CheckChild = PlanningClosure<void(const LogicalPlan::Ptr &)>;
    static std::string column_resolution_key(const std::string &);
    static LogicalPlan::Ptr project_saved_output(const CatalogTable &, ViewSchemaMode, LogicalPlan::Ptr);
    static PlanningBorrow<const View> resolve(PlanningBorrow<const View>, const ResolveChild &, const CheckChild &);
};
} // namespace lemo::catalyst
