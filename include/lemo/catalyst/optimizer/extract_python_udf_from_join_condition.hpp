// Apache Spark 4.0.1 optimizer/joins.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst {
class ExtractPythonUDFFromJoinCondition final : public Rule<LogicalPlan>, public PredicateHelper {
    struct GCArgs { std::string name; };
    friend struct NodeFactory<ExtractPythonUDFFromJoinCondition>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.catalyst.optimizer.ExtractPythonUDFFromJoinCondition"};
    }
public:
    ExtractPythonUDFFromJoinCondition(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool has_unevaluable_python_udf(const Expression::Ptr &, const Join &);
};
} // namespace lemo::catalyst
