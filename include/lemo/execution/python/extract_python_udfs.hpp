// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::execution::python {
// Keep the source execution-layer ownership. These rules only rearrange the
// permanent logical tree; they do not invoke a UDF or own aggregate state.
class ExtractPythonUDFFromAggregate final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<ExtractPythonUDFFromAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.python.ExtractPythonUDFFromAggregate"};
    }
public:
    ExtractPythonUDFFromAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool belongs_to_aggregate(const catalyst::Expression::Ptr &, const catalyst::Aggregate &);
    static bool has_python_udf_over_aggregate(const catalyst::Expression::Ptr &, const catalyst::Aggregate &);
    static Ptr extract(const catalyst::Aggregate &);
};
class ExtractGroupingPythonUDFFromAggregate final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<ExtractGroupingPythonUDFFromAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.python.ExtractGroupingPythonUDFFromAggregate"};
    }
public:
    ExtractGroupingPythonUDFFromAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool has_scalar_python_udf(const catalyst::Expression::Ptr &);
    static Ptr extract(const catalyst::Aggregate &);
};
} // namespace lemo::execution::python
