// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst { class NativeScalarUDF; }
namespace lemo::execution::native_scalar {
// Keep the source execution-layer ownership. These rules only rearrange the
// permanent logical tree; they do not invoke a UDF or own aggregate state.
class ExtractNativeScalarUDFFromAggregate final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<ExtractNativeScalarUDFFromAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.native_scalar.ExtractNativeScalarUDFFromAggregate"};
    }
public:
    ExtractNativeScalarUDFFromAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool belongs_to_aggregate(const catalyst::Expression::Ptr &, const catalyst::Aggregate &);
    static bool has_native_scalar_udf_over_aggregate(const catalyst::Expression::Ptr &, const catalyst::Aggregate &);
    static Ptr extract(const catalyst::Aggregate &);
};
class ExtractGroupingNativeScalarUDFFromAggregate final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<ExtractGroupingNativeScalarUDFFromAggregate>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.native_scalar.ExtractGroupingNativeScalarUDFFromAggregate"};
    }
public:
    ExtractGroupingNativeScalarUDFFromAggregate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static bool has_native_scalar_udf(const catalyst::Expression::Ptr &);
    static Ptr extract(const catalyst::Aggregate &);
};
class ExtractNativeScalarUDFs final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<ExtractNativeScalarUDFs>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    ExtractNativeScalarUDFs(PlanningOwnerAccess &access, GCArgs &&) noexcept
        : Rule(access, "org.apache.spark.sql.execution.native_scalar.ExtractNativeScalarUDFs") {}
    Ptr apply(const Ptr &) const override;
private:
    bool can_evaluate_native_scalar(PlanningBorrow<const catalyst::NativeScalarUDF>) const;
    std::vector<catalyst::Expression::Ptr> collect_evaluable_udfs(const catalyst::LogicalPlan &) const;
    Ptr extract(const Ptr &) const;
};

} // namespace lemo::execution::native_scalar
