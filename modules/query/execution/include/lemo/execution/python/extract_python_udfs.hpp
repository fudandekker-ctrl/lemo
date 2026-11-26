// Apache Spark 4.0.1 execution/python/ExtractPythonUDFs.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst { class PythonUDF; }
namespace lemo::execution::python {
// Native type-policy boundary for Spark's recursive containsUDT decision.
// Classification includes nested fields/elements; it does not bind or evaluate.
class PythonUDFTypeSupport : public PlanningHeapObject {
public:
    virtual bool contains_udt(const catalyst::AnnotatedType &) const = 0;
protected:
    explicit PythonUDFTypeSupport(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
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
class ExtractPythonUDFs final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { cppgc::Member<const PythonUDFTypeSupport> types; };
    friend struct catalyst::NodeFactory<ExtractPythonUDFs>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const PythonUDFTypeSupport> types = {}) {
        return {access.member(types)};
    }
public:
    ExtractPythonUDFs(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.python.ExtractPythonUDFs"), types_(args.types) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); visitor->Trace(types_); }
private:
    int32_t correct_eval_type(PlanningBorrow<const catalyst::PythonUDF>) const;
    bool can_evaluate_in_python(PlanningBorrow<const catalyst::PythonUDF>) const;
    std::vector<catalyst::Expression::Ptr> collect_evaluable_udfs(const catalyst::LogicalPlan &) const;
    Ptr extract(const Ptr &) const;
    cppgc::Member<const PythonUDFTypeSupport> types_;
};
class ExtractPythonUDTFs final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<ExtractPythonUDTFs>;
    static GCArgs prepare(PlanningOwnerAccess &) {
        return {"org.apache.spark.sql.execution.python.ExtractPythonUDTFs"};
    }
public:
    ExtractPythonUDTFs(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
} // namespace lemo::execution::python
