// Apache Spark 4.0.1 optimizer/objects.scala, Apache-2.0.
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/optimizer/eliminate_serialization.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/schema_pruning.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::catalyst {
class CombineTypedFilters final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct NodeFactory<CombineTypedFilters>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.optimizer.CombineTypedFilters"}; }
public:
    CombineTypedFilters(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
class EliminateMapObjects final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct NodeFactory<EliminateMapObjects>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.optimizer.EliminateMapObjects"}; }
public:
    EliminateMapObjects(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
class ReassignLambdaVariableID final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct NodeFactory<ReassignLambdaVariableID>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.optimizer.ReassignLambdaVariableID"}; }
public:
    ReassignLambdaVariableID(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
class ObjectSerializerPruning final : public Rule<LogicalPlan> {
public:
    using BindNamedStruct = PlanningClosure<PlanningBorrow<const CreateNamedStruct>(const PlanningBorrow<const CreateNamedStruct> &)>;
private:
    using StoredBind = typename FieldCodec<BindNamedStruct>::Stored;
    using Fields = PlanningFields<StoredBind>;
    struct GCArgs { std::string name; Fields fields; };
    friend struct NodeFactory<ObjectSerializerPruning>;
    static GCArgs prepare(PlanningOwnerAccess &access, BindNamedStruct bind = {}) {
        return {"org.apache.spark.sql.catalyst.optimizer.ObjectSerializerPruning",
            Fields(std::make_tuple(FieldCodec<BindNamedStruct>::store(access, std::move(bind))))};
    }
public:
    ObjectSerializerPruning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    Ptr apply(const Ptr &) const override;
    static void collect_struct_type(const AnnotatedType &, std::vector<AnnotatedType> &);
    NamedExpressionPtr prune_serializer(NamedExpressionPtr, const AnnotatedType &) const;
    static bool is_null_condition(Expression::Ptr);
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v); fields_.Trace(v); }
private:
    PlanningBorrow<const CreateNamedStruct> bind_struct(PlanningBorrow<const CreateNamedStruct>) const;
    Expression::Ptr prune_named_struct(PlanningBorrow<const CreateNamedStruct>, const AnnotatedType &) const;
    Expression::Ptr align_null_type_in_if(Expression::Ptr) const;
    const Fields fields_;
};
} // namespace lemo::catalyst
