// Apache Spark 4.0.1 FunctionTableSubqueryArgumentExpression.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/table_function_selected_expression.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::catalyst {
class FunctionTableSubqueryArgumentExpression final : public UnevaluableExpression<SubqueryExpression<LogicalPlan>> {
public:
    using Selected = std::vector<PlanningBorrow<const TableFunctionSelectedExpression>>;
    using BindStruct = PlanningClosure<PlanningBorrow<const CreateNamedStruct>(const PlanningBorrow<const CreateNamedStruct> &)>;
    using Aliases = std::vector<PlanningBorrow<const Alias>>;
private:
    using LocalFields = PlanningFields<std::vector<cppgc::Member<const Expression>>, bool,
        std::vector<cppgc::Member<const SortOrder>>, std::vector<cppgc::Member<const TableFunctionSelectedExpression>>>;
    struct GCArgs { PreparedBase base; LocalFields fields; };
    friend struct NodeFactory<FunctionTableSubqueryArgumentExpression>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanPtr, Expressions = {}, ExprId = ExprId::new_expr_id(),
        Expressions = {}, bool = false, SortOrder::Ordering = {}, Selected = {});
public:
    FunctionTableSubqueryArgumentExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression<SubqueryExpression<LogicalPlan>>(access, std::move(args.base)), fields_(std::move(args.fields)),
          cache_({std::nullopt, std::nullopt, std::nullopt}) {}
    Expressions partition_by_expressions() const;
    bool with_single_partition() const { return fields_.get<1>(); }
    SortOrder::Ordering order_by_expressions() const;
    Selected selected_input_expressions() const;
    bool has_repartitioning() const { return with_single_partition() || !fields_.get<0>().empty(); }
    Aliases extra_projected_partitioning_expressions() const;
    std::vector<int32_t> partitioning_expression_indexes() const;
    // STRUCT binding is the only computation-type adaptation. The returned
    // logical blueprint remains unbound when no qualified binder is supplied.
    PlanPtr evaluable(BindStruct = {}, PartitionExpressionOptions = {}) const;
    duckdb::LogicalType data_type() const override { return plan()->schema().data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::struct_type(data_type(), plan()->schema().fields); }
    bool nullable() const override { return false; }
    PlanningBorrow<const FunctionTableSubqueryArgumentExpression> with_plan_and_outer_attrs(PlanPtr, Expressions) const;
    PlanningBorrow<const FunctionTableSubqueryArgumentExpression> with_properties(Expressions, bool, SortOrder::Ordering, Selected) const;
    PlanningBorrow<const PlanExpression<LogicalPlan>> with_new_plan(PlanPtr) const override;
    PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_outer_attrs(Expressions) const override;
    PlanningBorrow<const SubqueryExpression<LogicalPlan>> with_new_hint(std::shared_ptr<const HintInfo>) const override;
    std::string node_name() const override { return "FunctionTableSubqueryArgumentExpression"; }
    std::string arg_string(int32_t) const override { return "table-argument#" + std::to_string(expr_id().id); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"exprId", std::to_string(expr_id().id)}}; }
    void Trace(cppgc::Visitor *visitor) const override {
        UnevaluableExpression<SubqueryExpression<LogicalPlan>>::Trace(visitor); fields_.Trace(visitor); cache_.Trace(visitor);
    }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION}; }
private:
    const LocalFields fields_;
    mutable PlanningFields<std::optional<std::vector<cppgc::Member<const Alias>>>,
        std::optional<std::vector<int32_t>>, std::optional<cppgc::Member<const LogicalPlan>>> cache_;
};
} // namespace lemo::catalyst
