// Spark 4.0.1 RowLevelOperationRuntimeGroupFiltering.scala; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#pragma once
#include "lemo/catalyst/optimizer/rewrite_predicate_subquery.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/connector/write/row_level_operation.hpp"

namespace lemo::execution::dynamicpruning {
class RowLevelOperationRuntimeGroupFiltering final : public catalyst::Rule<catalyst::LogicalPlan> {
    using LogicalRule = catalyst::Rule<catalyst::LogicalPlan>;
    struct GCArgs {
        cppgc::Member<const LogicalRule> optimize_subqueries;
        cppgc::Member<const catalyst::RewritePredicateSubquery> rewrite_predicate_subquery;
    };
    friend struct catalyst::NodeFactory<RowLevelOperationRuntimeGroupFiltering>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const LogicalRule>,
        catalyst::PredicateSubqueryRewriteOptions);
public:
    RowLevelOperationRuntimeGroupFiltering(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.dynamicpruning.RowLevelOperationRuntimeGroupFiltering"),
          optimize_subqueries_(args.optimize_subqueries), rewrite_predicate_subquery_(args.rewrite_predicate_subquery) {}
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        Rule::Trace(visitor);
        visitor->Trace(optimize_subqueries_);
        visitor->Trace(rewrite_predicate_subquery_);
    }
private:
    Ptr build_matching_rows_plan(PlanningBorrow<const catalyst::DataSourceV2Relation>,
        catalyst::Expression::Ptr, const catalyst::LogicalPlan::Attributes &,
        catalyst::connector::RowLevelOperation::Command) const;
    static catalyst::Expression::Ptr build_dynamic_pruning_condition(Ptr,
        const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
    static catalyst::AttributeMap<catalyst::AttributePtr> build_table_to_scan_attribute_map(
        const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
    cppgc::Member<const LogicalRule> optimize_subqueries_;
    cppgc::Member<const catalyst::RewritePredicateSubquery> rewrite_predicate_subquery_;
};
} // namespace lemo::execution::dynamicpruning
