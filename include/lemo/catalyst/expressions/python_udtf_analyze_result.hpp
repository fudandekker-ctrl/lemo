// Apache Spark 4.0.1 PythonUDF.scala:PythonUDTFAnalyzeResult, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/function_table_subquery_argument_expression.hpp"
namespace lemo::catalyst {
// Result metadata only: creating or invoking the UDTF analyze callback is a
// separate rule/provider responsibility. All expression edges are traced.
class PythonUDTFAnalyzeResult final : public execution::PlanningHeapObject {
public:
    using Selected = FunctionTableSubqueryArgumentExpression::Selected;
private:
    using Fields = PlanningFields<QualifiedNative<AnnotatedType>, bool,
        std::vector<cppgc::Member<const Expression>>, std::vector<cppgc::Member<const SortOrder>>,
        std::vector<cppgc::Member<const PythonUDTFSelectedExpression>>, std::vector<uint8_t>>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<PythonUDTFAnalyzeResult>;
    static GCArgs prepare(PlanningOwnerAccess &, AnnotatedType, bool, Expression::Children,
        SortOrder::Ordering, Selected, std::vector<uint8_t>);
public:
    PythonUDTFAnalyzeResult(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    const AnnotatedType &schema() const { return fields_.get<0>().get(); }
    bool with_single_partition() const { return fields_.get<1>(); }
    Expression::Children partition_by_expressions() const;
    SortOrder::Ordering order_by_expressions() const;
    Selected selected_input_expressions() const;
    const std::vector<uint8_t> &pickled_analyze_result() const { return fields_.get<5>(); }
    PlanningBorrow<const FunctionTableSubqueryArgumentExpression> apply_to_table_argument(
        const std::string &, PlanningBorrow<const FunctionTableSubqueryArgumentExpression>) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
