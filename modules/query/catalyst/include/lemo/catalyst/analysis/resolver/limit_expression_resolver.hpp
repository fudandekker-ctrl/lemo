// Apache Spark 4.0.1 LimitExpressionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/expressions/constant_evaluation.hpp"
#include "lemo/catalyst/expressions/expression.hpp"
namespace lemo::catalyst {
class LimitExpressionResolver final : public execution::PlanningHeapObject, public TreeNodeResolver<Expression, Expression> {
    using StoredEvaluator = typename FieldCodec<ConstantEvaluator>::Stored;
    struct GCArgs { std::tuple<StoredEvaluator> fields; };
    friend struct NodeFactory<LimitExpressionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &access, ConstantEvaluator evaluator = {}) {
        return {{FieldCodec<ConstantEvaluator>::store(access, evaluator)}};
    }
public:
    LimitExpressionResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); TreeNodeResolver<Expression, Expression>::Trace(visitor); fields_.Trace(visitor);
    }
    Expression::Ptr resolve(const Expression::Ptr &) const override;
private:
    void validate_limit_expression(const Expression::Ptr &, const std::string &) const;
    ConstantEvaluator evaluator() const { auto access = CurrentAccess::get(); return FieldRead<StoredEvaluator>::read(access, fields_.get<0>()); }
    PlanningFields<StoredEvaluator> fields_;
};
} // namespace lemo::catalyst
