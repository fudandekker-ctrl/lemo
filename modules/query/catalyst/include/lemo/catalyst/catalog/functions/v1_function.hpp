// Apache Spark 4.0.1 internal/connector/V1Function.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/catalog/functions/function.hpp"
#include "lemo/catalyst/expressions/expression_info.hpp"
namespace lemo::catalyst {
// Source UnboundFunction wrapper for metadata commands only.
class V1Function final : public UnboundFunction {
    struct GCArgs { cppgc::Member<const ExpressionInfo> info; };
    friend struct NodeFactory<V1Function>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const ExpressionInfo> info) {
        if (!info) throw std::invalid_argument("null V1Function ExpressionInfo");
        return {access.member(info)};
    }
public:
    V1Function(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnboundFunction(access), fields_({args.info}) {}
    PlanningBorrow<const ExpressionInfo> info() const { return CurrentAccess::get().local(fields_.get<0>()); }
    std::string name() const override { return info()->get_name(); }
    std::string description() const override { return info()->get_usage(); }
    PlanningBorrow<const BoundFunction> bind(const PlanSchema &) const override {
        throw std::logic_error("_LEGACY_ERROR_TEMP_3110: V1Function does not support V2 binding");
    }
    void Trace(cppgc::Visitor *visitor) const override { UnboundFunction::Trace(visitor); fields_.Trace(visitor); }
private:
    const PlanningFields<cppgc::Member<const ExpressionInfo>> fields_;
};
} // namespace lemo::catalyst
