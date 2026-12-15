// Adapted from Spark 4.0.1 PythonUDF.scala selected-expression metadata; Apache-2.0.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. No Python runtime dependency.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
namespace lemo::catalyst {
class TableFunctionSelectedExpression final : public execution::PlanningHeapObject {
    struct GCArgs { cppgc::Member<const Expression> expression; std::optional<std::string> alias; };
    friend struct NodeFactory<TableFunctionSelectedExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr expression, std::optional<std::string> alias = {}) {
        if (!expression) throw std::invalid_argument("null UDTF selected expression");
        return {access.member(expression), std::move(alias)};
    }
public:
    TableFunctionSelectedExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_({args.expression, std::move(args.alias)}) {}
    Expression::Ptr expression() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::optional<std::string> &alias() const { return fields_.get<1>(); }
    bool equals(const TableFunctionSelectedExpression &other) const {
        return alias() == other.alias() && expression()->fast_equals(*other.expression());
    }
    size_t hash_code() const { return expression()->hash_code() ^ (alias() ? std::hash<std::string>{}(*alias()) ^ 1 : 0); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    const PlanningFields<cppgc::Member<const Expression>, std::optional<std::string>> fields_;
};
} // namespace lemo::catalyst
