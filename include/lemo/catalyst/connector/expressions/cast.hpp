#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector {
class Cast final : public Expression {
    using Fields = PlanningFields<cppgc::Member<const Expression>, QualifiedNative<AnnotatedType>, QualifiedNative<AnnotatedType>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<Cast>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, AnnotatedType source, AnnotatedType target) {
        if (!child) throw std::invalid_argument("null connector cast child");
        return {Fields(std::make_tuple(access.member(child), qualify_native(std::move(source)), qualify_native(std::move(target))))};
    }
public:
    Cast(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Expression(access), fields_(std::move(args.fields)) {}
    Ptr expression() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const AnnotatedType &expression_type() const { return fields_.get<1>().get(); }
    const AnnotatedType &data_type() const { return fields_.get<2>().get(); }
    Children children() const override { return {expression()}; }
    std::string describe() const override { return "CAST(" + expression()->describe() + " AS " + data_type().native_type.ToString() + ')'; }
    void Trace(cppgc::Visitor *visitor) const override { Expression::Trace(visitor); fields_.Trace(visitor); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst::connector
