#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include "mapped_scalar.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
using namespace binding_detail;
using P = ScalarParameter;
using R = ScalarResult;
constexpr udf::LogicalUdf<c::CaseConversionKind> case_conversion_logical[] = {
    {c::CaseConversionKind::Upper, "UPPER", 1, 1},
    {c::CaseConversionKind::Lower, "LOWER", 1, 1},
};
using Kind = c::CaseConversionKind;
constexpr ScalarSignature case_signature{{P::PlainText}, R::PlainText};
constexpr udf::PhysicalUdf<Kind, FixedScalar> case_conversion_physical[] = {
    {Kind::Upper, {"upper", {single_function_family<d::UpperFun::GetFunction>, case_signature, strict_infallible}}},
    {Kind::Lower, {"lower", {single_function_family<d::LowerFun::GetFunction>, case_signature, strict_infallible}}},
};
static_assert(udf::complete(case_conversion_logical, case_conversion_physical));

const FixedScalar &provider(Kind kind, udf::Dialect dialect) {
    return udf::select(udf::lookup(case_conversion_logical, kind), 1, {dialect}, case_conversion_physical);
}
class Definition final:public c::NativeCaseConversionDefinition{
    using Fields = c::PlanningFields<c::CaseConversionKind, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::CaseConversionKind kind, c::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool fixed, bool null_intolerant) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(argument));
        auto value_2 = c::qualify_native(c::AnnotatedType{snapshot.properties.type, snapshot.properties.type.EqualsIncludingCollation(value_1.get().native_type) ? value_1.get().annotations : nullptr});
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = fixed;
        auto value_5 = null_intolerant;
        auto value_6 = std::string(provider(kind, value_3.get().sql_dialect).name);
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6)))};
    }
public:
    NativeScalarSelection selection() const {
        return provider(kind(), stored_snapshot().sql_dialect).selection(udf::lookup(case_conversion_logical, kind()).name);
    }
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeCaseConversionDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeCaseConversionDefinition::Trace(v); fields_.Trace(v); }
    c::CaseConversionKind kind()const override{return stored_kind();}
    std::vector<c::AnnotatedType> input_types()const override{return {stored_argument()};}
    const c::AnnotatedType &result_type()const override{return stored_result();}
    const std::string &debug_name()const override{return stored_name();}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}
    bool throwable()const override{return stored_snapshot().properties.can_throw;}
    bool null_intolerant()const override{return stored_null_intolerant();}
    bool preserves_non_null()const override{return stored_fixed();}
    bool fixed()const{return stored_fixed();}
    const c::AnnotatedType &argument()const{return stored_argument();}
    bool equals(const c::NativeScalarFunction &other)const override{
        const auto *node=dynamic_cast<const Definition *>(&other);
        return node&&stored_kind()==node->stored_kind()&&stored_argument()==node->stored_argument()&&stored_result()==node->stored_result()&&stored_fixed()==node->stored_fixed()&&stored_null_intolerant()==node->stored_null_intolerant()&&binding_detail::same_snapshot(stored_snapshot(),node->stored_snapshot());
    }
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload)^static_cast<size_t>(stored_kind());}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        return restore_fixed_scalar(connection, provider(kind(), udf_dialect(connection)), {stored_argument()},
            stored_snapshot(), stored_fixed(), stored_null_intolerant());
    }
private:
    const Fields fields_;
    const c::CaseConversionKind &stored_kind() const { return fields_.get<0>(); }
    const c::AnnotatedType &stored_argument() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const bool &stored_fixed() const { return fields_.get<4>(); }
    const bool &stored_null_intolerant() const { return fields_.get<5>(); }
    const std::string &stored_name() const { return fields_.get<6>(); }

};
}
execution::PlanningBorrow<const c::CaseConversionExpression> bind_native_case_conversion(d::Connection &connection,c::CaseConversionKind kind,c::Expression::Ptr child){
    auto access = execution::CurrentAccess::get();
    if(!child||!child->resolved()||child->data_type().id()!=d::LogicalTypeId::VARCHAR)throw std::invalid_argument("Case conversion binding requires a resolved VARCHAR child");
    if(kind!=c::CaseConversionKind::Upper&&kind!=c::CaseConversionKind::Lower)throw std::invalid_argument("invalid case conversion kind");
    c::AnnotatedType argument{child->data_type(),child->type_annotations()};
    auto native = provider(kind, udf_dialect(connection)).bind_slots(connection, {argument});
    auto definition=c::NodeFactory<Definition>::make(access, kind,argument,snapshot_native_expression(connection,*native),direct_slots(*native, 1),native->PropagatesNullValues());
    if(kind==c::CaseConversionKind::Upper)return c::NodeFactory<c::Upper>::make(access, child,definition);
    return c::NodeFactory<c::Lower>::make(access, child,definition);
}
d::unique_ptr<d::Expression> restore_native_case_conversion(d::Connection &connection,const c::CaseConversionExpression &expression){
    const auto function = expression.function();
    const auto definition = function ? dynamic_cast<const Definition *>(&*function) : nullptr;
    if (!definition || !expression.binding_matches_input())
        throw std::invalid_argument("Case conversion requires a valid native definition provider");
    return definition->restore(connection);
}
bool can_collapse_native_case_conversion(const c::CaseConversionExpression &outer,const c::CaseConversionExpression &inner){
    if (!outer.binding_matches_input() || !inner.binding_matches_input()) return false;
    const auto *a=dynamic_cast<const Definition *>(outer.function().operator->()),*b=dynamic_cast<const Definition *>(inner.function().operator->());
    if(!a||!b||!a->fixed()||!b->fixed()||!(a->argument()==a->result_type())||!(b->argument()==b->result_type()))return false;
    if(outer.kind()==inner.kind())return true;
    const auto *literal=dynamic_cast<const c::Literal *>(inner.child().operator->());
    if(!literal)return false;
    if(literal->value().IsNull())return true;
    const auto stats=d::BaseStatistics::FromConstant(literal->value());
    return !d::StringStats::CanContainUnicode(stats);
}
std::optional<NativeScalarSelection> binding_detail::case_conversion_selection(const c::NativeScalarFunction &function) {
    if (const auto *node = dynamic_cast<const Definition *>(&function)) return node->selection();
    return {};
}
} // namespace lemo
