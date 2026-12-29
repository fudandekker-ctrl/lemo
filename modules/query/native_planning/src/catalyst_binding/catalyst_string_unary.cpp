#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include "mapped_scalar.hpp"
#include "../shared/scalar_calls.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <core_functions/scalar/string_functions.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
using namespace binding_detail;
std::string default_collation(d::Connection &connection){
    std::string result;connection.context->RunFunctionInTransaction([&]{result=d::Settings::Get<d::DefaultCollationSetting>(*connection.context);});return result;
}
constexpr udf::LogicalUdf<c::StringUnaryKind> string_logical[] = {
    {c::StringUnaryKind::Length, "LENGTH", 1, 1, udf::domains(udf::Domain::Standard, udf::Domain::Binary)},
    {c::StringUnaryKind::OctetLength, "OCTET_LENGTH", 1, 1, udf::domains(udf::Domain::Standard, udf::Domain::Text)},
    {c::StringUnaryKind::BitLength, "BIT_LENGTH", 1, 1, udf::domains(udf::Domain::Standard, udf::Domain::Binary)},
    {c::StringUnaryKind::Ascii, "ASCII", 1, 1},
    {c::StringUnaryKind::Chr, "CHR", 1, 1},
};
using Kind = c::StringUnaryKind;
constexpr const char *measure_name(AdaptedOp op, bool blob = false, TextLengthPolicy policy = TextLengthPolicy::Length) {
    return text_measure(op, blob, policy).native_name;
}
constexpr FixedScalar octets{measure_name(AdaptedOp::OctetLength, true),
    {d::OctetLengthFun::GetFunctions, strict_infallible}};
constexpr udf::PhysicalUdf<Kind, FixedScalar> string_physical[] = {
    {Kind::Length, {measure_name(AdaptedOp::Length, false, TextLengthPolicy::Length), {d::LengthFun::GetFunctions, strict_infallible}}, {udf::Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.text_length == TextLengthPolicy::Length; })}},
    {Kind::Length, {measure_name(AdaptedOp::Length, false, TextLengthPolicy::CharLength), {d::LengthFun::GetFunctions, strict_infallible}}, {udf::Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.text_length == TextLengthPolicy::CharLength; })}},
    {Kind::Length, octets, {udf::Domain::Binary}},
    {Kind::OctetLength, octets},
    {Kind::OctetLength, {measure_name(AdaptedOp::OctetLength), {single_function_family<d::StrlenFun::GetFunction>, strict_infallible}},
        {udf::Domain::Text}},
    {Kind::BitLength, {measure_name(AdaptedOp::BitLength), {d::BitLengthFun::GetFunctions, strict_infallible}}},
    {Kind::BitLength, {measure_name(AdaptedOp::BitLength), {d::BitLengthFun::GetFunctions, strict_infallible}}, {udf::Domain::Binary}},
    {Kind::Ascii, {measure_name(AdaptedOp::Ascii), {single_function_family<d::ASCIIFun::GetFunction>, strict_infallible}}},
    {Kind::Chr, {adapted_contract(AdaptedOp::Chr).native_name, {single_function_family<d::ChrFun::GetFunction>, strict_fallible}}},
};
static_assert(udf::complete(string_logical, string_physical));

const FixedScalar &provider(Kind kind, udf::Facts facts, const d::LogicalType &type) {
    if ((kind == Kind::Length || kind == Kind::BitLength) && type.id() == d::LogicalTypeId::BLOB)
        facts.domain = udf::Domain::Binary;
    if (kind == Kind::OctetLength && type.id() == d::LogicalTypeId::VARCHAR) facts.domain = udf::Domain::Text;
    return udf::select(udf::lookup(string_logical, kind), 1, facts, string_physical);
}
class Definition final:public c::NativeStringUnaryDefinition{
    using Fields = c::PlanningFields<c::StringUnaryKind, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::StringUnaryKind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot, std::string collation, bool nullable, bool null_intolerant) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(arguments));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = std::move(collation);
        auto value_5 = nullable;
        auto value_6 = null_intolerant;
        auto value_7 = std::string(udf::lookup(string_logical, kind).name);
        for (auto &ch : value_7) if (ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6), std::move(value_7)))};
    }
public:
    NativeScalarSelection selection() const {
        const auto &selected = provider(kind(), {stored_snapshot().sql_dialect}, stored_arguments()[0].native_type);
        return selected.selection(udf::lookup(string_logical, kind()).name);
    }
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeStringUnaryDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeStringUnaryDefinition::Trace(v); fields_.Trace(v); }
    c::StringUnaryKind kind()const override{return stored_kind();}
    std::vector<c::AnnotatedType> input_types()const override{return stored_arguments();}
    const c::AnnotatedType &result_type()const override{return stored_result();}
    const std::string &debug_name()const override{return stored_name();}
    bool result_nullable()const override{return stored_nullable();}bool null_intolerant()const override{return stored_null_intolerant();}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}bool throwable()const override{return stored_snapshot().properties.can_throw;}
    bool equals(const c::NativeScalarFunction &other)const override{
        const auto *definition=dynamic_cast<const Definition *>(&other);return definition&&stored_kind()==definition->stored_kind()&&stored_arguments()==definition->stored_arguments()&&stored_collation()==definition->stored_collation()&&stored_nullable()==definition->stored_nullable()&&stored_null_intolerant()==definition->stored_null_intolerant()&&binding_detail::same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload)^std::hash<std::string>{}(stored_collation())^(static_cast<size_t>(stored_kind())<<3);}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        if(default_collation(connection)!=stored_collation())throw std::invalid_argument("StringUnary default collation environment changed");
        const auto &selected = provider(kind(), udf_facts(connection), stored_arguments()[0].native_type);
        return restore_fixed_scalar(connection, selected, stored_arguments(), stored_snapshot(),
            !stored_nullable(), stored_null_intolerant());
    }
private:
    const Fields fields_;
    const c::StringUnaryKind &stored_kind() const { return fields_.get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const std::string &stored_collation() const { return fields_.get<4>(); }
    const bool &stored_nullable() const { return fields_.get<5>(); }
    const bool &stored_null_intolerant() const { return fields_.get<6>(); }
    const std::string &stored_name() const { return fields_.get<7>(); }

};
}
template<class Node>
execution::PlanningBorrow<const Node> bind_node(d::Connection &connection,const execution::PlanningBorrow<const Node> &expression){
    auto access = execution::CurrentAccess::get();
    if(!expression || !expression->children_resolved())throw std::invalid_argument("StringUnary requires resolved children");
    const auto check=c::ExpectsInputTypes::check_input_data_types(c::Expression::Children(expression->children().begin(), expression->children().end()),expression->input_types());if(check.is_failure())throw std::invalid_argument(check.message);
    std::vector<c::AnnotatedType> arguments{{expression->child()->data_type(),expression->child()->type_annotations()}};
    auto native = provider(expression->kind(), udf_facts(connection), arguments[0].native_type).bind_slots(connection, arguments);
    return expression->with_native_definition(c::NodeFactory<Definition>::make(access, expression->kind(),arguments,snapshot_native_expression(connection,*native),default_collation(connection),!direct_slots(*native, arguments.size()),native->PropagatesNullValues()));
}
template<class Node>
d::unique_ptr<d::Expression> restore_node(d::Connection &connection,const Node &expression){
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const Definition *>(expression.function().operator->()):nullptr;
    if(!definition)throw std::invalid_argument("StringUnary requires a valid native definition provider");return definition->restore(connection);
}
execution::PlanningBorrow<const c::Length> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Length> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Length &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::BitLength> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::BitLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::BitLength &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::OctetLength> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::OctetLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::OctetLength &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::Ascii> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Ascii> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Ascii &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::Chr> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Chr> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Chr &expression){return restore_node(connection,expression);}
std::optional<NativeScalarSelection> binding_detail::string_unary_selection(const c::NativeScalarFunction &function) {
    if (const auto *node = dynamic_cast<const Definition *>(&function)) return node->selection();
    return {};
}
} // namespace lemo
