#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include "mapped_scalar.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <core_functions/scalar/string_functions.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
using namespace binding_detail;
using P = ScalarParameter;
using R = ScalarResult;
std::string default_collation(d::Connection &connection){
    std::string result;connection.context->RunFunctionInTransaction([&]{result=d::Settings::Get<d::DefaultCollationSetting>(*connection.context);});return result;
}
constexpr udf::LogicalUdf<c::StringPredicateKind> predicate_logical[] = {
    {c::StringPredicateKind::Contains, "CONTAINS", 2, 2},
    {c::StringPredicateKind::StartsWith, "STARTS_WITH", 2, 2},
    {c::StringPredicateKind::EndsWith, "ENDS_WITH", 2, 2},
};
using Kind = c::StringPredicateKind;
constexpr ScalarSignature predicate_signature{{P::PlainText, P::PlainText}, R::PlainBoolean};
constexpr udf::PhysicalUdf<Kind, FixedScalar> predicate_physical[] = {
    {Kind::Contains, {"contains", {d::ContainsFun::GetFunctions, predicate_signature, strict_infallible}}},
    {Kind::StartsWith, {"starts_with", {single_function_family<d::StartsWithOperatorFun::GetFunction>,
        predicate_signature, strict_infallible}}},
    {Kind::EndsWith, {"ends_with", {single_function_family<d::SuffixFun::GetFunction>, predicate_signature, strict_infallible}}},
};
static_assert(udf::complete(predicate_logical, predicate_physical));

const FixedScalar &provider(Kind kind, udf::Dialect dialect) {
    return udf::select(udf::lookup(predicate_logical, kind), 2, {dialect}, predicate_physical);
}
class Definition final:public c::NativeStringPredicateDefinition{
    using Fields = c::PlanningFields<c::StringPredicateKind, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::StringPredicateKind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot, std::string collation, bool nullable, bool null_intolerant) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(arguments));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = std::move(collation);
        auto value_5 = nullable;
        auto value_6 = null_intolerant;
        auto value_7 = std::string(provider(kind, value_3.get().sql_dialect).name);
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6), std::move(value_7)))};
    }
public:
    NativeScalarSelection selection() const {
        return provider(kind(), stored_snapshot().sql_dialect).selection(udf::lookup(predicate_logical, kind()).name);
    }
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeStringPredicateDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeStringPredicateDefinition::Trace(v); fields_.Trace(v); }
    c::StringPredicateKind kind()const override{return stored_kind();}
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
        if(default_collation(connection)!=stored_collation())throw std::invalid_argument("StringPredicate default collation environment changed");
        const auto &selected = provider(kind(), udf_dialect(connection));
        return restore_fixed_scalar(connection, selected, stored_arguments(), stored_snapshot(),
            !stored_nullable(), stored_null_intolerant());
    }
private:
    const Fields fields_;
    const c::StringPredicateKind &stored_kind() const { return fields_.get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const std::string &stored_collation() const { return fields_.get<4>(); }
    const bool &stored_nullable() const { return fields_.get<5>(); }
    const bool &stored_null_intolerant() const { return fields_.get<6>(); }
    const std::string &stored_name() const { return fields_.get<7>(); }

};
}
execution::PlanningBorrow<const c::StringPredicate> bind_native_string_predicate(d::Connection &connection,const execution::PlanningBorrow<const c::StringPredicate> &expression){
    auto access = execution::CurrentAccess::get();
    if(!expression || !expression->children_resolved())throw std::invalid_argument("StringPredicate requires resolved children");
    const auto types=c::ExpectsInputTypes::check_input_data_types(c::Expression::Children(expression->children().begin(), expression->children().end()),expression->input_types());if(types.is_failure())throw std::invalid_argument(types.message);
    std::vector<c::AnnotatedType> arguments;for(const auto &child:expression->children())arguments.push_back({child->data_type(),child->type_annotations()});
    auto native = provider(expression->kind(), udf_dialect(connection)).bind_slots(connection, arguments);
    return expression->with_native_definition(c::NodeFactory<Definition>::make(access, expression->kind(),arguments,snapshot_native_expression(connection,*native),default_collation(connection),!direct_slots(*native, arguments.size()),native->PropagatesNullValues()));
}
d::unique_ptr<d::Expression> restore_native_string_predicate(d::Connection &connection,const c::StringPredicate &expression){
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const Definition *>(expression.function().operator->()):nullptr;if(!definition)throw std::invalid_argument("StringPredicate requires a valid native definition provider");return definition->restore(connection);
}
std::optional<NativeScalarSelection> binding_detail::string_predicate_selection(const c::NativeScalarFunction &function) {
    if (const auto *node = dynamic_cast<const Definition *>(&function)) return node->selection();
    return {};
}
} // namespace lemo
