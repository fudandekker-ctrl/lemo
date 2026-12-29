#include "udf_context.hpp"
#include "../shared/scalar_calls.hpp"
#include "expression_comparison.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
using ConcatOp = c::NativeConcatKind;
using ConcatFactory = decltype(&d::ConcatFun::GetFunction);
using binding_detail::AdaptedOp;
struct ConcatProvider {
    const char *name;
    ConcatFactory factory;

    constexpr bool valid_for(ConcatOp) const { return name && *name && factory; }
};
template<AdaptedOp Op, class Function>
constexpr ConcatProvider concat_provider() {
    constexpr auto name = binding_detail::adapted_contract(Op).native_name;
    static_assert(std::string_view(name) == Function::Name);
    return {name, Function::GetFunction};
}
// The public operator is binary. Optimizer rewrites can produce an n-ary
// logical node, which is bound as a chain of the same binary operator.
constexpr udf::LogicalUdf<ConcatOp> concat_ops[] = {
    {ConcatOp::Function, "CONCAT", 0, SIZE_MAX},
    {ConcatOp::Operator, "||", 0, SIZE_MAX},
};
constexpr udf::PhysicalUdf<ConcatOp, ConcatProvider> concat_providers[] = {
    {ConcatOp::Function, concat_provider<AdaptedOp::Concat, d::ConcatFun>()},
    {ConcatOp::Operator, concat_provider<AdaptedOp::ConcatOperator, d::ConcatOperatorFun>()},
};
static_assert(udf::complete(concat_ops, concat_providers));
const ConcatProvider &select_concat(ConcatOp kind, size_t arity, udf::Facts facts) {
    return udf::select(udf::lookup(concat_ops, kind), arity, facts, concat_providers);
}
d::unique_ptr<d::Expression> bind_template(d::Connection &connection, ConcatOp kind,
        const std::vector<c::AnnotatedType> &arguments, ConcatFactory factory) {
    if(arguments.empty())return d::make_uniq<d::BoundConstantExpression>(d::Value(""));
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&]{
        d::FunctionBinder binder(*connection.context);
        if(kind==c::NativeConcatKind::Function){
            d::vector<d::unique_ptr<d::Expression>> slots;for(size_t i=0;i<arguments.size();++i)slots.push_back(d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type,i));
            result=binder.BindScalarFunction(factory(),std::move(slots));
        }else{
            result=d::make_uniq<d::BoundReferenceExpression>(arguments[0].native_type,0);
            for(size_t i=1;i<arguments.size();++i){d::vector<d::unique_ptr<d::Expression>> pair;pair.push_back(std::move(result));pair.push_back(d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type,i));result=binder.BindScalarFunction(factory(),std::move(pair),true);}
        }
    });return result;
}
d::LogicalType resolve_type(d::Connection &connection, ConcatOp kind,
        const std::vector<c::AnnotatedType> &arguments, ConcatFactory factory) {
    d::LogicalType result=d::LogicalType::VARCHAR;
    if(arguments.empty())return result;
    connection.context->RunFunctionInTransaction([&]{
        const auto prototype = factory();
        d::BoundScalarFunction bound(prototype);
        bound.GetArguments().resize(kind==c::NativeConcatKind::Operator?2:arguments.size(),d::LogicalType::ANY);
        d::vector<d::unique_ptr<d::Expression>> slots;for(size_t i=0;i<arguments.size();++i)slots.push_back(d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type,i));
        d::vector<d::Identifier> names(arguments.size());d::ResolveScalarFunctionTypesInput input(*connection.context,bound,slots,names);
        // Only the engine's type callback runs here. In particular, no unused
        // intermediate cast bind callback is invoked for n-ary operator LP.
        prototype.GetResolveTypesCallback()(input);result=bound.GetReturnType();
    });return result;
}
bool plain_tree(const d::Expression &expression, const d::ScalarFunction &expected,
        const std::vector<c::AnnotatedType> &arguments) {
    if(const auto *reference=dynamic_cast<const d::BoundReferenceExpression *>(&expression))return reference->Index()<arguments.size()&&reference->GetReturnType().EqualsIncludingCollation(arguments[reference->Index()].native_type);
    if(arguments.empty())return dynamic_cast<const d::BoundConstantExpression *>(&expression)!=nullptr;
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(&expression);if(!function)return false;
    if(!(function->Function().GetCallbacks()==expected.GetCallbacks())||!(function->Function().GetProperties()==expected.GetProperties()))return false;
    for(const auto &child:function->GetChildren())if(!plain_tree(*child,expected,arguments))return false;
    return true;
}
c::TypeAnnotationsPtr result_annotations(const d::LogicalType &result,const std::vector<c::AnnotatedType> &arguments){
    if(arguments.empty())return {};
    std::vector<c::AnnotatedType> normalized;
    for(const auto &argument:arguments){
        if(argument.native_type.EqualsIncludingCollation(result))normalized.push_back(argument);
        else if(argument.native_type.id()==d::LogicalTypeId::ARRAY&&result.id()==d::LogicalTypeId::LIST&&d::ArrayType::GetChildType(argument.native_type).EqualsIncludingCollation(d::ListType::GetChildType(result))){
            const auto &annotations=argument.annotations;normalized.emplace_back(result,c::TypeAnnotations::collection(result,annotations?annotations->contains_null().value_or(true):true,annotations?annotations->children().at(0):c::TypeAnnotationsPtr{}));
        }else return {};
    }
    return c::merge_common_type_annotations(result,normalized);
}
class Definition final:public c::NativeConcatDefinition{
    using Fields = c::PlanningFields<c::NativeConcatKind, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::NativeConcatKind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot, bool plain) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(arguments));
        auto value_2 = c::qualify_native(c::AnnotatedType{snapshot.properties.type, result_annotations(snapshot.properties.type, value_1.get())});
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = plain;
        auto value_5 = std::string(select_concat(kind, value_1.get().size(), {value_3.get().sql_dialect}).name);
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5)))};
    }
public:
    NativeScalarSelection selection() const {
        const auto &op = udf::lookup(concat_ops, kind());
        const auto &provider = select_concat(kind(), stored_arguments().size(), {stored_snapshot().sql_dialect});
        return {op.name, std::string("main.") + provider.name, NativeScalarKernel::Template};
    }
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeConcatDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeConcatDefinition::Trace(v); fields_.Trace(v); }
    c::NativeConcatKind kind()const override{return stored_kind();}
    std::vector<c::AnnotatedType> input_types()const override{return stored_arguments();}
    const c::AnnotatedType &result_type()const override{return stored_result();}
    const std::string &debug_name()const override{return stored_name();}
    bool result_nullable()const override{return stored_kind()==c::NativeConcatKind::Operator;}
    bool propagates_any_null()const override{return stored_kind()==c::NativeConcatKind::Operator;}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}
    bool throwable()const override{return stored_snapshot().properties.can_throw;}
    bool plain()const{return stored_plain();}
    const std::vector<c::AnnotatedType> &arguments()const{return stored_arguments();}
    bool equals(const c::NativeScalarFunction &other)const override{const auto *node=dynamic_cast<const Definition *>(&other);return node&&stored_kind()==node->stored_kind()&&stored_arguments()==node->stored_arguments()&&stored_result()==node->stored_result()&&stored_plain()==node->stored_plain()&&binding_detail::same_snapshot(stored_snapshot(),node->stored_snapshot());}
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload)^static_cast<size_t>(stored_kind());}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        const auto factory = select_concat(stored_kind(), stored_arguments().size(), binding_detail::udf_facts(connection)).factory;
        auto current = bind_template(connection, stored_kind(), stored_arguments(), factory);
        const auto expected = factory();
        if (plain_tree(*current, expected, stored_arguments()) != stored_plain() ||
                !binding_detail::same_snapshot(snapshot_native_expression(connection, *current), stored_snapshot()))
            throw std::invalid_argument("Native Concat binding environment changed; rebind the expression");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (stored_plain() && !plain_tree(*restored, expected, stored_arguments()))
            throw std::invalid_argument("Native Concat restored kernel differs from fixed builtin");
        return restored;
    }
private:
    const Fields fields_;
    const c::NativeConcatKind &stored_kind() const { return fields_.get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const bool &stored_plain() const { return fields_.get<4>(); }
    const std::string &stored_name() const { return fields_.get<5>(); }

};
const Definition *definition(const c::Concat &expression){return expression.binding_matches_input()?dynamic_cast<const Definition *>(expression.function().operator->()):nullptr;}
bool homogeneous_result(const Definition &value){for(const auto &argument:value.arguments())if(!argument.native_type.EqualsIncludingCollation(value.result_type().native_type))return false;return true;}
}
execution::PlanningBorrow<const c::Concat> bind_native_concat(d::Connection &connection,c::Expression::Children children,c::NativeConcatKind kind){
    auto access = execution::CurrentAccess::get();
    if(kind!=c::NativeConcatKind::Operator&&kind!=c::NativeConcatKind::Function)throw std::invalid_argument("invalid native Concat kind");
    std::vector<c::AnnotatedType> arguments;
    for(const auto &child:children){
        if(!child||!child->resolved())throw std::invalid_argument("Concat binding requires resolved inputs");
        const auto type=child->data_type();const auto id=type.id();
        if(id!=d::LogicalTypeId::VARCHAR&&id!=d::LogicalTypeId::BLOB&&id!=d::LogicalTypeId::LIST&&id!=d::LogicalTypeId::ARRAY)throw std::invalid_argument("Concat requires prepared string, binary or array inputs");
        arguments.emplace_back(type,child->type_annotations());
    }
    const auto factory = select_concat(kind, arguments.size(), binding_detail::udf_facts(connection)).factory;
    if(!arguments.empty()){
        // Ask the engine for its common argument domain; publish required casts
        // in LP rather than hiding coercion inside the frozen function template.
        const auto target = resolve_type(connection, kind, arguments, factory);
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
        for(size_t i=0;i<children.size();++i)if(!arguments[i].native_type.EqualsIncludingCollation(target)){
            const auto &source=arguments[i].native_type;
            // DuckDB elides a cast between otherwise equal VARCHAR types.
            // Keep the original slot and let the function binder handle collation.
            if (source.id() == d::LogicalTypeId::VARCHAR && source == target) continue;
            c::TypeAnnotationsPtr annotations;
            if(source.id()==d::LogicalTypeId::ARRAY&&target.id()==d::LogicalTypeId::LIST&&d::ArrayType::GetChildType(source).EqualsIncludingCollation(d::ListType::GetChildType(target))){
                bool original=false;connection.context->RunFunctionInTransaction([&]{original=!d::CastFunctionSet::Get(*connection.context).CanOverrideDefaultCast(source,target);});
                if(original)annotations=result_annotations(target,{arguments[i]});
            }
            children[i]=compiler.bind_cast(c::NodeFactory<c::Cast>::make(access, children[i],target,c::CastMode::Native,std::nullopt,annotations));
        }
        arguments.clear();for(const auto &child:children)arguments.emplace_back(child->data_type(),child->type_annotations());
    }
    auto native = bind_template(connection, kind, arguments, factory);
    auto value = c::NodeFactory<Definition>::make(access, kind, arguments, snapshot_native_expression(connection, *native),
        plain_tree(*native, factory(), arguments));
    return c::NodeFactory<c::Concat>::make(access, std::move(children),std::move(value));
}
d::unique_ptr<d::Expression> restore_native_concat(d::Connection &connection,const c::Concat &expression){const auto *value=definition(expression);if(!value)throw std::invalid_argument("Concat requires a valid native definition provider");return value->restore(connection);}
bool can_flatten_native_concat(const c::Concat &outer,const c::Concat &inner){
    const auto *a=definition(outer),*b=definition(inner);
    return a&&b&&a->plain()&&b->plain()&&a->kind()==b->kind()&&homogeneous_result(*a)&&homogeneous_result(*b)&&a->result_type().native_type.EqualsIncludingCollation(b->result_type().native_type);
}
bool can_distribute_native_concat_cast(d::Connection &connection,const c::Concat &outer,const c::Cast &cast,const c::Concat &inner){
    const auto *a=definition(outer),*b=definition(inner);
    if(!a||!b||!a->plain()||!b->plain()||a->kind()!=b->kind()||!homogeneous_result(*a)||!homogeneous_result(*b)||!cast.binding_matches_input())return false;
    const auto source=inner.data_type(),target=cast.data_type();
    if(target.id()!=d::LogicalTypeId::VARCHAR||source.HasAlias()||target.HasAlias()||!target.EqualsIncludingCollation(outer.data_type()))return false;
    if(source.id()==d::LogicalTypeId::VARCHAR)return cast.native_binding()->identity;
    if(source.id()!=d::LogicalTypeId::BLOB||a->kind()!=c::NativeConcatKind::Operator)return false;
    bool builtin=false;connection.context->RunFunctionInTransaction([&]{builtin=!d::CastFunctionSet::Get(*connection.context).CanOverrideDefaultCast(source,target);});return builtin;
}
std::optional<NativeScalarSelection> binding_detail::concat_selection(const c::NativeScalarFunction &function) {
    if (const auto *node = dynamic_cast<const Definition *>(&function)) return node->selection();
    return {};
}
} // namespace lemo
