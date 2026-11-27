#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/duckdb/semantic.hpp"
#include <core_functions/scalar/generic_functions.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>

namespace lemo {
namespace c = catalyst; namespace d = duckdb;
namespace {
template<class Builtin,class Expression>
std::pair<d::unique_ptr<d::Expression>, c::NativeLeastBinding> prepare(d::Connection &connection, const Expression &expression) {
    const std::string label=Builtin::Name;
    if (expression.children().size() < 2 || !expression.children_resolved())
        throw std::invalid_argument(label+" requires at least two resolved prepared operands");
    const auto type=expression.children()[0]->data_type();
    if(!type.IsComplete() || type.HasAlias() || type.IsNested() ||
            (type.id()==d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty()))
        throw std::invalid_argument(label+" requires a plain complete scalar type");
    for(const auto &child:expression.children())
        if(child->type_annotations() || !child->data_type().EqualsIncludingCollation(type))
            throw std::invalid_argument(label+" requires aligned unannotated native operands");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        if(type.id()==d::LogicalTypeId::VARCHAR && !d::Settings::Get<d::DefaultCollationSetting>(*connection.context).empty())
            throw std::invalid_argument(label+" VARCHAR requires an empty default collation");
        auto fixed = Builtin::GetFunctions();
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier(Builtin::Name)));
        if (!entry.internal || entry.functions.Size() != fixed.Size()) throw std::invalid_argument(label+" native overload family changed");
        for (d::idx_t i = 0; i < fixed.Size(); ++i) {
            const auto &actual = entry.functions.GetFunctionByOffset(i);
            const auto &expected = fixed.GetFunctionByOffset(i);
            if (!(actual->GetCallbacks() == expected->GetCallbacks()) || !(actual->GetProperties() == expected->GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected->GetSignature()))
                throw std::invalid_argument(label+" requires the fixed native builtin before invoking bind callbacks");
        }
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (size_t i = 0; i < expression.children().size(); ++i)
            arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(type, i));
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        result = binder.BindScalarFunction(entry, std::move(arguments), error);
        if (!result) error.Throw();
        const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(result.get());
        if (!function || !result->GetReturnType().EqualsIncludingCollation(type) || function->GetChildren().size() != expression.children().size())
            throw std::invalid_argument(label+" native prepared signature changed");
        for (size_t i = 0; i < function->GetChildren().size(); ++i) {
            const auto *slot = dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[i].get());
            if (!slot || slot->Index() != i || !slot->GetReturnType().EqualsIncludingCollation(type))
                throw std::invalid_argument(label+" requires uncoerced prepared native operands");
        }
    });
    const auto facts = native_expression_properties(*result);
    c::NativeLeastBinding binding{type, facts.consistent, facts.volatile_expression, facts.can_throw};
    return {std::move(result), std::move(binding)};
}
}
execution::PlanningBorrow<const c::Least> bind_native_least(d::Connection &connection, const execution::PlanningBorrow<const c::Least> &expression) {
    if (!expression) throw std::invalid_argument("null Least expression");
    auto prepared = prepare<d::LeastFun>(connection, *expression);
    return expression->with_native_binding(std::move(prepared.second));
}
d::unique_ptr<d::Expression> restore_native_least(d::Connection &connection, const c::Least &expression) {
    if (!expression.binding_matches_input()) throw std::invalid_argument("Least requires valid native binding for current inputs");
    auto prepared = prepare<d::LeastFun>(connection, expression);
    if (!(prepared.second == *expression.native_binding()))
        throw std::invalid_argument("Least native binding environment changed; rebind expression");
    return std::move(prepared.first);
}
execution::PlanningBorrow<const c::Greatest> bind_native_greatest(d::Connection &connection, const execution::PlanningBorrow<const c::Greatest> &expression) {
    if(!expression)throw std::invalid_argument("null Greatest expression");
    auto prepared=prepare<d::GreatestFun>(connection,*expression);
    return expression->with_native_binding(std::move(prepared.second));
}
d::unique_ptr<d::Expression> restore_native_greatest(d::Connection &connection,const c::Greatest &expression) {
    if(!expression.binding_matches_input())throw std::invalid_argument("Greatest requires valid native binding for current inputs");
    auto prepared=prepare<d::GreatestFun>(connection,expression);
    if(!(prepared.second==*expression.native_binding()))
        throw std::invalid_argument("Greatest native binding environment changed; rebind expression");
    return std::move(prepared.first);
}
} // namespace lemo
