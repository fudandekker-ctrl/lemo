#include "udf_context.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "mapped_scalar.hpp"
#include "../shared/mapped_text.hpp"
#include "expression_comparison.hpp"
#include "numeric_resolution.hpp"
#include <variant>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <core_functions/scalar/date_functions.hpp>
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <core_functions/scalar/blob_functions.hpp>
#include <core_functions/scalar/math_functions.hpp>
#include <core_functions/scalar/string_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
void qualify_native_scalar_udf(const catalyst::NativeScalarUDF &udf) {
    const auto function = udf.scalar_function();
    if (!function) throw std::invalid_argument("scalar Eval requires its actual native function definition");
    if (!(function->result_type() == udf.result_type()) || function->deterministic() != udf.udf_deterministic())
        throw std::invalid_argument("scalar Eval native result type or determinism differs from its declared UDF");
    const auto arguments = function->input_types();
    const auto children = udf.children();
    if (arguments.size() != children.size()) throw std::invalid_argument("scalar Eval native argument arity differs");
    auto access = execution::CurrentAccess::get();
    for (size_t i = 0; i < children.size(); ++i) {
        if (access.cast<const catalyst::NamedArgumentExpression>(children[i]))
            throw std::invalid_argument("scalar Eval named arguments require a qualified native parameter mapping");
        if (!children[i]->resolved() || !(arguments[i] == catalyst::AnnotatedType(children[i]->data_type(), children[i]->type_annotations())))
            throw std::invalid_argument("scalar Eval native argument type requires rebinding");
    }
}
namespace {
using binding_detail::ScalarArgumentMap;
using binding_detail::ScalarInputs;

using binding_detail::MappedScalar;
using binding_detail::ScalarBindData;
using binding_detail::single_function_family;
using binding_detail::strict_fallible;
using binding_detail::strict_infallible;
} // namespace

namespace binding_detail {
duckdb::unique_ptr<duckdb::Expression> MappedScalar::bind(duckdb::Connection &connection, const char *name,
        ScalarInputs inputs, const char *exact_template) const {
    auto physical = arguments.apply(std::move(inputs));
    duckdb::unique_ptr<duckdb::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName("system", "main", duckdb::Identifier(name)));
        if (require_empty_collation &&
                !duckdb::Settings::Get<duckdb::DefaultCollationSetting>(*connection.context).empty())
            throw std::invalid_argument(std::string(name) + " callable requires an empty default collation");
        const auto expected = family();
        if (!entry.internal) throw std::invalid_argument("mapped scalar requires a system builtin");
        duckdb::FunctionBinder binder(*connection.context);
        duckdb::ErrorData error;
        const auto check = [&](size_t actual_index, size_t fixed_index) {
            const auto &actual = entry.functions.GetFunctionByOffset(actual_index);
            const auto &fixed = expected.GetFunctionByOffset(fixed_index);
            if (!(actual->GetCallbacks() == fixed->GetCallbacks()) ||
                    !(actual->GetProperties() == fixed->GetProperties()) ||
                    !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("mapped scalar requires the fixed native builtin");
        };
        if (family_check == ScalarFamilyCheck::SelectedOverload) {
            // ICU extends last_day with TIMESTAMPTZ. Authenticate the exact
            // overload before invoking any catalog bind callback.
            const auto actual = binder.BindFunction(entry.name, entry.functions, physical, {}, error);
            if (!actual.IsValid()) error.Throw();
            const auto fixed = binder.BindFunction(entry.name, expected, physical, {}, error);
            if (!fixed.IsValid()) error.Throw();
            check(actual.GetIndex(), fixed.GetIndex());
        } else {
            if (entry.functions.Size() != expected.functions.size())
                throw std::invalid_argument("mapped scalar builtin family changed");
            for (size_t i = 0; i < expected.functions.size(); ++i) check(i, i);
        }
        if (exact_template) {
            // These are already adapted slots (plus fixed non-NULL literals).
            // Ask DuckDB which catalog overload owns them, and invoke that
            // exact overload only if no additional implicit cast is needed.
            const auto choice = binder.BindFunction(entry.name, entry.functions, physical, {}, error);
            if (!choice.IsValid()) {
                std::string reason = std::string(exact_template) + " no compatible physical UDF";
                for (const auto &fn : expected.functions) {
                    const auto &signature = fn->GetSignature();
                    if (signature.GetPositionalParameterCount() != physical.size()) continue;
                    reason += " (";
                    for (size_t i = 0; i < physical.size(); ++i) {
                        if (i) reason += ", ";
                        reason += "plain " + signature.GetParameter(i).GetType().ToString();
                    }
                    reason += ")";
                }
                throw std::invalid_argument(reason + ": " + error.Message());
            }
            const auto &function = entry.functions.GetFunctionByOffset(choice.GetIndex());
            const auto &signature = function->GetSignature();
            const auto positional = signature.GetPositionalParameterCount();
            const auto tail = signature.GetArgs();
            if (physical.size() < positional || (physical.size() > positional && !tail))
                throw std::invalid_argument("mapped scalar template arity changed");
            for (size_t i = 0; i < physical.size(); ++i) {
                const auto &parameter = i < positional ? signature.GetParameter(i) : *tail;
                const auto &type = parameter.GetType();
                // CONCAT_WS is the only admitted variadic callback. It has
                // already converted the scalar values to text at ingress.
                const auto target = type.id() == duckdb::LogicalTypeId::ANY && tail ?
                    duckdb::LogicalType(duckdb::LogicalType::VARCHAR) : type;
                if (!physical[i]->GetReturnType().EqualsIncludingCollation(target))
                    throw std::invalid_argument(std::string(exact_template) +
                        " no compatible physical UDF: expected plain " + target.ToString());
            }
            result = binder.BindScalarFunction(function, std::move(physical));
            return;
        }
        result = binder.BindScalarFunction(entry, std::move(physical), error);
        if (!result) error.Throw();
    });
    return result;
}

void MappedScalar::qualify(const duckdb::Expression &expression, size_t arity, bool is_template,
        const std::vector<catalyst::AnnotatedType> *prepared) const {
    const auto count = arguments.physical_arity(arity);
    const auto expected = family();
    if (!count) throw std::invalid_argument("mapped scalar has no physical input");
    // Actual arguments can trigger DuckDB's strict NULL folding. The
    // placeholder template must always retain its authenticated slots.
    const auto *constant = dynamic_cast<const duckdb::BoundConstantExpression *>(&expression);
    if (!is_template && behavior.propagates_nulls() && constant && constant->GetValue().IsNull()) return;
    const auto *function = dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    if (!function || function->GetChildren().size() != count ||
            bool(function->BindInfo()) != (bind_data == ScalarBindData::CompareNative))
        throw std::invalid_argument("mapped scalar root changed");
    behavior.qualify(*function);
    if (is_template && !prepared && !arguments.matches(function->GetChildren(), arity))
        throw std::invalid_argument("mapped scalar input slot or literal changed");
    const auto &actual = function->Function();
    const auto &overload = actual.GetDefinition()->GetSignature();
    const auto positional = overload.GetPositionalParameterCount();
    const auto tail = overload.GetArgs();
    if ((!tail && positional != count) || (tail && count < positional) ||
            !(prepared ? expression.GetReturnType() == overload.GetReturnType() :
              expression.GetReturnType().EqualsIncludingCollation(overload.GetReturnType())))
        throw std::invalid_argument("mapped scalar overload shape or result changed");
    for (size_t i = 0; i < count; ++i) {
        const auto &parameter = i < positional ? overload.GetParameter(i) : *tail;
        const auto &type = parameter.GetType();
        const auto &child_type = function->GetChildren()[i]->GetReturnType();
        // Variadic ANY is resolved by the native CONCAT_WS callback. The
        // adapter admits only its scalar path, never a LIST of strings.
        if (type.id() == duckdb::LogicalTypeId::ANY) {
            if (!tail || !child_type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
                throw std::invalid_argument("mapped variadic scalar input type changed");
        } else if (!(prepared ? child_type == type : child_type.EqualsIncludingCollation(type))) {
            throw std::invalid_argument("mapped scalar input type changed");
        }
        if (prepared) {
            // Collation and cast wrappers are native. Each must still
            // consume exactly its own original reference, once.
            size_t references = 0;
            duckdb::ExpressionIterator::VisitExpression<duckdb::BoundReferenceExpression>(
                *function->GetChildren()[i], [&](const duckdb::BoundReferenceExpression &ref) {
                    if (ref.Index() != i || !ref.GetReturnType().EqualsIncludingCollation(prepared->at(i).native_type))
                        throw std::invalid_argument("prepared scalar input reference changed");
                    ++references;
                });
            if (references != 1) throw std::invalid_argument("prepared scalar input multiplicity changed");
        }
    }
    for (size_t i = 0; i < expected.functions.size(); ++i) {
        const auto &fixed = expected.GetFunctionByOffset(i);
        if (overload.IsSameOverload(fixed->GetSignature()) &&
                actual.GetCallbacks() == fixed->GetCallbacks() &&
                actual.GetProperties() == fixed->GetProperties()) return;
    }
    throw std::invalid_argument("mapped scalar differs from the fixed native overload");
}

duckdb::unique_ptr<duckdb::Expression> FixedScalar::bind_slots(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &types) const {
    ScalarInputs slots;
    for (size_t i = 0; i < types.size(); ++i)
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(types[i].native_type, i));
    auto result = mapped.bind(connection, name, std::move(slots));
    mapped.qualify(*result, types.size(), true, &types);
    return result;
}

bool direct_slots(const duckdb::Expression &expression, size_t arity) {
    const auto *function = dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    if (!function || function->GetChildren().size() != arity) return false;
    for (size_t i = 0; i < arity; ++i) {
        const auto *ref = dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        if (!ref || ref->Index() != i) return false;
    }
    return true;
}

duckdb::unique_ptr<duckdb::Expression> restore_fixed_scalar(duckdb::Connection &connection,
        const FixedScalar &provider, const std::vector<catalyst::AnnotatedType> &types,
        const NativeExpressionSnapshot &snapshot, bool direct, bool propagates_nulls) {
    auto current = provider.bind_slots(connection, types);
    if (direct_slots(*current, types.size()) != direct || current->PropagatesNullValues() != propagates_nulls ||
            !same_snapshot(snapshot, snapshot_native_expression(connection, *current)))
        throw std::invalid_argument(std::string(provider.name) + " native binding environment changed");
    auto restored = restore_native_expression(connection, snapshot);
    provider.mapped.qualify(*restored, types.size(), true, &types);
    if (!same_string_kernels(*current, *restored))
        throw std::invalid_argument(std::string(provider.name) + " native kernel changed");
    return restored;
}
} // namespace binding_detail

namespace {
enum class ExtractOp { DatePart };
constexpr udf::LogicalUdf<ExtractOp> extract_ops[] = {{ExtractOp::DatePart, "DATE_EXTRACT", 2, 2}};
constexpr udf::PhysicalUdf<ExtractOp, const char *> extract_providers[] = {{ExtractOp::DatePart, "date_part"}};
static_assert(udf::complete(extract_ops, extract_providers));
duckdb::unique_ptr<duckdb::Expression> bind_extract_arguments(duckdb::Connection &connection,
        const duckdb::Value &field,duckdb::unique_ptr<duckdb::Expression> source) {
    if(field.type().HasAlias() || field.type().HasExtensionInfo() || !field.type().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) || !source ||
            (source->GetReturnType()!=duckdb::LogicalType::DATE && source->GetReturnType()!=duckdb::LogicalType::TIMESTAMP &&
                source->GetReturnType()!=duckdb::LogicalType::TIME && source->GetReturnType()!=duckdb::LogicalType::INTERVAL) || source->GetReturnType().HasAlias() || source->GetReturnType().HasExtensionInfo())
        throw std::invalid_argument("Extract binding requires VARCHAR field and plain DATE, TIMESTAMP, TIME or INTERVAL source");
    const auto native = udf::select(extract_ops[0], 2, binding_detail::udf_facts(connection), extract_providers);
    duckdb::unique_ptr<duckdb::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier(native)));
        const auto fixed=duckdb::DatePartFun::GetFunctions();
        if(!entry.internal)throw std::invalid_argument("Extract builtin family changed");
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> args;
        args.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(field));args.push_back(std::move(source));
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        const auto selected=binder.BindFunction(entry.name,entry.functions,args,{},error);
        if(!selected.IsValid())error.Throw();
        const auto expected=binder.BindFunction(entry.name,fixed,args,{},error);
        if(!expected.IsValid())error.Throw();
        const auto &a=entry.functions.GetFunctionByOffset(selected.GetIndex());
        const auto &b=fixed.GetFunctionByOffset(expected.GetIndex());
        if(!(a->GetCallbacks()==b->GetCallbacks()) || !(a->GetProperties()==b->GetProperties()) ||
                !a->GetSignature().IsSameOverload(b->GetSignature()))
            throw std::invalid_argument("Extract requires the fixed native DatePart builtin");
        result=binder.BindScalarFunction(entry,std::move(args),error);if(!result)error.Throw();
    });return result;
}
duckdb::unique_ptr<duckdb::Expression> extract_template(duckdb::Connection &connection,const std::string &field,const duckdb::LogicalType &source_type) {
    auto result=bind_extract_arguments(connection,duckdb::Value(field),
        duckdb::make_uniq<duckdb::BoundReferenceExpression>(source_type,0));
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    if(!function || function->BindInfo() || function->GetChildren().size()!=1 ||
            (result->GetReturnType()!=duckdb::LogicalType::BIGINT && result->GetReturnType()!=duckdb::LogicalType::DOUBLE))
        throw std::invalid_argument("Extract fixed field did not bind its native unary kernel");
    const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[0].get());
    if(!slot || slot->Index()!=0 || !slot->GetReturnType().EqualsIncludingCollation(source_type))
        throw std::invalid_argument("Extract native unary slot changed");
    return result;
}
duckdb::unique_ptr<duckdb::Expression> bind_trunc_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> args) {
    duckdb::unique_ptr<duckdb::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("trunc")));
        const auto fixed=duckdb::TruncFun::GetFunctions();
        if(!entry.internal)throw std::invalid_argument("TRUNC builtin family changed");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        const auto selected=binder.BindFunction(entry.name,entry.functions,args,{},error);if(!selected.IsValid())error.Throw();
        const auto expected=binder.BindFunction(entry.name,fixed,args,{},error);if(!expected.IsValid())error.Throw();
        const auto &a=entry.functions.GetFunctionByOffset(selected.GetIndex());const auto &b=fixed.GetFunctionByOffset(expected.GetIndex());
        if(!(a->GetCallbacks()==b->GetCallbacks()) || !(a->GetProperties()==b->GetProperties()) ||
                !a->GetSignature().IsSameOverload(b->GetSignature()))
            throw std::invalid_argument("TRUNC requires its fixed native builtin");
        result=binder.BindScalarFunction(entry,std::move(args),error);if(!result)error.Throw();
    });return result;
}
enum class TruncOp { Trunc };
constexpr udf::LogicalUdf<TruncOp> trunc_ops[] = {
    {TruncOp::Trunc, "TRUNC", 1, 2, udf::domains(udf::Domain::Standard, udf::Domain::RuntimePrecision,
        udf::Domain::FrozenPrecision)},
};
constexpr udf::PhysicalUdf<TruncOp, NativeScalarKernel> trunc_providers[] = {
    {TruncOp::Trunc, NativeScalarKernel::Template},
    {TruncOp::Trunc, NativeScalarKernel::RuntimePrecision, {udf::Domain::RuntimePrecision}},
    {TruncOp::Trunc, NativeScalarKernel::FrozenPrecision, {udf::Domain::FrozenPrecision}},
};
static_assert(udf::complete(trunc_ops, trunc_providers));
NativeScalarKernel trunc_kernel(udf::Facts facts, size_t arity, bool frozen) {
    const auto domain = frozen ? udf::Domain::FrozenPrecision :
        arity == 2 ? udf::Domain::RuntimePrecision : udf::Domain::Standard;
    facts.domain = domain;
    return udf::select(trunc_ops[0], arity, facts, trunc_providers);
}
duckdb::unique_ptr<duckdb::Expression> trunc_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &types,const duckdb::Value *precision) {
    if(types.empty() || types.size()>2 || !types[0].native_type.IsNumeric() ||
            (types.size()==2 && types[1].native_type!=duckdb::LogicalType::INTEGER))
        throw std::invalid_argument("TRUNC requires numeric input and optional INTEGER precision");
    const auto kernel = trunc_kernel(binding_detail::udf_facts(connection), types.size(), precision != nullptr);
    if(types.size()==2 && types[0].native_type.id()==duckdb::LogicalTypeId::DECIMAL && kernel != NativeScalarKernel::FrozenPrecision)
        throw std::invalid_argument("TRUNC DECIMAL requires frozen precision");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> args;
    for(size_t i=0;i<types.size();++i) {
        const auto &type=types[i].native_type;
        if(types[i].annotations || !type.IsComplete() || type.HasAlias() || type.HasExtensionInfo())
            throw std::invalid_argument("TRUNC requires plain complete input types");
        if(i==1 && kernel == NativeScalarKernel::FrozenPrecision)args.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(*precision));
        else args.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    return bind_trunc_arguments(connection,std::move(args));
}
bool round_value_type(const duckdb::LogicalType &type) {
    using Id=duckdb::LogicalTypeId;
    switch(type.id()) {
    case Id::TINYINT:case Id::SMALLINT:case Id::INTEGER:case Id::BIGINT:case Id::HUGEINT:
    case Id::FLOAT:case Id::DOUBLE:return true;
    default:return false;
    }
}
void qualify_round_template(const duckdb::Expression &expression,const std::vector<catalyst::AnnotatedType> &arguments) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::RoundFun::GetFunctions();bool matched=false;
    if(function)for(size_t i=0;i<expected.functions.size();++i) {
        const auto &fixed=expected.GetFunctionByOffset(i);
        matched|=function->Function().GetCallbacks()==fixed->GetCallbacks() &&
            function->Function().GetProperties()==fixed->GetProperties() &&
            function->Function().GetDefinition()->GetSignature().IsSameOverload(fixed->GetSignature());
    }
    if(!function || !matched || function->BindInfo() || function->GetChildren().size()!=2 ||
            !expression.GetReturnType().EqualsIncludingCollation(arguments[0].native_type))
        throw std::invalid_argument("ROUND callable differs from the fixed primitive builtin");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(arguments[i].native_type))
            throw std::invalid_argument("ROUND callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_round_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("round")));
        const auto expected=duckdb::RoundFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("ROUND callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("ROUND callable requires the fixed native builtin");
        }
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> round_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=2 || !round_value_type(arguments[0].native_type) ||
            !arguments[1].native_type.EqualsIncludingCollation(duckdb::LogicalType::INTEGER))
        throw std::invalid_argument("ROUND callable requires a primitive value and INTEGER precision");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<2;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || !type.IsComplete() || type.HasAlias() || type.HasExtensionInfo())
            throw std::invalid_argument("ROUND callable requires plain complete input types");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_round_arguments(connection,std::move(slots));
    qualify_round_template(*expression,arguments);return expression;
}
duckdb::unique_ptr<duckdb::Expression> codepoint_reverse_template(duckdb::Connection &connection) {
    namespace d = duckdb;
    const auto &text = d::LogicalType::VARCHAR;
    const auto slot = [&] { return d::make_uniq<d::BoundReferenceExpression>(text, 0); };
    const auto constant = [](d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); };
    const auto call = [&](const char *name, auto... children) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        (arguments.push_back(std::move(children)), ...);
        return bind_native_scalar(connection, "main", name, std::move(arguments));
    };
    auto points = call("regexp_extract_all", slot(), constant(d::Value("(?s).")));
    auto reversed = call("list_slice", std::move(points), constant(d::Value::BIGINT(-1)),
        constant(d::Value::BIGINT(1)), constant(d::Value::BIGINT(-1)));
    auto joined = call("list_aggregate", std::move(reversed), constant(d::Value("string_agg")), constant(d::Value("")));
    auto empty = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL, slot(), constant(d::Value("")));
    auto result = d::make_uniq<d::BoundCaseExpression>(std::move(empty), constant(d::Value("")), std::move(joined));
    return result;
}
duckdb::unique_ptr<duckdb::Expression> date_text_normalization_template(duckdb::Connection &connection) {
    namespace d = duckdb;
    const auto &text = d::LogicalType::VARCHAR;
    const auto constant = [](const char *value) { return d::make_uniq<d::BoundConstantExpression>(d::Value(value)); };
    d::vector<d::unique_ptr<d::Expression>> extract;
    extract.push_back(d::make_uniq<d::BoundReferenceExpression>(text, 0));
    // Partial dates must consume the entire input. Only a full date may have a time suffix.
    extract.push_back(constant(R"(^(?s:([+-]?[0-9]{4,7}(?:-[0-9]{1,2}(?:-[0-9]{1,2}|\z)|\z))(?:[ T].*)?)$)"));
    extract.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1)));
    auto prefix = bind_native_scalar(connection, "main", "regexp_extract", std::move(extract));
    const auto append_default = [&](d::unique_ptr<d::Expression> input, const char *pattern, const char *replacement) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(input));
        arguments.push_back(constant(pattern));
        arguments.push_back(constant(replacement));
        return bind_native_scalar(connection, "main", "regexp_replace", std::move(arguments));
    };
    auto signed_year = append_default(std::move(prefix), R"(^\+)", "");
    auto with_month = append_default(std::move(signed_year), "^(-?[0-9]{4,7})$", R"(\1-01)");
    auto with_day = append_default(std::move(with_month), "^(-?[0-9]{4,7}-[0-9]{1,2})$", R"(\1-01)");
    return with_day;
}
duckdb::unique_ptr<duckdb::Expression> spark_date_format_template(duckdb::Connection &connection) {
    namespace d = duckdb;
    const auto slot = [] { return d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE, 0); };
    const auto constant = [](d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); };
    const auto call = [&](const char *name, auto... children) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        (arguments.push_back(std::move(children)), ...);
        return bind_native_scalar(connection, "main", name, std::move(arguments));
    };
    auto year = call("year", slot());
    auto negative = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
        year->Copy(), constant(d::Value::BIGINT(0)));
    auto extended = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        year->Copy(), constant(d::Value::BIGINT(9999)));
    auto positive_format = d::make_uniq<d::BoundCaseExpression>(std::move(extended),
        constant(d::Value("+%04d-%s")), constant(d::Value("%04d-%s")));
    auto format = d::make_uniq<d::BoundCaseExpression>(std::move(negative),
        constant(d::Value("-%04d-%s")), std::move(positive_format));
    auto month_day = call("strftime", slot(), constant(d::Value("%m-%d")));
    auto result = call("printf", std::move(format), call("abs", std::move(year)), std::move(month_day));
    return result;
}

using binding_detail::ScalarId;
using Id = ScalarId;
using K = NativeScalarKernel;
using Domain = udf::Domain;
using TemplateBinder = decltype(&round_template);
using ExpressionBinder = decltype(&codepoint_reverse_template);
struct ScalarProvider {
    const char *name;
    std::variant<TemplateBinder, catalyst::BinaryArithmeticKind, LambdaIndexAdapter, ExpressionBinder, MappedScalar> binder;
    K kernel = K::Template;
    constexpr bool valid_for(Id) const {
        if (!name || !*name) return false;
        if (const auto *mapped = std::get_if<MappedScalar>(&binder))
            return mapped->family && mapped->behavior.valid();
        if (kernel == K::Catalog) return false;
        if (auto fn = std::get_if<TemplateBinder>(&binder)) return *fn != nullptr;
        if (auto fn = std::get_if<ExpressionBinder>(&binder)) return *fn != nullptr;
        return true;
    }
};
constexpr udf::LogicalUdf<Id> text_logical(Id id, const char *display) {
    const auto &call = binding_detail::text_call(id);
    const auto inputs = call.default_argument() == binding_detail::TextDefault::TrimSet
        ? udf::domains(Domain::Standard, Domain::ExplicitTrimSet) : udf::domains(Domain::Standard);
    return {id, display, call.logical_min_args(), call.logical_max_args(), inputs};
}

constexpr udf::PhysicalUdf<Id, ScalarProvider> text_provider(Id id, MappedScalar mapped,
        udf::Conditions when = {}, K kernel = K::Template) {
    return {id, {binding_detail::text_call(id).contract.native_name, mapped, kernel}, when};
}

constexpr udf::LogicalUdf<Id> logical_udfs[] = {
    {Id::Like, "LIKE", 3, 3},
    text_logical(Id::Substring, "Substring"),
    {Id::Round, "ROUND", 2, 2},
    text_logical(Id::Repeat, "REPEAT"),
    text_logical(Id::Instr, "INSTR"),
    text_logical(Id::Replace, "REPLACE"),
    text_logical(Id::Trim, "TRIM"),
    text_logical(Id::Ltrim, "LTRIM"),
    text_logical(Id::Rtrim, "RTRIM"),
    text_logical(Id::Lpad, "LPAD"),
    text_logical(Id::Rpad, "RPAD"),
    text_logical(Id::Left, "LEFT"),
    text_logical(Id::Right, "RIGHT"),
    text_logical(Id::Reverse, "REVERSE"),
    text_logical(Id::ConcatWs, "CONCAT_WS"),
    {Id::Remainder, "REMAINDER", 2, 2},
    {Id::Divide, "DIVIDE", 2, 2},
    {Id::IntegralDivide, "INTEGRAL_DIVIDE", 2, 2},
    {Id::LambdaIndex, "LAMBDA_INDEX", 1, 1, udf::domains(Domain::Int64, Domain::ZeroBasedIndex)},
    {Id::EncodeUtf8, "ENCODE_UTF8", 1, 1},
    {Id::DecodeUtf8, "DECODE_UTF8", 1, 1},
    {Id::Hex, "HEX", 1, 1},
    {Id::Bin, "BIN", 1, 1},
    {Id::MakeDate, "MAKE_DATE", 3, 3},
    {Id::Unhex, "UNHEX", 1, 1},
    {Id::FullMatch, "REGEXP_FULL_MATCH", 2, 2},
    {Id::ReverseCodepoints, "REVERSE_CODEPOINTS", 1, 1},
    {Id::NormalizeDate, "NORMALIZE_DATE_TEXT", 1, 1},
    {Id::FormatDate, "FORMAT_SPARK_DATE", 1, 1},
    {Id::NotLike, "NOT LIKE", 3, 3},
};
constexpr binding_detail::ScalarArgument space_trim[] = {binding_detail::InputSlot{0}, binding_detail::FixedText{binding_detail::trim_space}};
constexpr auto trim_with_space = ScalarArgumentMap::from<space_trim>();
constexpr MappedScalar concat_ws{
    single_function_family<duckdb::ConcatWsFun::GetFunction>,
    {duckdb::FunctionNullHandling::SPECIAL_HANDLING, duckdb::FunctionStability::CONSISTENT,
        duckdb::FunctionErrors::CANNOT_ERROR, binding_detail::ScalarFolding::ConstantInputs},
    {}, false, ScalarBindData::CompareNative};
constexpr MappedScalar full_match{
    duckdb::RegexpFun::GetFunctions,
    {duckdb::FunctionNullHandling::SPECIAL_HANDLING, duckdb::FunctionStability::CONSISTENT,
        duckdb::FunctionErrors::CAN_THROW_RUNTIME_ERROR, binding_detail::ScalarFolding::ConstantInputs},
    {}, false, ScalarBindData::CompareNative};

// A single family per provider. Dialect adapters choose spelling and
// physical arguments, while DuckDB owns every overload in that family.
constexpr auto unicode_trim_profiles = udf::DialectSet::where([](const auto &p) {
    return p.trim == TrimPolicy::UnicodeSpaceSeparator;
});
constexpr auto space_trim_profiles = udf::DialectSet::where([](const auto &p) {
    return binding_detail::implicit_trim_space(p.trim);
});
constexpr udf::PhysicalUdf<Id, ScalarProvider> physical_udfs[] = {
    {Id::Like, {"like_escape", MappedScalar{single_function_family<duckdb::LikeEscapeFun::GetFunction>, binding_detail::pattern_behavior, {}, true}}},
    {Id::NotLike, {"not_like_escape", MappedScalar{single_function_family<duckdb::NotLikeEscapeFun::GetFunction>, binding_detail::pattern_behavior, {}, true}}},
    text_provider(Id::Substring, MappedScalar{duckdb::SubstringFun::GetFunctions, strict_fallible, {}, true}),
    {Id::Round, {"round", round_template, K::RuntimePrecision}},
    text_provider(Id::Repeat, MappedScalar{duckdb::RepeatFun::GetFunctions, strict_fallible}),
    text_provider(Id::Instr, MappedScalar{single_function_family<duckdb::InstrFun::GetFunction>, strict_infallible, {}, true}),
    text_provider(Id::Replace, MappedScalar{single_function_family<duckdb::ReplaceFun::GetFunction>, strict_infallible}),
    text_provider(Id::Trim, MappedScalar{duckdb::TrimFun::GetFunctions, strict_infallible},
        {Domain::Standard, unicode_trim_profiles}),
    text_provider(Id::Trim, MappedScalar{duckdb::TrimFun::GetFunctions, strict_infallible, trim_with_space},
        {Domain::Standard, space_trim_profiles}, K::Expression),
    text_provider(Id::Trim, MappedScalar{duckdb::TrimFun::GetFunctions, strict_infallible},
        {Domain::ExplicitTrimSet}),
    text_provider(Id::Ltrim, MappedScalar{duckdb::LtrimFun::GetFunctions, strict_infallible},
        {Domain::Standard, unicode_trim_profiles}),
    text_provider(Id::Ltrim, MappedScalar{duckdb::LtrimFun::GetFunctions, strict_infallible, trim_with_space},
        {Domain::Standard, space_trim_profiles}, K::Expression),
    text_provider(Id::Ltrim, MappedScalar{duckdb::LtrimFun::GetFunctions, strict_infallible},
        {Domain::ExplicitTrimSet}),
    text_provider(Id::Rtrim, MappedScalar{duckdb::RtrimFun::GetFunctions, strict_infallible},
        {Domain::Standard, unicode_trim_profiles}),
    text_provider(Id::Rtrim, MappedScalar{duckdb::RtrimFun::GetFunctions, strict_infallible, trim_with_space},
        {Domain::Standard, space_trim_profiles}, K::Expression),
    text_provider(Id::Rtrim, MappedScalar{duckdb::RtrimFun::GetFunctions, strict_infallible},
        {Domain::ExplicitTrimSet}),
    text_provider(Id::Lpad, MappedScalar{single_function_family<duckdb::LpadFun::GetFunction>, strict_fallible}),
    text_provider(Id::Rpad, MappedScalar{single_function_family<duckdb::RpadFun::GetFunction>, strict_fallible}),
    text_provider(Id::Left, MappedScalar{single_function_family<duckdb::LeftFun::GetFunction>, strict_fallible}),
    text_provider(Id::Right, MappedScalar{single_function_family<duckdb::RightFun::GetFunction>, strict_fallible}),
    text_provider(Id::Reverse, MappedScalar{single_function_family<duckdb::ReverseFun::GetFunction>, strict_infallible}),
    text_provider(Id::ConcatWs, concat_ws),
    {Id::Remainder, {"%", catalyst::BinaryArithmeticKind::Remainder}},
    {Id::Divide, {"/", catalyst::BinaryArithmeticKind::Divide}},
    {Id::IntegralDivide, {"//", catalyst::BinaryArithmeticKind::IntegralDivide}},
    {Id::LambdaIndex, {"CAST", LambdaIndexAdapter::Direct, K::LambdaIndexDirect}, {Domain::ZeroBasedIndex}},
    {Id::LambdaIndex, {"CAST", LambdaIndexAdapter::SubtractOne, K::LambdaIndexSubtractOne},
        {Domain::Int64}},
    {Id::EncodeUtf8, {"encode", MappedScalar{single_function_family<duckdb::EncodeFun::GetFunction>, strict_infallible}, K::Catalog}},
    {Id::DecodeUtf8, {"decode", MappedScalar{duckdb::DecodeFun::GetFunctions, strict_fallible}, K::Catalog}},
    {Id::Hex, {"hex", MappedScalar{duckdb::HexFun::GetFunctions, strict_infallible}, K::Catalog}},
    {Id::Bin, {"bin", MappedScalar{duckdb::BinFun::GetFunctions, strict_infallible}, K::Catalog}},
    {Id::MakeDate, {"make_date", MappedScalar{duckdb::MakeDateFun::GetFunctions, strict_fallible}, K::Catalog}},
    {Id::Unhex, {"unhex", MappedScalar{single_function_family<duckdb::UnhexFun::GetFunction>, strict_fallible}, K::Catalog}},
    {Id::FullMatch, {"regexp_full_match", full_match, K::Catalog}},
    {Id::ReverseCodepoints, {"reverse_codepoints", codepoint_reverse_template, K::Expression}},
    {Id::NormalizeDate, {"normalize_date_text", date_text_normalization_template, K::Expression}},
    {Id::FormatDate, {"format_spark_date", spark_date_format_template, K::Expression}},
};
static_assert(std::size(logical_udfs) == static_cast<size_t>(Id::Count));
static_assert(udf::complete(logical_udfs, physical_udfs), "incomplete scalar UDF registry");

const udf::LogicalUdf<Id> &logical_udf(Id id) {
    if (id == Id::Mod) id = Id::Remainder;
    return udf::lookup(logical_udfs, id);
}
constexpr Domain scalar_arity_domain(const udf::LogicalUdf<Id> &logical, size_t arity) {
    if (arity == 2 && (logical.inputs & udf::domains(Domain::ExplicitTrimSet))) return Domain::ExplicitTrimSet;
    return Domain::Standard;
}
const ScalarProvider &select_scalar_provider(duckdb::Connection &connection, const udf::LogicalUdf<Id> &logical,
        size_t arity, Domain domain) {
    return udf::select(logical, arity, binding_detail::udf_facts(connection, domain), physical_udfs);
}
constexpr bool valid_argument_maps() {
    for (const auto &candidate : physical_udfs) {
        const auto *mapped = std::get_if<MappedScalar>(&candidate.provider.binder);
        if (!mapped) continue;
        const auto &logical = udf::lookup(logical_udfs, candidate.logical);
        if (logical.max_args == SIZE_MAX) {
            if (candidate.logical != Id::ConcatWs || !mapped->arguments.identity() ||
                    mapped->behavior.propagates_nulls() || mapped->bind_data != ScalarBindData::CompareNative)
                return false;
            continue;
        }
        for (size_t arity = logical.min_args; arity <= logical.max_args; ++arity) {
            if (scalar_arity_domain(logical, arity) == candidate.when.domain &&
                    !mapped->arguments.valid_for(arity)) return false;
        }
    }
    return true;
}
static_assert(valid_argument_maps(), "invalid physical scalar argument mapping");

ScalarInputs scalar_inputs(const std::vector<catalyst::AnnotatedType> &arguments) {
    ScalarInputs inputs;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i].native_type.IsComplete()) throw std::invalid_argument("native scalar argument type is incomplete");
        if (arguments[i].annotations) throw std::invalid_argument("native scalar logical type annotations require a qualified provider");
        inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type, i));
    }
    return inputs;
}

// Restrict the exposed domain without ranking overloads. DuckDB also
// provides binary/list REPEAT and wider binary encoders that the public
// operation does not admit. A collated or annotated slot is never plain.
[[noreturn]] void reject_mapped(const udf::LogicalUdf<Id> &logical,
        const std::vector<catalyst::AnnotatedType> &inputs, const std::string &reason) {
    std::string message = std::string(logical.name) + " no compatible physical UDF for (";
    for (size_t i = 0; i < inputs.size(); ++i) {
        if (i) message += ", ";
        message += inputs[i].native_type.ToString();
    }
    throw std::invalid_argument(message + "): " + reason);
}

void check_mapped_domain(const udf::LogicalUdf<Id> &logical,
        const std::vector<catalyst::AnnotatedType> &inputs) {
    using Type = duckdb::LogicalType;
    for (const auto &input : inputs) {
        const auto &type = input.native_type;
        if (input.annotations || !type.IsComplete() || type.HasAlias() || type.HasExtensionInfo() ||
                type.IsNested() || (type.id() == duckdb::LogicalTypeId::VARCHAR && !type.EqualsIncludingCollation(Type::VARCHAR)))
            reject_mapped(logical, inputs, "requires unannotated scalars and plain VARCHAR");
    }
    const auto &first = inputs.front().native_type;
    if ((logical.id == Id::Repeat || logical.id == Id::ConcatWs) && first != Type::VARCHAR)
        reject_mapped(logical, inputs, "requires plain VARCHAR");
    if (logical.id == Id::Hex && first != Type::VARCHAR && first != Type::BLOB && first != Type::BIGINT)
        reject_mapped(logical, inputs, "unsupported HEX input domain");
    if (logical.id == Id::Bin && first != Type::BIGINT)
        reject_mapped(logical, inputs, "unsupported BIN input domain");
}

struct BoundScalar {
    duckdb::unique_ptr<duckdb::Expression> expression;
    NativeScalarKernel kernel;
    std::string name;
    const MappedScalar *mapped = nullptr;
    const char *catalog_name = nullptr;

    bool propagates_nulls() const { return mapped && mapped->behavior.propagates_nulls(); }
    bool allows_folding() const { return !mapped || mapped->behavior.allows_folding(); }
    bool guard_errors() const {
        return mapped && mapped->behavior.guard == binding_detail::ScalarErrorGuard::MayThrow;
    }
};
BoundScalar resolve_scalar(duckdb::Connection &connection, Id id,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    const auto &logical = logical_udf(id);
    auto domain = scalar_arity_domain(logical, arguments.size());
    // The index supplied by DuckDB is a backend capability, independent
    // of the SQL profile (including unmarked sessions with explicit SET).
    std::optional<NativeLambdaIndex> index;
    if (id == Id::LambdaIndex) {
        if (arguments.size() != 1 || arguments[0].annotations || arguments[0].native_type.HasAlias() ||
                arguments[0].native_type.HasExtensionInfo() || arguments[0].native_type != duckdb::LogicalType::BIGINT)
            throw std::invalid_argument("native lambda index requires a plain BIGINT slot");
        index = resolve_native_zero_based_lambda_index(connection, 0);
        domain = index->adapter == LambdaIndexAdapter::Direct ? Domain::ZeroBasedIndex : Domain::Int64;
    }
    const auto &provider = select_scalar_provider(connection, logical, arguments.size(), domain);
    if (auto *adapter = std::get_if<LambdaIndexAdapter>(&provider.binder)) {
        if (!index || index->adapter != *adapter) throw std::invalid_argument("native lambda adapter changed during binding");
        return {std::move(index->expression), provider.kernel, provider.name};
    }
    if (auto *bind = std::get_if<ExpressionBinder>(&provider.binder))
        return {(*bind)(connection), provider.kernel, provider.name};
    const auto *name = id == Id::Mod ? "mod" : provider.name;
    const auto qualified = std::string("main.") + name;
    if (const auto *mapped = std::get_if<MappedScalar>(&provider.binder)) {
        check_mapped_domain(logical, arguments);
        auto expression = mapped->bind(connection, name, scalar_inputs(arguments), logical.name);
        mapped->qualify(*expression, arguments.size(), true);
        return {std::move(expression), provider.kernel, qualified, mapped, name};
    }
    if (auto *bind = std::get_if<TemplateBinder>(&provider.binder))
        return {(*bind)(connection, arguments), provider.kernel, qualified};
    auto numeric = binding_detail::resolve_numeric_udf(connection,
        std::get<catalyst::BinaryArithmeticKind>(provider.binder), name, scalar_inputs(arguments));
    return {std::move(numeric.expression), numeric.kernel, qualified};
}

class NativeExpressionFunction final : public catalyst::NativeStringSliceDefinition {
    using Fields = catalyst::PlanningFields<catalyst::ExprId, std::string,
        catalyst::QualifiedNative<std::vector<catalyst::AnnotatedType>>, catalyst::QualifiedNative<catalyst::AnnotatedType>,
        catalyst::QualifiedNative<NativeExpressionSnapshot>, ScalarId, NativeScalarKernel, bool, bool, bool>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeExpressionFunction>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, std::string name,
            std::vector<catalyst::AnnotatedType> arguments, NativeExpressionSnapshot snapshot,
            ScalarId implementation = ScalarId::Snapshot,
            NativeScalarKernel kernel = NativeScalarKernel::Template,
            bool propagates_nulls = false, bool allows_folding = true, bool guard_errors = false) {
        auto identity = catalyst::ExprId::new_expr_id();
        auto stored_arguments = catalyst::qualify_native(std::move(arguments));
        auto result = catalyst::qualify_native(catalyst::AnnotatedType(snapshot.properties.type));
        auto stored_snapshot = catalyst::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(identity, std::move(name), std::move(stored_arguments), std::move(result), std::move(stored_snapshot),
            implementation, kernel, propagates_nulls, allows_folding, guard_errors))};
    }
public:
    NativeExpressionFunction(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept : catalyst::NativeStringSliceDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::NativeScalarFunction::Trace(visitor); fields_.Trace(visitor); }
    std::vector<catalyst::AnnotatedType> input_types() const override { return fields_.get<2>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<3>().get(); }
    const std::string &debug_name() const override { return fields_.get<1>(); }
    // Keep only optimizer decisions beyond the native snapshot. Never
    // retain a provider pointer or weaken a native error declaration.
    bool propagates_null_arguments() const override { return fields_.get<7>(); }
    bool allows_constant_folding() const override { return fields_.get<8>(); }
    NativeScalarKernel kernel() const { return fields_.get<6>(); }
    ScalarId implementation() const { return fields_.get<5>(); }
    std::optional<catalyst::NativeStringSliceKind> slice_kind() const override {
        if (implementation() == ScalarId::Left)return catalyst::NativeStringSliceKind::Left;
        if (implementation() == ScalarId::Right)return catalyst::NativeStringSliceKind::Right;
        return std::nullopt;
    }
    bool deterministic() const override { return fields_.get<4>().get().properties.consistent && !fields_.get<4>().get().properties.volatile_expression; }
    bool guard_errors() const { return fields_.get<9>(); }
    bool throwable() const override { return guard_errors() || snapshot().properties.can_throw; }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionFunction *>(&other);
        return native && kernel() == native->kernel() && implementation() == native->implementation() &&
            guard_errors() == native->guard_errors() && propagates_null_arguments() == native->propagates_null_arguments() &&
            allows_constant_folding() == native->allows_constant_folding() && fields_.get<0>() == native->fields_.get<0>() &&
            debug_name() == native->debug_name() && fields_.get<2>().get() == native->fields_.get<2>().get() &&
            result_type() == native->result_type() && binding_detail::same_snapshot(snapshot(), native->snapshot());
    }
    size_t hash_code() const override {
        return fields_.get<0>().hash_code() ^ std::hash<std::string>{}(snapshot().payload) ^ static_cast<size_t>(implementation()) ^
            (static_cast<size_t>(kernel()) << 8);
    }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<4>().get(); }
private:
    const Fields fields_;
};
// Keep the registry reference local to this binding. A stored definition
// owns only its typed snapshot, never a provider address or a second map.
BoundScalar reselect_scalar(duckdb::Connection &connection, const NativeExpressionFunction &function,
        const std::vector<catalyst::AnnotatedType> &types) {
    auto selected = resolve_scalar(connection, function.implementation(), types);
    if (selected.kernel != function.kernel() || selected.name != function.debug_name() ||
            selected.propagates_nulls() != function.propagates_null_arguments() ||
            selected.allows_folding() != function.allows_constant_folding() || selected.guard_errors() != function.guard_errors() ||
            !binding_detail::same_snapshot(snapshot_native_expression(connection, *selected.expression), function.snapshot()))
        throw std::invalid_argument(std::string(logical_udf(function.implementation()).name) +
            " callable binding environment changed");
    if (selected.mapped) {
        auto restored = restore_native_expression(connection, function.snapshot());
        selected.mapped->qualify(*restored, types.size(), true);
        if (selected.mapped->bind_data == ScalarBindData::CompareNative) {
            const auto &current = selected.expression->Cast<duckdb::BoundFunctionExpression>();
            const auto &saved = restored->Cast<duckdb::BoundFunctionExpression>();
            if (!current.BindInfo()->Equals(*saved.BindInfo()))
                throw std::invalid_argument("mapped scalar native bind data changed");
        }
        selected.expression = std::move(restored);
    }
    return selected;
}

// Match the private typed definition. The display name and native spelling
// alone cannot authenticate a node. Reselection still checks the live kernel.
const NativeExpressionFunction *matched_intrinsic(const catalyst::NativeScalarFunction &function, Id id) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == id ? native : nullptr;
}

duckdb::unique_ptr<duckdb::Expression> compile_mapped_scalar(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function, Id id,
        std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    const auto *native = matched_intrinsic(function, id);
    if (!native)
        throw std::invalid_argument(std::string(logical_udf(id).name) + " callable requires its qualified provider");
    const auto types = native->input_types();
    if (arguments.size() != types.size()) throw std::invalid_argument("mapped scalar argument arity changed");
    ScalarInputs inputs;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(types[i].native_type))
            throw std::invalid_argument("mapped scalar argument type changed");
        inputs.push_back(std::move(arguments[i]));
    }
    const auto selected = reselect_scalar(connection, *native, types);
    if (!selected.mapped) throw std::invalid_argument("missing scalar argument mapping");
    auto result = selected.mapped->bind(connection, selected.catalog_name, std::move(inputs));
    // Strict NULL folding can remove the function root. The saved result
    // type is still authoritative even if the new root is a constant.
    if (!result->GetReturnType().EqualsIncludingCollation(native->result_type().native_type))
        throw std::invalid_argument("mapped scalar result type changed");
    selected.mapped->qualify(*result, types.size(), false);
    return result;
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_intrinsic(duckdb::Connection &connection,
        ScalarId implementation, std::vector<catalyst::AnnotatedType> arguments) {
    auto selected = resolve_scalar(connection, implementation, arguments);
    auto snapshot = snapshot_native_expression(connection, *selected.expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionFunction>::make(access, std::move(selected.name),
        std::move(arguments), std::move(snapshot), implementation, selected.kernel,
        selected.propagates_nulls(), selected.allows_folding(), selected.guard_errors());
}
class TruncDefinition final : public catalyst::NativeScalarFunction {
    using Fields=catalyst::PlanningFields<catalyst::QualifiedNative<std::vector<catalyst::AnnotatedType>>,catalyst::QualifiedNative<catalyst::AnnotatedType>,catalyst::QualifiedNative<NativeExpressionSnapshot>,cppgc::Member<const catalyst::Expression>,catalyst::QualifiedNative<duckdb::Value>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<TruncDefinition>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &access,std::vector<catalyst::AnnotatedType> types,NativeExpressionSnapshot snapshot,
            catalyst::Expression::Ptr precision,duckdb::Value value) {
        auto result=catalyst::qualify_native(catalyst::AnnotatedType{snapshot.properties.type});
        return {Fields(std::make_tuple(catalyst::qualify_native(std::move(types)),std::move(result),catalyst::qualify_native(std::move(snapshot)),access.member(precision),catalyst::qualify_native(std::move(value))))};
    }
public:
    NativeScalarKernel kernel() const {
        return trunc_kernel({snapshot().sql_dialect},
            fields_.get<0>().get().size(), bool(precision()));
    }
    TruncDefinition(catalyst::PlanningOwnerAccess &access,GCArgs &&args) noexcept : catalyst::NativeScalarFunction(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { catalyst::NativeScalarFunction::Trace(v);fields_.Trace(v); }
    std::vector<catalyst::AnnotatedType> input_types() const override { return fields_.get<0>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<1>().get(); }
    const std::string &debug_name() const override { static const std::string name="trunc";return name; }
    bool deterministic() const override { return snapshot().properties.consistent && !snapshot().properties.volatile_expression; }
    bool throwable() const override { return snapshot().properties.can_throw; }
    catalyst::Expression::Ptr precision() const { auto access=execution::CurrentAccess::get();return access.local(fields_.get<3>()); }
    const duckdb::Value &precision_value() const { return fields_.get<4>().get(); }
    bool accepts_precision(const catalyst::Expression &value) const {
        if(!precision() || value.fast_equals(*precision()))return true;
        const auto *literal=dynamic_cast<const catalyst::Literal *>(&value);
        return literal && literal->data_type()==duckdb::LogicalType::INTEGER && duckdb::Value::NotDistinctFrom(literal->value(),precision_value());
    }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *node=dynamic_cast<const TruncDefinition *>(&other);
        return node && input_types()==node->input_types() && bool(precision())==bool(node->precision()) &&
            (!precision() || (precision()->fast_equals(*node->precision()) && duckdb::Value::NotDistinctFrom(precision_value(),node->precision_value()))) &&
            binding_detail::same_snapshot(snapshot(),node->snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot().payload) ^ (precision()?precision()->hash_code():0); }
    duckdb::unique_ptr<duckdb::Expression> restore(duckdb::Connection &connection) const {
        auto current=trunc_template(connection,input_types(),precision()?&precision_value():nullptr);
        if(!binding_detail::same_snapshot(snapshot(),snapshot_native_expression(connection,*current)))
            throw std::invalid_argument("TRUNC native binding environment changed");
        return current;
    }
private:
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<2>().get(); }
    const Fields fields_;
};
// DatePartBind erases the constant field and changes the unary kernel/name.
// Rebind from the authenticated DatePart family instead of looking up that name.
class ExtractDefinition final : public catalyst::NativeScalarFunction {
    using Fields=catalyst::PlanningFields<std::string,catalyst::QualifiedNative<catalyst::AnnotatedType>,catalyst::QualifiedNative<NativeExpressionSnapshot>,catalyst::QualifiedNative<catalyst::AnnotatedType>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<ExtractDefinition>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &,std::string field,catalyst::AnnotatedType source_type,NativeExpressionSnapshot snapshot) {
        auto result=catalyst::qualify_native(catalyst::AnnotatedType{snapshot.properties.type});
        return {Fields(std::make_tuple(std::move(field),std::move(result),catalyst::qualify_native(std::move(snapshot)),
            catalyst::qualify_native(std::move(source_type))))};
    }
public:
    NativeScalarSelection selection() const {
        return binding_detail::describe_catalog(ExtractOp::DatePart, 2, snapshot().sql_dialect,
            extract_ops, extract_providers, udf::Domain::Standard, NativeScalarKernel::Template);
    }
    ExtractDefinition(catalyst::PlanningOwnerAccess &access,GCArgs &&args) noexcept : catalyst::NativeScalarFunction(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { catalyst::NativeScalarFunction::Trace(v);fields_.Trace(v); }
    std::vector<catalyst::AnnotatedType> input_types() const override { return {fields_.get<3>().get()}; }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<1>().get(); }
    const std::string &debug_name() const override { return fields_.get<0>(); }
    bool deterministic() const override { return snapshot().properties.consistent && !snapshot().properties.volatile_expression; }
    bool throwable() const override { return snapshot().properties.can_throw; }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *node=dynamic_cast<const ExtractDefinition *>(&other);
        return node && fields_.get<0>()==node->fields_.get<0>() && input_types()==node->input_types() && binding_detail::same_snapshot(snapshot(),node->snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(fields_.get<0>()) ^ std::hash<std::string>{}(snapshot().payload); }
    duckdb::unique_ptr<duckdb::Expression> restore(duckdb::Connection &connection) const {
        auto current=extract_template(connection,fields_.get<0>(),fields_.get<3>().get().native_type);
        if(!binding_detail::same_snapshot(snapshot(),snapshot_native_expression(connection,*current)))
            throw std::invalid_argument("Extract native binding environment changed");
        return current;
    }
private:
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<2>().get(); }
    const Fields fields_;
};
class NativeExpressionCallable final : public catalyst::NativeScalarCallable {
    using Fields = catalyst::PlanningFields<catalyst::ExprId, std::string, catalyst::QualifiedNative<catalyst::AnnotatedType>, catalyst::QualifiedNative<catalyst::AnnotatedType>, catalyst::QualifiedNative<NativeExpressionSnapshot>, bool>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeExpressionCallable>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, std::string name, catalyst::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool grouping = false) {
        auto identity = catalyst::ExprId::new_expr_id();
        auto stored_argument = catalyst::qualify_native(std::move(argument));
        auto result = catalyst::qualify_native(catalyst::AnnotatedType(snapshot.properties.type));
        auto stored_snapshot = catalyst::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(identity, std::move(name), std::move(stored_argument), std::move(result), std::move(stored_snapshot), grouping))};
    }
public:
    NativeExpressionCallable(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept : catalyst::NativeScalarCallable(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::NativeScalarCallable::Trace(visitor); fields_.Trace(visitor); }
    catalyst::ExprId identity() const override { return fields_.get<0>(); }
    const catalyst::AnnotatedType &argument_type() const override { return fields_.get<2>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<3>().get(); }
    const std::string &debug_name() const override { return fields_.get<1>(); }
    bool deterministic() const override { return fields_.get<4>().get().properties.consistent && !fields_.get<4>().get().properties.volatile_expression; }
    bool throwable() const override { return fields_.get<4>().get().properties.can_throw; }
    bool equals(const catalyst::NativeScalarCallable &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionCallable *>(&other);
        return native && fields_.get<0>() == native->fields_.get<0>() && fields_.get<2>().get() == native->fields_.get<2>().get() && fields_.get<3>().get() == native->fields_.get<3>().get() &&
            fields_.get<5>() == native->fields_.get<5>() && fields_.get<4>().get().version == native->fields_.get<4>().get().version && fields_.get<4>().get().same_dialect(native->fields_.get<4>().get()) && fields_.get<4>().get().build == native->fields_.get<4>().get().build && fields_.get<4>().get().payload == native->fields_.get<4>().get().payload;
    }
    size_t hash_code() const override { return fields_.get<0>().hash_code() ^ std::hash<std::string>{}(fields_.get<4>().get().payload); }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<4>().get(); }
    bool grouping() const { return fields_.get<5>(); }
private:
    const Fields fields_;
};
}
NativeScalarSelection binding_detail::pattern_selection(udf::Dialect dialect, bool negated) {
    const auto &logical = logical_udf(negated ? ScalarId::NotLike : ScalarId::Like);
    const auto &provider = udf::select(logical, 3, {dialect}, physical_udfs);
    return {logical.name, std::string("main.") + provider.name, provider.kernel};
}

duckdb::unique_ptr<duckdb::Expression> binding_detail::bind_pattern_kernel(
        duckdb::Connection &connection, ScalarInputs arguments, bool negated) {
    const auto id = negated ? ScalarId::NotLike : ScalarId::Like;
    const auto &logical = logical_udf(id);
    const auto &provider = select_scalar_provider(connection, logical, arguments.size(), Domain::Standard);
    std::vector<catalyst::AnnotatedType> types;
    for (const auto &argument : arguments) {
        if (!argument) throw std::invalid_argument("missing pattern argument");
        types.emplace_back(argument->GetReturnType());
    }
    check_mapped_domain(logical, types);
    const auto &mapped = std::get<MappedScalar>(provider.binder);
    for (const auto &input : types)
        if (!input.native_type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            reject_mapped(logical, types, "requires plain VARCHAR");
    auto result = mapped.bind(connection, provider.name, std::move(arguments));
    mapped.qualify(*result, types.size(), false);
    if (!dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get()))
        throw std::invalid_argument("Like native kernel differs from fixed builtin");
    return result;
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> binding_detail::bind_text_scalar(
        duckdb::Connection &connection, ScalarId id, std::vector<catalyst::AnnotatedType> inputs) {
    const auto &call = text_call(id);
    return bind_intrinsic(connection, call.id, std::move(inputs));
}

std::vector<duckdb::LogicalType> binding_detail::mapped_scalar_inputs(
        duckdb::Connection &connection, ScalarId id, const std::vector<catalyst::AnnotatedType> &inputs,
        const ScalarBindingType &binding_type) {
    namespace d = duckdb;
    const auto &logical = logical_udf(id);
    const auto arity = inputs.size();
    const auto &provider = select_scalar_provider(connection, logical, arity, scalar_arity_domain(logical, arity));
    const auto *mapped = std::get_if<MappedScalar>(&provider.binder);
    if (!mapped) throw std::invalid_argument("scalar provider has no native family");
    check_mapped_domain(logical, inputs);
    std::vector<d::LogicalType> targets;
    targets.reserve(arity);
    for (const auto &input : inputs) targets.push_back(input.native_type);

    // ANY and varargs become concrete only after DuckDB's bind callback.
    // Use references, never the real arguments: even a NULL separator must
    // retain every child in the template.
    if (id == Id::ConcatWs) {
        auto bound = mapped->bind(connection, provider.name, scalar_inputs(inputs));
        mapped->qualify(*bound, arity, true, &inputs);
        const auto &children = bound->Cast<d::BoundFunctionExpression>().GetChildren();
        for (size_t i = 0; i < arity; ++i) targets[i] = children[i]->GetReturnType();
        return targets;
    }

    // Only these public forms permit implicit adaptation. All other
    // operations go straight to exact slot binding in resolve_scalar.
    const bool integral_counts = id == Id::Repeat || id == Id::Substring;
    const bool length = id == Id::Left || id == Id::Right || id == Id::Lpad || id == Id::Rpad;
    if (!integral_counts && !length) return targets;
    if (!mapped->arguments.identity()) throw std::logic_error("implicit scalar requires positional inputs");
    const bool declared_counts = integral_counts && binding_dialect(connection) != SqlDialect::Postgres;
    d::vector<d::LogicalType> probes;
    for (size_t i = 0; i < arity; ++i) {
        const auto &type = inputs[i].native_type;
        if (i == 0 || (length && i != 1)) {
            if (type != d::LogicalType::VARCHAR) reject_mapped(logical, inputs, "requires plain VARCHAR");
            probes.push_back(type);
        } else {
            if (integral_counts && !type.IsIntegral()) reject_mapped(logical, inputs, "requires integral counts");
            // Unmarked descriptors have an explicit integral-to-BIGINT
            // adapter. PG passes the original binding class to DuckDB.
            probes.push_back(declared_counts ? d::LogicalType(d::LogicalType::BIGINT) : binding_type(i));
        }
    }
    connection.context->RunFunctionInTransaction([&] {
        auto family = mapped->family();
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        const auto choice = binder.BindFunction(d::Identifier(provider.name), family, probes, error);
        if (!choice.IsValid()) {
            const auto &reason = error.Message();
            if (length && family.Size() == 1) {
                const auto &signature = family.GetFunctionByOffset(0)->GetSignature();
                reject_mapped(logical, inputs, "no native implicit " +
                    signature.GetParameter(1).GetType().ToString() + " binding: " + reason);
            }
            reject_mapped(logical, inputs, reason);
        }
        const auto &signature = family.GetFunctionByOffset(choice.GetIndex())->GetSignature();
        if (signature.IsVariadic() || signature.GetPositionalParameterCount() != arity)
            throw std::invalid_argument("native scalar requires a fixed positional overload");
        for (size_t i = 0; i < arity; ++i) {
            const auto &target = signature.GetParameter(i).GetType();
            if (!target.IsComplete() || (i == 0 && !target.EqualsIncludingCollation(inputs[i].native_type)))
                throw std::invalid_argument("native scalar selected an unsupported parameter");
            targets[i] = target;
        }
    });
    return targets;
}

catalyst::NativeCallablePtr bind_native_callable(duckdb::Connection &connection, const std::string &schema,
    const std::string &name, catalyst::AnnotatedType argument) {
    if (!argument.native_type.IsComplete()) throw std::invalid_argument("native callable argument type is incomplete");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> inputs;
    inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type, 0));
    auto expression = bind_native_scalar(connection, schema, name, std::move(inputs));
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionCallable>::make(access, schema + "." + name, std::move(argument), std::move(snapshot));
}
BoundLambdaIndex bind_native_lambda_index(duckdb::Connection &connection) {
    auto bound = resolve_scalar(connection, ScalarId::LambdaIndex, {catalyst::AnnotatedType(duckdb::LogicalType::BIGINT)});
    return {std::move(bound.expression), {logical_udf(ScalarId::LambdaIndex).name, std::move(bound.name), bound.kernel}};
}
std::optional<NativeScalarSelection> native_scalar_selection(const catalyst::NativeScalarFunction &function) {
    if (const auto *scalar = dynamic_cast<const NativeExpressionFunction *>(&function)) {
        if (scalar->implementation() == ScalarId::Snapshot) return {};
        const auto &logical = logical_udf(scalar->implementation());
        return NativeScalarSelection{logical.name, scalar->debug_name(), scalar->kernel()};
    }
    if (const auto *extract = dynamic_cast<const ExtractDefinition *>(&function)) return extract->selection();
    if (const auto *trunc = dynamic_cast<const TruncDefinition *>(&function)) {
        return NativeScalarSelection{trunc_ops[0].name, "main.trunc", trunc->kernel()};
    }
    if (auto selected = binding_detail::like_selection(function)) return selected;
    if (auto selected = binding_detail::math_selection(function)) return selected;
    if (auto selected = binding_detail::case_conversion_selection(function)) return selected;
    if (auto selected = binding_detail::string_unary_selection(function)) return selected;
    if (auto selected = binding_detail::string_predicate_selection(function)) return selected;
    if (auto selected = binding_detail::concat_selection(function)) return selected;
    return binding_detail::binary_selection(function);
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_scalar_function(duckdb::Connection &connection,
    const std::string &schema, const std::string &name, std::vector<catalyst::AnnotatedType> arguments) {
    // Only qualified numeric slots use the fixed arithmetic families.
    // Other types and user-provided names retain ordinary native lookup.
    if (duckdb::Identifier(schema) == "main" && arguments.size() == 2 &&
            std::all_of(arguments.begin(), arguments.end(), [](const auto &argument) {
                const auto &type = argument.native_type;
                return type.IsNumeric() && !type.HasAlias() && !type.HasExtensionInfo();
            })) {
        const duckdb::Identifier identifier(name);
        if (identifier == "mod") return bind_intrinsic(connection, ScalarId::Mod, std::move(arguments));
        for (const auto &entry : physical_udfs)
            if (std::holds_alternative<catalyst::BinaryArithmeticKind>(entry.provider.binder) &&
                    identifier == entry.provider.name)
                return bind_intrinsic(connection, entry.logical, std::move(arguments));
    }
    auto expression = bind_native_scalar(connection, schema, name, scalar_inputs(arguments));
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionFunction>::make(access, schema + "." + name,
        std::move(arguments), std::move(snapshot));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_query_builtin(
        duckdb::Connection &connection, std::string_view logical_name, std::vector<catalyst::AnnotatedType> arguments) {
    for (const auto &logical : logical_udfs) {
        if (logical_name != logical.name) continue;
        for (const auto &entry : physical_udfs)
            if (entry.logical == logical.id && entry.provider.kernel == K::Catalog)
                return bind_intrinsic(connection, logical.id, std::move(arguments));
    }
    throw std::invalid_argument("unknown query scalar UDF");
}

static bool is_mapped_catalog_function(const catalyst::NativeScalarFunction &function, Id id) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    if (!native || native->implementation() != id || native->kernel() != K::Catalog) return false;
    // Only bind_intrinsic can construct this private provider identity.
    // Reselecting a kernel and checking the snapshot needs a live connection
    // and is done by reselect_scalar, never by a second signature table.
    return true;
}

bool is_native_utf8_encoding_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::EncodeUtf8);
}

bool is_native_utf8_decoding_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::DecodeUtf8);
}

bool is_native_hex_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::Hex);
}

bool is_native_bin_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::Bin);
}

bool is_native_unhex_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::Unhex);
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_codepoint_reverse(duckdb::Connection &connection) {
    return bind_intrinsic(connection, ScalarId::ReverseCodepoints,
        {catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR)});
}

bool is_native_codepoint_reverse(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::ReverseCodepoints;
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_date_text_normalization(duckdb::Connection &connection) {
    return bind_intrinsic(connection, ScalarId::NormalizeDate,
        {catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR)});
}

bool is_native_date_text_normalization(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::NormalizeDate;
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_spark_date_format(duckdb::Connection &connection) {
    return bind_intrinsic(connection, ScalarId::FormatDate,
        {catalyst::AnnotatedType(duckdb::LogicalType::DATE)});
}

bool is_native_spark_date_format(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::FormatDate;
}

bool is_native_make_date_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::MakeDate);
}

bool is_native_full_match_function(const catalyst::NativeScalarFunction &function) {
    return is_mapped_catalog_function(function, Id::FullMatch);
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_like_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Like, std::move(arguments));
}
bool is_native_like_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::Like;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_substring_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Substring, std::move(arguments));
}
bool is_native_substring_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Substring) != nullptr;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_round_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Round, std::move(arguments));
}
bool is_native_round_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Round;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_round_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_round_function(function))throw std::invalid_argument("ROUND callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("ROUND callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("ROUND callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_round_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("ROUND callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=2 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("ROUND callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("ROUND callable compiled root changed");
    }
    return result;
}
NativeStringBinding native_string_binding(const catalyst::Expression &expression) {
    const auto checked = [](const auto &node, bool (*matches)(const catalyst::NativeScalarFunction &),
            NativeStringBinding::Compile compile = nullptr) -> NativeStringBinding {
        const auto function = node.function();
        if (!function || !node.binding_matches_input() || !matches(*function))
            throw std::invalid_argument(node.node_name() + " requires its qualified native definition");
        return {function, compile};
    };
    const auto &kind = typeid(expression);
    if (kind == typeid(catalyst::Reverse)) {
        const auto &reverse = static_cast<const catalyst::Reverse &>(expression);
        if (!reverse.function()) return {}; // Unbound collection operation.
        if (!reverse.resolved()) throw std::invalid_argument("Reverse requires prepared operand types");
        return checked(reverse, is_native_reverse_function, compile_native_reverse_function);
    }
    if (kind == typeid(catalyst::StringRepeat))
        return checked(static_cast<const catalyst::StringRepeat &>(expression), is_native_repeat_function, compile_native_repeat_function);
    if (kind == typeid(catalyst::StringInstr))
        return checked(static_cast<const catalyst::StringInstr &>(expression), is_native_instr_function, compile_native_instr_function);
    if (kind == typeid(catalyst::StringReplace))
        return checked(static_cast<const catalyst::StringReplace &>(expression), is_native_replace_function, compile_native_replace_function);
    if (kind == typeid(catalyst::StringTrim))
        return checked(static_cast<const catalyst::StringTrim &>(expression), is_native_trim_function, compile_native_trim_function);
    if (kind == typeid(catalyst::StringTrimLeft))
        return checked(static_cast<const catalyst::StringTrimLeft &>(expression), is_native_ltrim_function, compile_native_ltrim_function);
    if (kind == typeid(catalyst::StringTrimRight))
        return checked(static_cast<const catalyst::StringTrimRight &>(expression), is_native_rtrim_function, compile_native_rtrim_function);
    if (kind == typeid(catalyst::StringLPad))
        return checked(static_cast<const catalyst::StringLPad &>(expression), is_native_lpad_function, compile_native_lpad_function);
    if (kind == typeid(catalyst::StringRPad))
        return checked(static_cast<const catalyst::StringRPad &>(expression), is_native_rpad_function, compile_native_rpad_function);
    if (kind == typeid(catalyst::Left))
        return checked(static_cast<const catalyst::Left &>(expression), is_native_left_function);
    if (kind == typeid(catalyst::Right))
        return checked(static_cast<const catalyst::Right &>(expression), is_native_right_function);
    if (kind == typeid(catalyst::ConcatWs))
        return checked(static_cast<const catalyst::ConcatWs &>(expression), is_native_concat_ws_function);
    if (kind == typeid(catalyst::Substring))
        return checked(static_cast<const catalyst::Substring &>(expression), is_native_substring_function);
    return {};
}

catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_repeat_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Repeat, std::move(arguments));
}
bool is_native_repeat_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Repeat) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_repeat_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Repeat, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_instr_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Instr, std::move(arguments));
}
bool is_native_instr_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Instr) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_instr_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Instr, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_replace_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Replace, std::move(arguments));
}
bool is_native_replace_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Replace) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_replace_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Replace, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_trim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Trim, std::move(arguments));
}
bool is_native_trim_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Trim) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_trim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Trim, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_ltrim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Ltrim, std::move(arguments));
}
bool is_native_ltrim_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Ltrim) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_ltrim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Ltrim, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rtrim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Rtrim, std::move(arguments));
}
bool is_native_rtrim_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Rtrim) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_rtrim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Rtrim, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_lpad_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Lpad, std::move(arguments));
}
bool is_native_lpad_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Lpad) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_lpad_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Lpad, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rpad_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Rpad, std::move(arguments));
}
bool is_native_rpad_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Rpad) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_rpad_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Rpad, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_left_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Left, std::move(arguments));
}
bool is_native_left_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Left) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_left_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Left, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_trunc_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> types,catalyst::PlanningBorrow<const catalyst::Expression> precision) {
    duckdb::Value value=duckdb::Value::INTEGER(0);
    if(precision) {
        if(types.size()!=2 || types[0].native_type.id()!=duckdb::LogicalTypeId::DECIMAL ||
                !precision->resolved() || !precision->foldable() || precision->data_type()!=duckdb::LogicalType::INTEGER)
            throw std::invalid_argument("TRUNC requires resolved foldable INTEGER precision for DECIMAL");
        value=CatalystExpressionCompiler(connection,catalyst::AttributeSeq({})).evaluate_constant(precision);
    }
    auto native=trunc_template(connection,types,precision?&value:nullptr);auto access=execution::CurrentAccess::get();
    return catalyst::NodeFactory<TruncDefinition>::make(access,std::move(types),snapshot_native_expression(connection,*native),precision,std::move(value));
}
bool is_native_trunc_function(const catalyst::NativeScalarFunction &function) { return dynamic_cast<const TruncDefinition *>(&function)!=nullptr; }
void qualify_native_trunc_application(duckdb::Connection &connection,const catalyst::ApplyFunctionExpression &apply) {
    const auto *definition=dynamic_cast<const TruncDefinition *>(&*apply.function());
    if(!definition || !apply.resolved())throw std::invalid_argument("TRUNC requires its qualified native definition");
    if(definition->precision() && (apply.children().size()!=2 || !definition->accepts_precision(*apply.children()[1])))
        throw std::invalid_argument("TRUNC frozen precision changed; rebinding required");
    (void)definition->restore(connection);
}
duckdb::unique_ptr<duckdb::Expression> compile_native_trunc_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    const auto *definition=dynamic_cast<const TruncDefinition *>(&function);
    if(!definition)throw std::invalid_argument("TRUNC requires its qualified native definition");
    auto expected=definition->restore(connection);const auto types=definition->input_types();
    if(arguments.size()!=types.size())throw std::invalid_argument("TRUNC argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(types[i].native_type))
            throw std::invalid_argument("TRUNC argument type changed");
        if(i==1 && definition->precision())native.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(definition->precision_value()));
        else native.push_back(std::move(arguments[i]));
    }
    auto actual=bind_trunc_arguments(connection,std::move(native));
    if(!actual->GetReturnType().EqualsIncludingCollation(definition->result_type().native_type))
        throw std::invalid_argument("TRUNC compiled result type changed");
    if(const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(actual.get())) {
        if(!constant->GetValue().IsNull())throw std::invalid_argument("TRUNC compiled constant changed");
        return actual;
    }
    const auto *a=dynamic_cast<const duckdb::BoundFunctionExpression *>(actual.get());
    const auto *b=dynamic_cast<const duckdb::BoundFunctionExpression *>(expected.get());
    if(!a || !b || !(a->Function().GetCallbacks()==b->Function().GetCallbacks()) ||
            !(a->Function().GetProperties()==b->Function().GetProperties()) ||
            !a->Function().GetDefinition()->GetSignature().IsSameOverload(b->Function().GetDefinition()->GetSignature()) ||
            !duckdb::FunctionData::Equals(a->BindInfo().get(),b->BindInfo().get()))
        throw std::invalid_argument("TRUNC compiled kernel/bind data changed");
    return actual;
}
catalyst::PlanningBorrow<const catalyst::Expression> bind_native_extract_replacement(duckdb::Connection &connection,
        const duckdb::Value &field,catalyst::PlanningBorrow<const catalyst::Expression> source) {
    if(!source || !source->resolved() || (source->data_type()!=duckdb::LogicalType::DATE && source->data_type()!=duckdb::LogicalType::TIMESTAMP &&
                source->data_type()!=duckdb::LogicalType::TIME && source->data_type()!=duckdb::LogicalType::INTERVAL) || source->data_type().HasAlias() ||
            source->data_type().HasExtensionInfo() || source->type_annotations())
        throw std::invalid_argument("Extract requires plain resolved DATE, TIMESTAMP, TIME or INTERVAL source");
    duckdb::unique_ptr<duckdb::Expression> probe;
    if(!field.IsNull() && source->foldable())probe=CatalystExpressionCompiler(connection,catalyst::AttributeSeq({})).compile(source);
    else probe=duckdb::make_uniq<duckdb::BoundReferenceExpression>(source->data_type(),0);
    auto actual=bind_extract_arguments(connection,field,std::move(probe));
    auto access=execution::CurrentAccess::get();
    if(const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(actual.get())) {
        if(!constant->GetValue().IsNull() || constant->GetReturnType()!=duckdb::LogicalType::DOUBLE)
            throw std::invalid_argument("Extract native constant binding changed");
        return catalyst::NodeFactory<catalyst::Literal>::make(access,constant->GetValue());
    }
    const auto name=field.GetValue<std::string>();auto fixed=extract_template(connection,name,source->data_type());
    if(!actual->GetReturnType().EqualsIncludingCollation(fixed->GetReturnType()))
        throw std::invalid_argument("Extract actual binding result type differs from its fixed field");
    auto function=catalyst::NodeFactory<ExtractDefinition>::make(access,name,catalyst::AnnotatedType(source->data_type()),snapshot_native_expression(connection,*fixed));
    return catalyst::NodeFactory<catalyst::ApplyFunctionExpression>::make(access,function,catalyst::Expression::Children{source});
}
bool is_native_extract_function(const catalyst::NativeScalarFunction &function) {
    return dynamic_cast<const ExtractDefinition *>(&function)!=nullptr;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_concat_ws_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::ConcatWs, std::move(arguments));
}
bool is_native_concat_ws_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::ConcatWs) != nullptr;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_reverse_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Reverse, std::move(arguments));
}
bool is_native_reverse_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Reverse) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_reverse_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function, std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Reverse, std::move(arguments));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_right_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return binding_detail::bind_text_scalar(connection, ScalarId::Right, std::move(arguments));
}
bool is_native_right_function(const catalyst::NativeScalarFunction &function) {
    return matched_intrinsic(function, ScalarId::Right) != nullptr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_right_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    return compile_mapped_scalar(connection, function, ScalarId::Right, std::move(arguments));
}
std::optional<catalyst::NativeCallablePtr> bind_native_grouping_callable(duckdb::Connection &connection, catalyst::AnnotatedType argument) {
    auto prepared = prepare_native_grouping_key(connection,
        duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type,0));
    if (!prepared.requires_representative) return {};
    auto snapshot = snapshot_native_expression(connection,*prepared.key);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionCallable>::make(access, "native_grouping_key",std::move(argument),std::move(snapshot),true);
}
bool is_native_grouping_callable(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&function);
    return native && native->grouping();
}
duckdb::unique_ptr<duckdb::Expression> restore_native_scalar_function(duckdb::Connection &connection,
    const catalyst::NativeScalarFunction &function) {
    if(const auto *trunc=dynamic_cast<const TruncDefinition *>(&function))return trunc->restore(connection);
    if(const auto *extract=dynamic_cast<const ExtractDefinition *>(&function))return extract->restore(connection);
    if (const auto *ordered = dynamic_cast<const catalyst::OrderedFilterCallable *>(&function)) {
        // Fixed DuckDB 2.0.0 execute_case.cpp selects inner first, then executes
        // only the selected outer rows. Do not lower this to a conjunction:
        // execute_conjunction.cpp may adaptively reorder its children.
        auto inner = restore_native_callable(connection, *ordered->inner());
        auto outer = restore_native_callable(connection, *ordered->outer());
        const auto &input_type = ordered->argument_type().native_type;
        const auto qualify = [&](duckdb::Expression &expression) {
            if (expression.GetReturnType() != duckdb::LogicalType::BOOLEAN)
                throw std::invalid_argument("ordered filter native result must remain BOOLEAN");
            // ExpressionIterator respects bound-lambda scope boundaries. A
            // restored nested invoke's bind-data locals are not outer slots.
            duckdb::ExpressionIterator::VisitExpression<duckdb::BoundReferenceExpression>(expression,
                [&](const duckdb::BoundReferenceExpression &reference) {
                    if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input_type))
                        throw std::invalid_argument("ordered filter native input slot/type mismatch");
                });
        };
        qualify(*inner); qualify(*outer);
        const auto boolean = [](bool value) {
            return duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value::BOOLEAN(value));
        };
        // Spark's combined function returns primitive Boolean. Native NULL
        // predicates have the same rejection result as a standalone filter;
        // normalize both leaves to non-NULL Boolean, without evaluating twice.
        auto outer_boolean = duckdb::make_uniq<duckdb::BoundCaseExpression>(
            std::move(outer), boolean(true), boolean(false));
        auto body = duckdb::make_uniq<duckdb::BoundCaseExpression>(
            std::move(inner), std::move(outer_boolean), boolean(false));
        // Bind data owns the body. The caller's actual input expression is
        // substituted only at invoke's single argument, so volatile or throwing
        // deserializers run once, not once for each occurrence in the body.
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments;
        arguments.push_back(duckdb::make_uniq<duckdb::BoundLambdaExpression>(
            duckdb::ExpressionType::LAMBDA, duckdb::LogicalType::LAMBDA, std::move(body), 1));
        arguments.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(input_type, 0));
        // Native invoke propagates the body's volatility/fallibility and owns
        // evaluation, vector selection, lambda state and definition serde.
        return bind_native_scalar(connection, "main", "invoke", std::move(arguments));
    }
    if (const auto *scalar = dynamic_cast<const NativeExpressionFunction *>(&function)) {
        const auto implementation = scalar->implementation();
        if (implementation == ScalarId::Snapshot)
            return restore_native_expression(connection, scalar->snapshot());
        const auto types = scalar->input_types();
        auto selected = reselect_scalar(connection, *scalar, types);
        if (selected.mapped) return std::move(selected.expression);
        const auto &current = selected.expression;
        auto restored = restore_native_expression(connection, scalar->snapshot());
        switch (implementation) {
        case ScalarId::Snapshot:
        case ScalarId::Count:
            throw std::invalid_argument("invalid persisted scalar UDF identity");
        case ScalarId::ReverseCodepoints: case ScalarId::NormalizeDate: case ScalarId::FormatDate:
            // Rebuilt from the typed provider and compared with the complete
            // original snapshot above, including dialect, children and result.
            break;
        case ScalarId::LambdaIndex:
            throw std::invalid_argument("a lambda index can only be restored with its enclosing lambda");
        case ScalarId::Remainder:
        case ScalarId::Mod:
        case ScalarId::Divide:
        case ScalarId::IntegralDivide:
            binding_detail::check_numeric_kernel(*current, *restored, selected.kernel);
            break;
        case ScalarId::Round: qualify_round_template(*restored, types); break;
        case ScalarId::Like: case ScalarId::NotLike: case ScalarId::Substring: case ScalarId::ConcatWs:
        case ScalarId::Left: case ScalarId::Right: case ScalarId::Reverse:
        case ScalarId::Lpad: case ScalarId::Rpad: case ScalarId::Replace:
        case ScalarId::Repeat: case ScalarId::Instr: case ScalarId::Hex:
        case ScalarId::EncodeUtf8: case ScalarId::DecodeUtf8: case ScalarId::Bin: case ScalarId::Unhex:
        case ScalarId::MakeDate: case ScalarId::FullMatch:
        case ScalarId::Trim: case ScalarId::Ltrim: case ScalarId::Rtrim:
            throw std::invalid_argument("missing scalar argument mapping");
        }
        return restored;
    }
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&function);
    if (!native) throw std::invalid_argument("unported native scalar function definition provider");
    if (native->grouping()) {
        auto current = prepare_native_grouping_key(connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(native->argument_type().native_type,0));
        if (!current.requires_representative)
            throw std::invalid_argument("Native grouping binding environment changed; rebind the planned key");
        const auto snapshot = snapshot_native_expression(connection,*current.key);
        if (snapshot.payload != native->snapshot().payload || snapshot.build != native->snapshot().build ||
            !snapshot.same_dialect(native->snapshot()))
            throw std::invalid_argument("Native grouping binding environment changed; rebind the planned key");
    }
    return restore_native_expression(connection,native->snapshot());
}
duckdb::unique_ptr<duckdb::Expression> restore_native_callable(duckdb::Connection &connection, const catalyst::NativeScalarCallable &callable) {
    return restore_native_scalar_function(connection,callable);
}
} // namespace lemo
