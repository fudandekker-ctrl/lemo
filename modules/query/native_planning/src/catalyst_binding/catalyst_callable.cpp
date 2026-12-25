#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include "numeric_resolution.hpp"
#include <variant>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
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
void qualify_like_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::LikeEscapeFun::GetFunction();
    if(!function || function->GetChildren().size()!=3 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()))
        throw std::invalid_argument("LIKE callable differs from the fixed native builtin");
    for(size_t i=0;i<3;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("LIKE callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> like_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=3)throw std::invalid_argument("LIKE callable requires three inputs");
    for(const auto &argument:arguments)
        if(argument.annotations || !argument.native_type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("LIKE callable requires plain VARCHAR inputs");
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        if(!duckdb::Settings::Get<duckdb::DefaultCollationSetting>(*connection.context).empty())
            throw std::invalid_argument("LIKE callable requires an empty default collation");
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("like_escape")));
        const auto expected=duckdb::LikeEscapeFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("LIKE callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
            !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("LIKE callable requires the fixed native builtin");
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
        for(size_t i=0;i<3;++i)slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type,i));
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(slots),error);if(!expression)error.Throw();
    });
    qualify_like_template(*expression);return expression;
}
void qualify_substring_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::SubstringFun::GetFunctions().GetFunctionByOffset(0);
    if(!function || function->GetChildren().size()!=3 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected->GetCallbacks()) ||
        !(function->Function().GetProperties()==expected->GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected->GetSignature()))
        throw std::invalid_argument("Substring callable differs from the fixed native builtin");
    for(size_t i=0;i<3;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Substring callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> substring_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=3)throw std::invalid_argument("Substring callable requires three inputs");
    for(size_t i=0;i<3;++i)
        if(arguments[i].annotations || !arguments[i].native_type.EqualsIncludingCollation(
                i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT))
            throw std::invalid_argument("Substring callable requires plain VARCHAR/BIGINT/BIGINT inputs");
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        if(!duckdb::Settings::Get<duckdb::DefaultCollationSetting>(*connection.context).empty())
            throw std::invalid_argument("Substring callable requires an empty default collation");
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("substring")));
        const auto expected=duckdb::SubstringFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("Substring callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("Substring callable requires the fixed native builtin");
        }
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
        for(size_t i=0;i<3;++i)slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type,i));
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(slots),error);if(!expression)error.Throw();
    });
    qualify_substring_template(*expression);return expression;
}
void qualify_repeat_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::RepeatFun::GetFunctions().GetFunctionByOffset(0);
    if(!function || function->GetChildren().size()!=2 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected->GetCallbacks()) ||
        !(function->Function().GetProperties()==expected->GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected->GetSignature()))
        throw std::invalid_argument("Repeat callable differs from the fixed native builtin");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Repeat callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_repeat_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("repeat")));
        const auto expected=duckdb::RepeatFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("REPEAT callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("REPEAT callable requires the fixed native builtin");
        }
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> repeat_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=2)throw std::invalid_argument("REPEAT callable requires two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<2;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT))
            throw std::invalid_argument("REPEAT callable requires plain VARCHAR/BIGINT inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_repeat_arguments(connection,std::move(slots));
    qualify_repeat_template(*expression);return expression;
}
void qualify_instr_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::InstrFun::GetFunction();
    if(!function || function->GetChildren().size()!=2 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::BIGINT) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Instr callable differs from the fixed native builtin");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Instr callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_instr_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("strpos")));
        const auto expected=duckdb::InstrFun::GetFunction();
        if(!duckdb::Settings::Get<duckdb::DefaultCollationSetting>(*connection.context).empty())
            throw std::invalid_argument("INSTR callable requires an empty default collation");
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("INSTR callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("INSTR callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> instr_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=2)throw std::invalid_argument("INSTR callable requires two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<2;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("INSTR callable requires plain VARCHAR/VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_instr_arguments(connection,std::move(slots));
    qualify_instr_template(*expression);return expression;
}
void qualify_replace_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::ReplaceFun::GetFunction();
    if(!function || function->GetChildren().size()!=3 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Replace callable differs from the fixed native builtin");
    for(size_t i=0;i<3;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Replace callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_replace_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("replace")));
        const auto expected=duckdb::ReplaceFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("REPLACE callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("REPLACE callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> replace_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=3)throw std::invalid_argument("REPLACE callable requires three inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<3;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("REPLACE callable requires plain VARCHAR/VARCHAR/VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_replace_arguments(connection,std::move(slots));
    qualify_replace_template(*expression);return expression;
}
void qualify_trim_template(const duckdb::Expression &expression, size_t inputs, bool fixed_space) {
    if ((inputs != 1 && inputs != 2) || (fixed_space && inputs != 1))
        throw std::invalid_argument("TRIM callable invalid logical arity");
    const auto arity = inputs + size_t(fixed_space);
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::TrimFun::GetFunctions().GetFunctionByOffset(arity-1);
    if(!function || function->GetChildren().size()!=arity || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected->GetCallbacks()) ||
        !(function->Function().GetProperties()==expected->GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected->GetSignature()))
        throw std::invalid_argument("Trim callable differs from the fixed native builtin");
    if (fixed_space) {
        const auto *set = dynamic_cast<const duckdb::BoundConstantExpression *>(function->GetChildren()[1].get());
        if (!set || !set->GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
                set->GetValue().IsNull() || set->GetValue().GetValue<std::string>() != " ")
            throw std::invalid_argument("TRIM callable fixed space changed");
    }
    for(size_t i=0;i<inputs;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Trim callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_trim_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("trim")));
        const auto expected=duckdb::TrimFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("TRIM callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                    !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("TRIM callable requires the fixed native builtin");
        }
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
template<bool FixedSpace>
duckdb::unique_ptr<duckdb::Expression> trim_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=1 && arguments.size()!=2)throw std::invalid_argument("TRIM callable requires one or two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<arguments.size();++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("TRIM callable requires plain VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    // PostgreSQL 17.4 btrim1 supplies U+0020 to dotrim. Only the physical
    // expression gains a constant. An explicit second input is always a slot.
    if constexpr (FixedSpace)
        slots.push_back(duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value(" ")));
    auto expression = bind_trim_arguments(connection, std::move(slots));
    qualify_trim_template(*expression, arguments.size(), FixedSpace);
    return expression;
}
void qualify_ltrim_template(const duckdb::Expression &expression,size_t arity) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::LtrimFun::GetFunctions().GetFunctionByOffset(arity-1);
    if(!function || function->GetChildren().size()!=arity || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected->GetCallbacks()) ||
        !(function->Function().GetProperties()==expected->GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected->GetSignature()))
        throw std::invalid_argument("Ltrim callable differs from the fixed native builtin");
    for(size_t i=0;i<arity;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Ltrim callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_ltrim_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("ltrim")));
        const auto expected=duckdb::LtrimFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("LTRIM callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                    !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("LTRIM callable requires the fixed native builtin");
        }
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> ltrim_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=1 && arguments.size()!=2)throw std::invalid_argument("LTRIM callable requires one or two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<arguments.size();++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("LTRIM callable requires plain VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_ltrim_arguments(connection,std::move(slots));
    qualify_ltrim_template(*expression,arguments.size());return expression;
}
void qualify_rtrim_template(const duckdb::Expression &expression,size_t arity) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::RtrimFun::GetFunctions().GetFunctionByOffset(arity-1);
    if(!function || function->GetChildren().size()!=arity || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected->GetCallbacks()) ||
        !(function->Function().GetProperties()==expected->GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected->GetSignature()))
        throw std::invalid_argument("Rtrim callable differs from the fixed native builtin");
    for(size_t i=0;i<arity;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Rtrim callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_rtrim_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("rtrim")));
        const auto expected=duckdb::RtrimFun::GetFunctions();
        if(!entry.internal || entry.functions.Size()!=expected.functions.size())throw std::invalid_argument("RTRIM callable builtin family changed");
        for(size_t i=0;i<expected.functions.size();++i) {
            const auto &actual=entry.functions.GetFunctionByOffset(i);const auto &fixed=expected.GetFunctionByOffset(i);
            if(!(actual->GetCallbacks()==fixed->GetCallbacks()) || !(actual->GetProperties()==fixed->GetProperties()) ||
                    !actual->GetSignature().IsSameOverload(fixed->GetSignature()))
                throw std::invalid_argument("RTRIM callable requires the fixed native builtin");
        }
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> rtrim_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=1 && arguments.size()!=2)throw std::invalid_argument("RTRIM callable requires one or two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<arguments.size();++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("RTRIM callable requires plain VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_rtrim_arguments(connection,std::move(slots));
    qualify_rtrim_template(*expression,arguments.size());return expression;
}
void qualify_lpad_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::LpadFun::GetFunction();
    if(!function || function->GetChildren().size()!=3 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Lpad callable differs from the fixed native builtin");
    for(size_t i=0;i<3;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==1?duckdb::LogicalType::INTEGER:duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Lpad callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_lpad_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("lpad")));
        const auto expected=duckdb::LpadFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("LPAD callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("LPAD callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> lpad_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=3)throw std::invalid_argument("LPAD callable requires three inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<3;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(i==1?duckdb::LogicalType::INTEGER:duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("LPAD callable requires plain VARCHAR/INTEGER/VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_lpad_arguments(connection,std::move(slots));
    qualify_lpad_template(*expression);return expression;
}
void qualify_rpad_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::RpadFun::GetFunction();
    if(!function || function->GetChildren().size()!=3 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Rpad callable differs from the fixed native builtin");
    for(size_t i=0;i<3;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==1?duckdb::LogicalType::INTEGER:duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Rpad callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_rpad_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("rpad")));
        const auto expected=duckdb::RpadFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("RPAD callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("RPAD callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> rpad_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=3)throw std::invalid_argument("RPAD callable requires three inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<3;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(i==1?duckdb::LogicalType::INTEGER:duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("RPAD callable requires plain VARCHAR/INTEGER/VARCHAR inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_rpad_arguments(connection,std::move(slots));
    qualify_rpad_template(*expression);return expression;
}
void qualify_left_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::LeftFun::GetFunction();
    if(!function || function->GetChildren().size()!=2 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Left callable differs from the fixed native builtin");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Left callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_left_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("left")));
        const auto expected=duckdb::LeftFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("LEFT callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("LEFT callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> left_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=2)throw std::invalid_argument("LEFT callable requires two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<2;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT))
            throw std::invalid_argument("LEFT callable requires plain VARCHAR/BIGINT inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_left_arguments(connection,std::move(slots));
    qualify_left_template(*expression);return expression;
}
void qualify_right_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::RightFun::GetFunction();
    if(!function || function->GetChildren().size()!=2 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Right callable differs from the fixed native builtin");
    for(size_t i=0;i<2;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Right callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_right_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("right")));
        const auto expected=duckdb::RightFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("RIGHT callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("RIGHT callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> right_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=2)throw std::invalid_argument("RIGHT callable requires two inputs");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<2;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(i==0?duckdb::LogicalType::VARCHAR:duckdb::LogicalType::BIGINT))
            throw std::invalid_argument("RIGHT callable requires plain VARCHAR/BIGINT inputs");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_right_arguments(connection,std::move(slots));
    qualify_right_template(*expression);return expression;
}
void qualify_reverse_template(const duckdb::Expression &expression) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::ReverseFun::GetFunction();
    if(!function || function->GetChildren().size()!=1 || function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("Reverse callable differs from the fixed native builtin");
    for(size_t i=0;i<1;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Reverse callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_reverse_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("reverse")));
        const auto expected=duckdb::ReverseFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("REVERSE callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("REVERSE callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> reverse_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()!=1)throw std::invalid_argument("REVERSE callable requires one input");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<1;++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("REVERSE callable requires plain VARCHAR input");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_reverse_arguments(connection,std::move(slots));
    qualify_reverse_template(*expression);return expression;
}
void qualify_concat_ws_template(const duckdb::Expression &expression, size_t arity) {
    const auto *function=dynamic_cast<const duckdb::BoundFunctionExpression *>(&expression);
    const auto expected=duckdb::ConcatWsFun::GetFunction();
    if(!function || function->GetChildren().size()!=arity || !function->BindInfo() ||
        !expression.GetReturnType().EqualsIncludingCollation(duckdb::LogicalType::VARCHAR) ||
        !(function->Function().GetCallbacks()==expected.GetCallbacks()) ||
        !(function->Function().GetProperties()==expected.GetProperties()) ||
        !function->Function().GetDefinition()->GetSignature().IsSameOverload(expected.GetSignature()))
        throw std::invalid_argument("ConcatWs callable differs from the fixed native builtin");
    for(size_t i=0;i<arity;++i) {
        const auto *slot=dynamic_cast<const duckdb::BoundReferenceExpression *>(function->GetChildren()[i].get());
        const auto type=duckdb::LogicalType::VARCHAR;
        if(!slot || slot->Index()!=i || !slot->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("ConcatWs callable argument slot/type changed");
    }
}
duckdb::unique_ptr<duckdb::Expression> bind_concat_ws_arguments(duckdb::Connection &connection,
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    duckdb::unique_ptr<duckdb::Expression> expression;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
            duckdb::QualifiedName(duckdb::Identifier("system"),duckdb::Identifier("main"),duckdb::Identifier("concat_ws")));
        const auto expected=duckdb::ConcatWsFun::GetFunction();
        if(!entry.internal || entry.functions.Size()!=1)throw std::invalid_argument("CONCAT_WS callable builtin family changed");
        const auto &actual=entry.functions.GetFunctionByOffset(0);
        if(!(actual->GetCallbacks()==expected.GetCallbacks()) || !(actual->GetProperties()==expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
            throw std::invalid_argument("CONCAT_WS callable requires the fixed native builtin");
        duckdb::FunctionBinder binder(*connection.context);duckdb::ErrorData error;
        expression=binder.BindScalarFunction(entry,std::move(arguments),error);if(!expression)error.Throw();
    });
    return expression;
}
duckdb::unique_ptr<duckdb::Expression> concat_ws_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    if(arguments.size()<2)throw std::invalid_argument("CONCAT_WS callable requires separator and at least one value");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> slots;
    for(size_t i=0;i<arguments.size();++i) {
        const auto &type=arguments[i].native_type;
        if(arguments[i].annotations || type.HasAlias() || type.HasExtensionInfo() ||
                !type.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR))
            throw std::invalid_argument("CONCAT_WS callable requires plain VARCHAR input");
        slots.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,i));
    }
    auto expression=bind_concat_ws_arguments(connection,std::move(slots));
    qualify_concat_ws_template(*expression,arguments.size());return expression;
}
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
    const auto native = udf::select(extract_ops[0], 2, {binding_detail::udf_dialect(connection)}, extract_providers);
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
NativeScalarKernel trunc_kernel(udf::Dialect dialect, size_t arity, bool frozen) {
    const auto domain = frozen ? udf::Domain::FrozenPrecision :
        arity == 2 ? udf::Domain::RuntimePrecision : udf::Domain::Standard;
    return udf::select(trunc_ops[0], arity, {dialect, domain}, trunc_providers);
}
duckdb::unique_ptr<duckdb::Expression> trunc_template(duckdb::Connection &connection,
        const std::vector<catalyst::AnnotatedType> &types,const duckdb::Value *precision) {
    if(types.empty() || types.size()>2 || !types[0].native_type.IsNumeric() ||
            (types.size()==2 && types[1].native_type!=duckdb::LogicalType::INTEGER))
        throw std::invalid_argument("TRUNC requires numeric input and optional INTEGER precision");
    const auto kernel = trunc_kernel(binding_detail::udf_dialect(connection), types.size(), precision != nullptr);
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

// Persist a typed operation and the selected kernel. A catalog alias only
// changes the lookup spelling, never the semantic identity or policy table.
enum class ScalarId {
    Like, Substring, Round, Repeat, Instr, Replace, Trim,
    Ltrim, Rtrim, Lpad, Rpad, Left, Right, Reverse,
    ConcatWs, Remainder, Divide, IntegralDivide, LambdaIndex, EncodeUtf8, DecodeUtf8,
    Hex, Bin, MakeDate, Unhex, FullMatch, ReverseCodepoints, NormalizeDate,
    FormatDate,
    Count, Mod, Snapshot
};
using Id = ScalarId;
using K = NativeScalarKernel;
using Domain = udf::Domain;
using Type = duckdb::LogicalTypeId;
using TemplateBinder = decltype(&round_template);
using ExpressionBinder = decltype(&codepoint_reverse_template);
struct CatalogResult { Type type; };
struct ScalarProvider {
    const char *name;
    std::variant<TemplateBinder, catalyst::BinaryArithmeticKind, LambdaIndexAdapter, CatalogResult, ExpressionBinder> binder;
    K kernel = K::Template;
    constexpr bool valid_for(Id) const {
        if (!name || !*name) return false;
        if (auto fn = std::get_if<TemplateBinder>(&binder)) return *fn != nullptr;
        if (auto fn = std::get_if<ExpressionBinder>(&binder)) return *fn != nullptr;
        return true;
    }
};
constexpr udf::LogicalUdf<Id> logical_udfs[] = {
    {Id::Like, "LIKE", 3, 3},
    {Id::Substring, "Substring", 3, 3},
    {Id::Round, "ROUND", 2, 2},
    {Id::Repeat, "REPEAT", 2, 2},
    {Id::Instr, "INSTR", 2, 2},
    {Id::Replace, "REPLACE", 3, 3},
    {Id::Trim, "TRIM", 1, 2, udf::domains(Domain::Standard, Domain::ExplicitTrimSet)},
    {Id::Ltrim, "LTRIM", 1, 2},
    {Id::Rtrim, "RTRIM", 1, 2},
    {Id::Lpad, "LPAD", 3, 3},
    {Id::Rpad, "RPAD", 3, 3},
    {Id::Left, "LEFT", 2, 2},
    {Id::Right, "RIGHT", 2, 2},
    {Id::Reverse, "REVERSE", 1, 1},
    {Id::ConcatWs, "CONCAT_WS", 2, SIZE_MAX},
    {Id::Remainder, "REMAINDER", 2, 2},
    {Id::Divide, "DIVIDE", 2, 2},
    {Id::IntegralDivide, "INTEGRAL_DIVIDE", 2, 2},
    {Id::LambdaIndex, "LAMBDA_INDEX", 1, 1, udf::domains(Domain::Int64, Domain::ZeroBasedIndex)},
    {Id::EncodeUtf8, "ENCODE_UTF8", 1, 1, udf::domains(Domain::Text)},
    {Id::DecodeUtf8, "DECODE_UTF8", 1, 1, udf::domains(Domain::Binary)},
    {Id::Hex, "HEX", 1, 1, udf::domains(Domain::Text, Domain::Binary, Domain::Int64)},
    {Id::Bin, "BIN", 1, 1, udf::domains(Domain::Int64)},
    {Id::MakeDate, "MAKE_DATE", 3, 3, udf::domains(Domain::Int64)},
    {Id::Unhex, "UNHEX", 1, 1, udf::domains(Domain::Text)},
    {Id::FullMatch, "REGEXP_FULL_MATCH", 2, 2, udf::domains(Domain::Text)},
    {Id::ReverseCodepoints, "REVERSE_CODEPOINTS", 1, 1},
    {Id::NormalizeDate, "NORMALIZE_DATE_TEXT", 1, 1},
    {Id::FormatDate, "FORMAT_SPARK_DATE", 1, 1},
};
constexpr udf::PhysicalUdf<Id, ScalarProvider> physical_udfs[] = {
    {Id::Like, {"like_escape", like_template}},
    {Id::Substring, {"substring", substring_template}},
    {Id::Round, {"round", round_template, K::RuntimePrecision}},
    {Id::Repeat, {"repeat", repeat_template}},
    {Id::Instr, {"strpos", instr_template}},
    {Id::Replace, {"replace", replace_template}},
    {Id::Trim, {"trim", trim_template<false>}, {Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.both_trim == BothTrimPolicy::UnicodeSpaceSeparator; })}},
    {Id::Trim, {"trim", trim_template<true>, K::Expression}, {Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.both_trim == BothTrimPolicy::AsciiSpace; })}},
    {Id::Trim, {"trim", trim_template<false>}, {Domain::ExplicitTrimSet}},
    {Id::Ltrim, {"ltrim", ltrim_template}},
    {Id::Rtrim, {"rtrim", rtrim_template}},
    {Id::Lpad, {"lpad", lpad_template}},
    {Id::Rpad, {"rpad", rpad_template}},
    {Id::Left, {"left", left_template}},
    {Id::Right, {"right", right_template}},
    {Id::Reverse, {"reverse", reverse_template}},
    {Id::ConcatWs, {"concat_ws", concat_ws_template}},
    {Id::Remainder, {"%", catalyst::BinaryArithmeticKind::Remainder}},
    {Id::Divide, {"/", catalyst::BinaryArithmeticKind::Divide}},
    {Id::IntegralDivide, {"//", catalyst::BinaryArithmeticKind::IntegralDivide}},
    {Id::LambdaIndex, {"CAST", LambdaIndexAdapter::Direct, K::LambdaIndexDirect}, {Domain::ZeroBasedIndex}},
    {Id::LambdaIndex, {"CAST", LambdaIndexAdapter::SubtractOne, K::LambdaIndexSubtractOne},
        {Domain::Int64}},
    {Id::EncodeUtf8, {"encode", CatalogResult{Type::BLOB}, K::Catalog}, {Domain::Text}},
    {Id::DecodeUtf8, {"decode", CatalogResult{Type::VARCHAR}, K::Catalog}, {Domain::Binary}},
    {Id::Hex, {"hex", CatalogResult{Type::VARCHAR}, K::Catalog}, {Domain::Text}},
    {Id::Hex, {"hex", CatalogResult{Type::VARCHAR}, K::Catalog}, {Domain::Binary}},
    {Id::Hex, {"hex", CatalogResult{Type::VARCHAR}, K::Catalog}, {Domain::Int64}},
    {Id::Bin, {"bin", CatalogResult{Type::VARCHAR}, K::Catalog}, {Domain::Int64}},
    {Id::MakeDate, {"make_date", CatalogResult{Type::DATE}, K::Catalog}, {Domain::Int64}},
    {Id::Unhex, {"unhex", CatalogResult{Type::BLOB}, K::Catalog}, {Domain::Text}},
    {Id::FullMatch, {"regexp_full_match", CatalogResult{Type::BOOLEAN}, K::Catalog}, {Domain::Text}},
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
Domain scalar_domain(Id id, const std::vector<catalyst::AnnotatedType> &types) {
    switch (id) {
    case Id::Trim: return types.size() == 2 ? Domain::ExplicitTrimSet : Domain::Standard;
    case Id::EncodeUtf8: case Id::DecodeUtf8: case Id::Hex: case Id::Bin:
    case Id::MakeDate: case Id::Unhex: case Id::FullMatch: case Id::LambdaIndex:
        if (!types.empty()) {
            const auto &first = types.front().native_type;
            for (const auto &type : types)
                if (type.annotations || !type.native_type.EqualsIncludingCollation(first) ||
                    type.native_type.HasAlias() || type.native_type.HasExtensionInfo())
                    throw std::invalid_argument("native UDF requires plain homogeneous slots");
            if (first.EqualsIncludingCollation(duckdb::LogicalType::VARCHAR)) return Domain::Text;
            if (first == duckdb::LogicalType::BLOB) return Domain::Binary;
            if (first == duckdb::LogicalType::BIGINT) return Domain::Int64;
        }
        throw std::invalid_argument("unsupported native UDF input domain");
    default: return Domain::Standard;
    }
}
using ScalarInputs = duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>;
ScalarInputs scalar_inputs(const std::vector<catalyst::AnnotatedType> &arguments) {
    ScalarInputs inputs;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i].native_type.IsComplete()) throw std::invalid_argument("native scalar argument type is incomplete");
        if (arguments[i].annotations) throw std::invalid_argument("native scalar logical type annotations require a qualified provider");
        inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type, i));
    }
    return inputs;
}

struct BoundScalar {
    duckdb::unique_ptr<duckdb::Expression> expression;
    NativeScalarKernel kernel;
    std::string name;
};
BoundScalar resolve_scalar(duckdb::Connection &connection, Id id,
        const std::vector<catalyst::AnnotatedType> &arguments) {
    const auto &logical = logical_udf(id);
    auto domain = scalar_domain(id, arguments);
    // The index supplied by DuckDB is a backend capability, independent
    // of the SQL profile (including unmarked sessions with explicit SET).
    std::optional<NativeLambdaIndex> index;
    if (id == Id::LambdaIndex && domain == Domain::Int64) {
        index = resolve_native_zero_based_lambda_index(connection, 0);
        if (index->adapter == LambdaIndexAdapter::Direct) domain = Domain::ZeroBasedIndex;
    }
    const auto &provider = udf::select(logical, arguments.size(),
        {binding_detail::udf_dialect(connection), domain}, physical_udfs);
    if (auto *adapter = std::get_if<LambdaIndexAdapter>(&provider.binder)) {
        if (!index || index->adapter != *adapter) throw std::invalid_argument("native lambda adapter changed during binding");
        return {std::move(index->expression), provider.kernel, provider.name};
    }
    if (auto *bind = std::get_if<ExpressionBinder>(&provider.binder))
        return {(*bind)(connection), provider.kernel, provider.name};
    const auto *name = id == Id::Mod ? "mod" : provider.name;
    const auto qualified = std::string("main.") + name;
    if (auto *bind = std::get_if<TemplateBinder>(&provider.binder))
        return {(*bind)(connection, arguments), provider.kernel, qualified};
    if (auto *result = std::get_if<CatalogResult>(&provider.binder)) {
        duckdb::unique_ptr<duckdb::Expression> native;
        connection.context->RunFunctionInTransaction([&] {
            auto &entry = duckdb::Catalog::GetEntry<duckdb::ScalarFunctionCatalogEntry>(*connection.context,
                duckdb::QualifiedName("system", "main", duckdb::Identifier(name)));
            if (!entry.internal) throw std::invalid_argument("query UDF requires the native system catalog");
            duckdb::FunctionBinder binder(*connection.context);
            duckdb::ErrorData error;
            native = binder.BindScalarFunction(entry, scalar_inputs(arguments), error);
            if (!native) error.Throw();
        });
        if (!native->GetReturnType().EqualsIncludingCollation(duckdb::LogicalType(result->type)))
            throw std::invalid_argument("native UDF result type changed");
        return {std::move(native), provider.kernel, qualified};
    }
    auto numeric = binding_detail::resolve_numeric_udf(connection,
        std::get<catalyst::BinaryArithmeticKind>(provider.binder), name, scalar_inputs(arguments));
    return {std::move(numeric.expression), numeric.kernel, qualified};
}

class NativeExpressionFunction final : public catalyst::NativeStringSliceDefinition {
    using Fields = catalyst::PlanningFields<catalyst::ExprId, std::string,
        catalyst::QualifiedNative<std::vector<catalyst::AnnotatedType>>, catalyst::QualifiedNative<catalyst::AnnotatedType>,
        catalyst::QualifiedNative<NativeExpressionSnapshot>, ScalarId, NativeScalarKernel>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeExpressionFunction>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, std::string name,
            std::vector<catalyst::AnnotatedType> arguments, NativeExpressionSnapshot snapshot,
            ScalarId implementation = ScalarId::Snapshot,
            NativeScalarKernel kernel = NativeScalarKernel::Template) {
        auto identity = catalyst::ExprId::new_expr_id();
        auto stored_arguments = catalyst::qualify_native(std::move(arguments));
        auto result = catalyst::qualify_native(catalyst::AnnotatedType(snapshot.properties.type));
        auto stored_snapshot = catalyst::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(identity, std::move(name), std::move(stored_arguments), std::move(result), std::move(stored_snapshot), implementation, kernel))};
    }
public:
    NativeExpressionFunction(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept : catalyst::NativeStringSliceDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::NativeScalarFunction::Trace(visitor); fields_.Trace(visitor); }
    std::vector<catalyst::AnnotatedType> input_types() const override { return fields_.get<2>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<3>().get(); }
    const std::string &debug_name() const override { return fields_.get<1>(); }
    NativeScalarKernel kernel() const { return fields_.get<6>(); }
    ScalarId implementation() const { return fields_.get<5>(); }
    std::optional<catalyst::NativeStringSliceKind> slice_kind() const override {
        if (implementation() == ScalarId::Left)return catalyst::NativeStringSliceKind::Left;
        if (implementation() == ScalarId::Right)return catalyst::NativeStringSliceKind::Right;
        return std::nullopt;
    }
    bool deterministic() const override { return fields_.get<4>().get().properties.consistent && !fields_.get<4>().get().properties.volatile_expression; }
    bool throwable() const override { return fields_.get<4>().get().properties.can_throw; }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionFunction *>(&other);
        return native && kernel() == native->kernel() && implementation() == native->implementation() && fields_.get<0>() == native->fields_.get<0>() &&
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
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_intrinsic(duckdb::Connection &connection,
        ScalarId implementation, std::vector<catalyst::AnnotatedType> arguments) {
    auto selected = resolve_scalar(connection, implementation, arguments);
    auto snapshot = snapshot_native_expression(connection, *selected.expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionFunction>::make(access, std::move(selected.name),
        std::move(arguments), std::move(snapshot), implementation, selected.kernel);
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
        return trunc_kernel(snapshot().sql_dialect,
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
            if (entry.logical == logical.id && std::holds_alternative<CatalogResult>(entry.provider.binder))
                return bind_intrinsic(connection, logical.id, std::move(arguments));
    }
    throw std::invalid_argument("unknown query scalar UDF");
}

bool is_native_utf8_encoding_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::EncodeUtf8 &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR)} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::BLOB);
}

bool is_native_utf8_decoding_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::DecodeUtf8 &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{catalyst::AnnotatedType(duckdb::LogicalType::BLOB)} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR);
}

bool is_native_hex_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    if (!native || native->implementation() != ScalarId::Hex ||
        !(native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR))) return false;
    const auto types = native->input_types();
    if (types.size() != 1) return false;
    const auto &input = types.front();
    return input == catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR) ||
        input == catalyst::AnnotatedType(duckdb::LogicalType::BLOB) ||
        input == catalyst::AnnotatedType(duckdb::LogicalType::BIGINT);
}

bool is_native_bin_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    return native && native->implementation() == ScalarId::Bin &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{catalyst::AnnotatedType(duckdb::LogicalType::BIGINT)} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::VARCHAR);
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
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    const catalyst::AnnotatedType integer(duckdb::LogicalType::BIGINT);
    return native && native->implementation() == ScalarId::MakeDate &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{integer, integer, integer} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::DATE);
}

bool is_native_unhex_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    const catalyst::AnnotatedType text(duckdb::LogicalType::VARCHAR);
    return native && native->implementation() == ScalarId::Unhex &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{text} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::BLOB);
}

bool is_native_full_match_function(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionFunction *>(&function);
    const catalyst::AnnotatedType text(duckdb::LogicalType::VARCHAR);
    return native && native->implementation() == ScalarId::FullMatch &&
        native->input_types() == std::vector<catalyst::AnnotatedType>{text, text} &&
        native->result_type() == catalyst::AnnotatedType(duckdb::LogicalType::BOOLEAN);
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
    return bind_intrinsic(connection, ScalarId::Substring, std::move(arguments));
}
bool is_native_substring_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Substring;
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
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_repeat_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Repeat, std::move(arguments));
}
bool is_native_repeat_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Repeat;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_repeat_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_repeat_function(function))throw std::invalid_argument("REPEAT callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("REPEAT callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("REPEAT callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_repeat_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("REPEAT callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=2 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("REPEAT callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("REPEAT callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_instr_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Instr, std::move(arguments));
}
bool is_native_instr_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Instr;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_instr_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_instr_function(function))throw std::invalid_argument("INSTR callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("INSTR callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("INSTR callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_instr_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("INSTR callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=2 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("INSTR callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("INSTR callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_replace_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Replace, std::move(arguments));
}
bool is_native_replace_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Replace;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_replace_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_replace_function(function))throw std::invalid_argument("REPLACE callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("REPLACE callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("REPLACE callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_replace_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("REPLACE callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=3 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("REPLACE callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("REPLACE callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_trim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Trim, std::move(arguments));
}
bool is_native_trim_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Trim;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_trim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_trim_function(function))throw std::invalid_argument("TRIM callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("TRIM callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("TRIM callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    // Preserve the selected overload when rebinding real inputs for native
    // NULL folding. Only the authenticated template can supply an extra child.
    const auto &expected = qualified->Cast<duckdb::BoundFunctionExpression>();
    if (expected.GetChildren().size() > inputs.size())
        native.push_back(expected.GetChildren().back()->Copy());
    auto result=bind_trim_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("TRIM callable result type changed");
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(actual->BindInfo() || actual->GetChildren().size()!=expected.GetChildren().size() ||
                !(actual->Function().GetCallbacks()==expected.Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected.Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected.Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("TRIM callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("TRIM callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_ltrim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Ltrim, std::move(arguments));
}
bool is_native_ltrim_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Ltrim;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_ltrim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_ltrim_function(function))throw std::invalid_argument("LTRIM callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("LTRIM callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("LTRIM callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_ltrim_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("LTRIM callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=inputs.size() ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("LTRIM callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("LTRIM callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rtrim_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Rtrim, std::move(arguments));
}
bool is_native_rtrim_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Rtrim;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_rtrim_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_rtrim_function(function))throw std::invalid_argument("RTRIM callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("RTRIM callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("RTRIM callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_rtrim_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("RTRIM callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=inputs.size() ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("RTRIM callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("RTRIM callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_lpad_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Lpad, std::move(arguments));
}
bool is_native_lpad_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Lpad;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_lpad_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_lpad_function(function))throw std::invalid_argument("LPAD callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("LPAD callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("LPAD callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_lpad_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("LPAD callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=3 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("LPAD callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("LPAD callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_rpad_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Rpad, std::move(arguments));
}
bool is_native_rpad_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Rpad;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_rpad_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_rpad_function(function))throw std::invalid_argument("RPAD callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("RPAD callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("RPAD callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_rpad_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("RPAD callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=3 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("RPAD callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("RPAD callable compiled root changed");
    }
    return result;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_left_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Left, std::move(arguments));
}
bool is_native_left_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Left;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_left_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_left_function(function))throw std::invalid_argument("LEFT callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("LEFT callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("LEFT callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_left_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("LEFT callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=2 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("LEFT callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("LEFT callable compiled root changed");
    }
    return result;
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
    return bind_intrinsic(connection, ScalarId::ConcatWs, std::move(arguments));
}
bool is_native_concat_ws_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::ConcatWs;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_reverse_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Reverse, std::move(arguments));
}
bool is_native_reverse_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Reverse;
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_right_function(duckdb::Connection &connection,
        std::vector<catalyst::AnnotatedType> arguments) {
    return bind_intrinsic(connection, ScalarId::Right, std::move(arguments));
}
bool is_native_right_function(const catalyst::NativeScalarFunction &function) {
    const auto *native=dynamic_cast<const NativeExpressionFunction *>(&function);return native && native->implementation() == ScalarId::Right;
}
duckdb::unique_ptr<duckdb::Expression> compile_native_right_function(duckdb::Connection &connection,
        const catalyst::NativeScalarFunction &function,std::vector<duckdb::unique_ptr<duckdb::Expression>> arguments) {
    if(!is_native_right_function(function))throw std::invalid_argument("RIGHT callable requires its qualified provider");
    auto qualified=restore_native_scalar_function(connection,function);
    const auto inputs=function.input_types();
    if(arguments.size()!=inputs.size())throw std::invalid_argument("RIGHT callable argument arity changed");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> native;
    for(size_t i=0;i<arguments.size();++i) {
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("RIGHT callable argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    auto result=bind_right_arguments(connection,std::move(native));
    if(!result->GetReturnType().EqualsIncludingCollation(function.result_type().native_type))
        throw std::invalid_argument("RIGHT callable result type changed");
    const auto *expected=dynamic_cast<const duckdb::BoundFunctionExpression *>(qualified.get());
    const auto *actual=dynamic_cast<const duckdb::BoundFunctionExpression *>(result.get());
    const auto *constant=dynamic_cast<const duckdb::BoundConstantExpression *>(result.get());
    if(actual) {
        if(!expected || actual->BindInfo() || actual->GetChildren().size()!=2 ||
                !(actual->Function().GetCallbacks()==expected->Function().GetCallbacks()) ||
                !(actual->Function().GetProperties()==expected->Function().GetProperties()) ||
                !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("RIGHT callable compiled kernel changed");
    } else if(!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("RIGHT callable compiled root changed");
    }
    return result;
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
        const auto &logical = logical_udf(implementation);
        const auto types = scalar->input_types();
        auto selected = resolve_scalar(connection, implementation, types);
        const auto &current = selected.expression;
        if (selected.kernel != scalar->kernel() || selected.name != scalar->debug_name() ||
                !binding_detail::same_snapshot(snapshot_native_expression(connection, *current), scalar->snapshot()))
            throw std::invalid_argument(std::string(logical.name) + " callable binding environment changed");
        auto restored = restore_native_expression(connection, scalar->snapshot());
        switch (implementation) {
        case ScalarId::Snapshot:
        case ScalarId::Count:
            throw std::invalid_argument("invalid persisted scalar UDF identity");
        case ScalarId::EncodeUtf8: case ScalarId::DecodeUtf8: case ScalarId::Hex:
        case ScalarId::Bin: case ScalarId::MakeDate: case ScalarId::Unhex: case ScalarId::FullMatch:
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
        case ScalarId::Like: qualify_like_template(*restored); break;
        case ScalarId::Substring: qualify_substring_template(*restored); break;
        case ScalarId::Round: qualify_round_template(*restored, types); break;
        case ScalarId::Repeat: qualify_repeat_template(*restored); break;
        case ScalarId::Instr: qualify_instr_template(*restored); break;
        case ScalarId::Replace: qualify_replace_template(*restored); break;
        case ScalarId::Trim: qualify_trim_template(*restored, types.size(), selected.kernel == K::Expression); break;
        case ScalarId::Ltrim: qualify_ltrim_template(*restored, types.size()); break;
        case ScalarId::Rtrim: qualify_rtrim_template(*restored, types.size()); break;
        case ScalarId::Lpad: qualify_lpad_template(*restored); break;
        case ScalarId::Rpad: qualify_rpad_template(*restored); break;
        case ScalarId::Left: qualify_left_template(*restored); break;
        case ScalarId::Right: qualify_right_template(*restored); break;
        case ScalarId::Reverse: qualify_reverse_template(*restored); break;
        case ScalarId::ConcatWs: {
            qualify_concat_ws_template(*restored, types.size());
            const auto &a = static_cast<const duckdb::BoundFunctionExpression &>(*current);
            const auto &b = static_cast<const duckdb::BoundFunctionExpression &>(*restored);
            if (!a.BindInfo()->Equals(*b.BindInfo())) throw std::invalid_argument("CONCAT_WS callable bind data changed");
            break;
        }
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
