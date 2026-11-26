#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <functional>
#include <stdexcept>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/lambda_functions.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/function/scalar/list_functions.hpp>
#include <core_functions/scalar/list_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>

namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
using Native = d::unique_ptr<d::Expression>;
using Arguments = d::vector<Native>;
using Types = std::vector<c::AnnotatedType>;
using Patterns = c::MultiLikeBase::Patterns;

std::string default_collation(d::Connection &connection) {
    std::string result;
    connection.context->RunFunctionInTransaction([&] {
        result = d::Settings::Get<d::DefaultCollationSetting>(*connection.context);
    });
    return result;
}
void require_plain(d::Connection &connection, const Types &types) {
    if (!default_collation(connection).empty())
        throw std::invalid_argument("Like requires an empty default collation");
    for (const auto &type : types) {
        if (type.annotations || type.native_type.HasAlias() ||
            !type.native_type.EqualsIncludingCollation(d::LogicalType::VARCHAR))
            throw std::invalid_argument("Like native qualification requires plain VARCHAR inputs without annotations");
    }
}
Types input_types(const c::Expression &expression) {
    if (!expression.children_resolved()) throw std::invalid_argument("Like requires resolved children");
    Types result;
    for (const auto &child : expression.children()) result.emplace_back(child->data_type(), child->type_annotations());
    return result;
}
Native slot(const d::LogicalType &type, d::idx_t index) {
    return d::make_uniq<d::BoundReferenceExpression>(type, index);
}
Native boolean(std::optional<bool> value) {
    return d::make_uniq<d::BoundConstantExpression>(value ? d::Value::BOOLEAN(*value) : d::Value(d::LogicalType::BOOLEAN));
}

// Only the fixed engine's system catalog supplies the primitive builders.
// User schemas/temporary macros do not participate in this internal binding.
Native builtin(d::Connection &connection, const char *name, Arguments arguments) {
    Native result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier(name)));
        if (!entry.internal) throw std::invalid_argument("Like requires an internal native builtin");
        const auto check_function = [&](const d::ScalarFunction &expected, d::idx_t offset) {
            const auto &actual = entry.functions.GetFunctionByOffset(offset);
            if (!(actual->GetCallbacks() == expected.GetCallbacks()) ||
                !(actual->GetProperties() == expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
                throw std::invalid_argument("Like requires the fixed native builtin before binding");
        };
        const auto check_family = [&](d::ScalarFunctionSet expected) {
            if (entry.functions.Size() != expected.Size())
                throw std::invalid_argument("Like native builtin overload family changed");
            for (d::idx_t i = 0; i < expected.Size(); ++i)
                check_function(*expected.GetFunctionByOffset(i), i);
        };
        const std::string function_name(name);
        if (function_name == "list_value") check_family(d::ListValueFun::GetFunctions());
        else if (function_name == "list_extract") check_family(d::ListExtractFun::GetFunctions());
        else {
            if (entry.functions.Size() != 1)
                throw std::invalid_argument("Like native builtin overload family changed");
            if (function_name == "list_transform") check_function(d::ListTransformFun::GetFunction(), 0);
            else if (function_name == "like_escape") check_function(d::LikeEscapeFun::GetFunction(), 0);
            else if (function_name == "not_like_escape") check_function(d::NotLikeEscapeFun::GetFunction(), 0);
            else throw std::logic_error("Unknown Like native primitive");
        }
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        result = binder.BindScalarFunction(entry, std::move(arguments), error);
        if (!result) error.Throw();
    });
    return result;
}
Native like_call(d::Connection &connection, Native input, Native pattern, char16_t escape, bool negated = false) {
    if (escape > 0x7f) throw std::invalid_argument("Like native escape qualification currently requires ASCII");
    Arguments arguments;
    arguments.push_back(std::move(input));
    arguments.push_back(std::move(pattern));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(std::string(1, static_cast<char>(escape)))));
    // Pin this kernel before executing a catalog bind callback. Its native
    // value/error semantics are intentionally DuckDB's, not Java regex eval.
    const auto expected = negated ? d::NotLikeEscapeFun::GetFunction() : d::LikeEscapeFun::GetFunction();
    auto result = builtin(connection, negated ? "not_like_escape" : "like_escape", std::move(arguments));
    const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(result.get());
    if (!function || function->GetChildren().size() != 3 ||
        !result->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN) ||
        !(function->Function().GetCallbacks() == expected.GetCallbacks()) ||
        !(function->Function().GetProperties() == expected.GetProperties()))
        throw std::invalid_argument("Like native kernel differs from fixed builtin");
    return result;
}
Native single_template(d::Connection &connection, const Types &types, char16_t escape) {
    require_plain(connection, types);
    if (types.size() != 2) throw std::invalid_argument("Like native input arity");
    return like_call(connection, slot(types[0].native_type, 0), slot(types[1].native_type, 1), escape);
}
bool matches_all(const c::MultiLikeBase &expression) {
    if (dynamic_cast<const c::LikeAll *>(&expression) || dynamic_cast<const c::NotLikeAll *>(&expression)) return true;
    if (dynamic_cast<const c::LikeAny *>(&expression) || dynamic_cast<const c::NotLikeAny *>(&expression)) return false;
    throw std::invalid_argument("MultiLike requires one of the four permanent native families");
}
Native multi_template(d::Connection &connection, const Types &types, const Patterns &patterns, bool all, bool negated) {
    require_plain(connection, types);
    if (types.size() != 1) throw std::invalid_argument("MultiLike native input arity");
    // The lambda's ref0 is scoped to the singleton list element. The external
    // input expression occurs only in list_value(ref0), once per input row.
    Arguments terms;
    for (const auto &pattern : patterns) {
        terms.push_back(pattern ? like_call(connection, slot(types[0].native_type, 0),
            d::make_uniq<d::BoundConstantExpression>(d::Value(*pattern)), u'\\', negated) : boolean({}));
    }
    Native body;
    if (terms.empty()) body = boolean(all);
    else body = d::BoundConjunctionExpression::Create(all ? d::ExpressionType::CONJUNCTION_AND :
        d::ExpressionType::CONJUNCTION_OR, std::move(terms));
    auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
    is_null->GetChildrenMutable().push_back(slot(types[0].native_type, 0));
    auto guarded = d::make_uniq<d::BoundCaseExpression>(std::move(is_null), boolean({}), std::move(body));
    auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA,
        std::move(guarded), 1);
    Arguments singleton_arguments;
    singleton_arguments.push_back(slot(types[0].native_type, 0));
    auto singleton = builtin(connection, "list_value", std::move(singleton_arguments));
    if (!singleton->GetReturnType().EqualsIncludingCollation(d::LogicalType::LIST(types[0].native_type)))
        throw std::invalid_argument("MultiLike native singleton type changed");
    Arguments transform_arguments;
    transform_arguments.push_back(std::move(singleton));
    transform_arguments.push_back(std::move(lambda));
    auto transformed = builtin(connection, "list_transform", std::move(transform_arguments));
    const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(transformed.get());
    if (!function || !(function->Function().GetCallbacks() == d::ListTransformFun::GetFunction().GetCallbacks()) ||
        !dynamic_cast<const d::LambdaFunctionData *>(function->BindInfo().get()) ||
        !transformed->GetReturnType().EqualsIncludingCollation(d::LogicalType::LIST(d::LogicalType::BOOLEAN)))
        throw std::invalid_argument("MultiLike requires the native list_transform lambda mechanism");
    Arguments extract_arguments;
    extract_arguments.push_back(std::move(transformed));
    extract_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto result = builtin(connection, "list_extract", std::move(extract_arguments));
    if (!result->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("MultiLike native result is not BOOLEAN");
    return result;
}

bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.payload == b.payload &&
        a.dialect_compatibility_mode == b.dialect_compatibility_mode &&
        a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable == b.properties.foldable &&
        a.properties.consistent == b.properties.consistent && a.properties.volatile_expression == b.properties.volatile_expression &&
        a.properties.can_throw == b.properties.can_throw;
}
bool same_kernels(const d::Expression &a, const d::Expression &b) {
    if (a.GetExpressionClass() != b.GetExpressionClass() || !a.Equals(b) ||
        !a.GetReturnType().EqualsIncludingCollation(b.GetReturnType())) return false;
    const auto *af = dynamic_cast<const d::BoundFunctionExpression *>(&a);
    const auto *bf = dynamic_cast<const d::BoundFunctionExpression *>(&b);
    if (bool(af) != bool(bf)) return false;
    if (af) {
        if (!(af->Function().GetCallbacks() == bf->Function().GetCallbacks()) ||
            !(af->Function().GetProperties() == bf->Function().GetProperties())) return false;
        if (bool(af->BindInfo()) != bool(bf->BindInfo())) return false;
        if (af->BindInfo() && !af->BindInfo()->Equals(*bf->BindInfo())) return false;
        const auto *al = dynamic_cast<const d::LambdaFunctionData *>(af->BindInfo().get());
        const auto *bl = dynamic_cast<const d::LambdaFunctionData *>(bf->BindInfo().get());
        if (bool(al) != bool(bl)) return false;
        if (al) {
            const auto ae = al->GetLambdaExpression(), be = bl->GetLambdaExpression();
            if (bool(ae) != bool(be) || (ae && !same_kernels(*ae, *be))) return false;
        }
    }
    const auto *al = dynamic_cast<const d::BoundLambdaExpression *>(&a);
    const auto *bl = dynamic_cast<const d::BoundLambdaExpression *>(&b);
    if (bool(al) != bool(bl)) return false;
    if (al) {
        if (al->ParameterCount() != bl->ParameterCount() || bool(al->LambdaExpr()) != bool(bl->LambdaExpr()) ||
            al->Captures().size() != bl->Captures().size()) return false;
        if (al->LambdaExpr() && !same_kernels(*al->LambdaExpr(), *bl->LambdaExpr())) return false;
        for (size_t i = 0; i < al->Captures().size(); ++i)
            if (!same_kernels(*al->Captures()[i], *bl->Captures()[i])) return false;
    }
    // The ordinary iterator deliberately leaves lambda-local references alone.
    // Kernel verification above explicitly enters both persisted body copies.
    std::vector<const d::Expression *> left, right;
    d::ExpressionIterator::EnumerateChildren(a, [&](const auto &child) { left.push_back(&child); });
    d::ExpressionIterator::EnumerateChildren(b, [&](const auto &child) { right.push_back(&child); });
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!same_kernels(*left[i], *right[i])) return false;
    return true;
}

class LikeDefinition final : public c::NativeLikeDefinition {
    using Fields = c::PlanningFields<c::QualifiedNative<Types>, char16_t, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<LikeDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, Types arguments, char16_t escape, NativeExpressionSnapshot snapshot) {
        auto value_0 = c::qualify_native(std::move(arguments));
        auto value_1 = escape;
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = std::string("like_escape");
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4)))};
    }
public:
    LikeDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeLikeDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeLikeDefinition::Trace(v); fields_.Trace(v); }
    char16_t escape_char() const override { return stored_escape(); }
    Types input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool result_nullable() const override { return false; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    // Fixed like_escape can throw for malformed dynamic patterns even when
    // the builtin's metadata does not mark that path fallible.
    bool throwable() const override { return true; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition = dynamic_cast<const LikeDefinition *>(&other);
        return definition && stored_escape() == definition->stored_escape() && stored_arguments() == definition->stored_arguments() &&
            stored_result() == definition->stored_result() && same_snapshot(stored_snapshot(), definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload) ^ std::hash<char16_t>{}(stored_escape()); }
    Native restore(d::Connection &connection) const {
        auto current = single_template(connection, stored_arguments(), stored_escape());
        if (!same_snapshot(stored_snapshot(), snapshot_native_expression(connection, *current)))
            throw std::invalid_argument("Like native binding environment changed");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (!same_kernels(*current, *restored)) throw std::invalid_argument("Like native kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const Types &stored_arguments() const { return fields_.get<0>().get(); }
    const char16_t &stored_escape() const { return fields_.get<1>(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const std::string &stored_name() const { return fields_.get<4>(); }

};
class MultiDefinition final : public c::NativeMultiLikeDefinition {
    using Fields = c::PlanningFields<c::QualifiedNative<Types>, Patterns, bool, bool, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<MultiDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, Types arguments, Patterns patterns, bool all, bool negated, NativeExpressionSnapshot snapshot) {
        auto value_0 = c::qualify_native(std::move(arguments));
        auto value_1 = std::move(patterns);
        auto value_2 = all;
        auto value_3 = negated;
        auto value_4 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_5 = c::qualify_native(std::move(snapshot));
        auto value_6 = std::string("multi_like");
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6)))};
    }
public:
    MultiDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeMultiLikeDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeMultiLikeDefinition::Trace(v); fields_.Trace(v); }
    const Patterns &patterns() const override { return stored_patterns(); }
    bool matches_all() const override { return stored_all(); }
    bool is_not_specified() const override { return stored_negated(); }
    Types input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool result_nullable() const override { return true; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return true; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition = dynamic_cast<const MultiDefinition *>(&other);
        return definition && stored_patterns() == definition->stored_patterns() && stored_arguments() == definition->stored_arguments() &&
            stored_all() == definition->stored_all() && stored_negated() == definition->stored_negated() && stored_result() == definition->stored_result() &&
            same_snapshot(stored_snapshot(), definition->stored_snapshot());
    }
    size_t hash_code() const override {
        return std::hash<std::string>{}(stored_snapshot().payload) ^ (size_t(stored_all()) << 1) ^ size_t(stored_negated());
    }
    Native restore(d::Connection &connection) const {
        auto current = multi_template(connection, stored_arguments(), stored_patterns(), stored_all(), stored_negated());
        if (!same_snapshot(stored_snapshot(), snapshot_native_expression(connection, *current)))
            throw std::invalid_argument("MultiLike native binding environment changed");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (!same_kernels(*current, *restored)) throw std::invalid_argument("MultiLike native kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const Types &stored_arguments() const { return fields_.get<0>().get(); }
    const Patterns &stored_patterns() const { return fields_.get<1>(); }
    const bool &stored_all() const { return fields_.get<2>(); }
    const bool &stored_negated() const { return fields_.get<3>(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<4>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<5>().get(); }
    const std::string &stored_name() const { return fields_.get<6>(); }

};
} // namespace

execution::PlanningBorrow<const c::Like> bind_native_like(d::Connection &connection, const execution::PlanningBorrow<const c::Like> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("Like requires a nonnull expression");
    auto arguments = input_types(*expression);
    auto native = single_template(connection, arguments, expression->escape_char());
    return expression->with_native_definition(c::NodeFactory<LikeDefinition>::make(access, std::move(arguments),
        expression->escape_char(), snapshot_native_expression(connection, *native)));
}
execution::PlanningBorrow<const c::MultiLikeBase> bind_native_multi_like(d::Connection &connection,
    const execution::PlanningBorrow<const c::MultiLikeBase> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("MultiLike requires a nonnull expression");
    auto arguments = input_types(*expression);
    const bool all = matches_all(*expression);
    auto native = multi_template(connection, arguments, expression->patterns(), all, expression->is_not_specified());
    return expression->with_native_definition(c::NodeFactory<MultiDefinition>::make(access, std::move(arguments),
        expression->patterns(), all, expression->is_not_specified(), snapshot_native_expression(connection, *native)));
}
Native restore_native_like(d::Connection &connection, const c::Like &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const LikeDefinition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("Like requires a valid native definition provider");
    return definition->restore(connection);
}
Native restore_native_multi_like(d::Connection &connection, const c::MultiLikeBase &expression) {
    (void)matches_all(expression);
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const MultiDefinition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("MultiLike requires a valid native definition provider");
    return definition->restore(connection);
}
} // namespace lemo
