#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <functional>
#include <cstring>
#include <cstdint>
#include <limits>
#include <core_functions/scalar/math_functions.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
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
static_assert(sizeof(float) == sizeof(uint32_t) && std::numeric_limits<float>::is_iec559,
    "NormalizeNaNAndZero requires IEEE binary32");
static_assert(sizeof(double) == sizeof(uint64_t) && std::numeric_limits<double>::is_iec559,
    "NormalizeNaNAndZero requires IEEE binary64");


Types input_types(const c::Expression &expression) {
    if (!expression.children_resolved()) throw std::invalid_argument("NormalizeNaNAndZero requires resolved child");
    Types result;
    for (const auto &child : expression.children()) result.emplace_back(child->data_type(), child->type_annotations());
    if (result.size() != 1 || result[0].annotations || result[0].native_type.HasAlias() ||
        !(result[0].native_type.EqualsIncludingCollation(d::LogicalType::FLOAT) ||
          result[0].native_type.EqualsIncludingCollation(d::LogicalType::DOUBLE)))
        throw std::invalid_argument("NormalizeNaNAndZero requires plain FLOAT or DOUBLE");
    return result;
}
Native slot(const d::LogicalType &type) { return d::make_uniq<d::BoundReferenceExpression>(type, 0); }
Native constant(const d::LogicalType &type, bool nan) {
    if (type == d::LogicalType::FLOAT) {
        uint32_t bits = nan ? 0x7fc00000U : 0U;
        float value; std::memcpy(&value, &bits, sizeof(value));
        return d::make_uniq<d::BoundConstantExpression>(d::Value::FLOAT(value));
    }
    uint64_t bits = nan ? UINT64_C(0x7ff8000000000000) : 0;
    double value; std::memcpy(&value, &bits, sizeof(value));
    return d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(value));
}
Native builtin(d::Connection &connection, const char *name, Arguments arguments) {
    Native result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier(name)));
        if (!entry.internal) throw std::invalid_argument("NormalizeNaNAndZero requires an internal native builtin");
        const auto check_function = [&](const d::ScalarFunction &expected, d::idx_t offset) {
            const auto &actual = entry.functions.GetFunctionByOffset(offset);
            if (!(actual->GetCallbacks() == expected.GetCallbacks()) ||
                !(actual->GetProperties() == expected.GetProperties()) ||
                !actual->GetSignature().IsSameOverload(expected.GetSignature()))
                throw std::invalid_argument("NormalizeNaNAndZero requires the fixed native builtin before binding");
        };
        const auto check_family = [&](d::ScalarFunctionSet expected) {
            if (entry.functions.Size() != expected.Size())
                throw std::invalid_argument("NormalizeNaNAndZero native builtin overload family changed");
            for (d::idx_t i = 0; i < expected.Size(); ++i)
                check_function(*expected.GetFunctionByOffset(i), i);
        };
        const std::string function_name(name);
        if (function_name == "list_value") check_family(d::ListValueFun::GetFunctions());
        else if (function_name == "isnan") check_family(d::IsNanFun::GetFunctions());
        else if (function_name == "list_extract") check_family(d::ListExtractFun::GetFunctions());
        else {
            if (entry.functions.Size() != 1)
                throw std::invalid_argument("NormalizeNaNAndZero native builtin overload family changed");
            if (function_name == "list_transform") check_function(d::ListTransformFun::GetFunction(), 0);
            else throw std::logic_error("Unknown NormalizeNaNAndZero native primitive");
        }
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        result = binder.BindScalarFunction(entry, std::move(arguments), error);
        if (!result) error.Throw();
    });
    return result;
}
Native native_template(d::Connection &connection, const Types &types) {
    const auto &type = types.at(0).native_type;
    Arguments nan_arguments; nan_arguments.push_back(slot(type));
    auto is_nan = builtin(connection, "isnan", std::move(nan_arguments));
    auto is_zero = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL, slot(type), constant(type, false));
    Native zero_case = d::make_uniq<d::BoundCaseExpression>(std::move(is_zero), constant(type, false), slot(type));
    Native body = d::make_uniq<d::BoundCaseExpression>(std::move(is_nan), constant(type, true), std::move(zero_case));
    auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA, std::move(body), 1);
    Arguments singleton; singleton.push_back(slot(type));
    Arguments transform; transform.push_back(builtin(connection, "list_value", std::move(singleton)));
    transform.push_back(std::move(lambda));
    Arguments extract; extract.push_back(builtin(connection, "list_transform", std::move(transform)));
    extract.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto result = builtin(connection, "list_extract", std::move(extract));
    if (!result->GetReturnType().EqualsIncludingCollation(type)) throw std::invalid_argument("NormalizeNaNAndZero result type changed");
    size_t slots = 0;
    std::function<void(const d::Expression &)> visit = [&](const d::Expression &node) {
        if (const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(&node)) {
            if (reference->Index() != 0 || !node.GetReturnType().EqualsIncludingCollation(type))
                throw std::invalid_argument("NormalizeNaNAndZero external slot changed");
            ++slots;
        }
        d::ExpressionIterator::EnumerateChildren(node, [&](const d::Expression &child) { visit(child); });
    };
    visit(*result);
    if (slots != 1) throw std::invalid_argument("NormalizeNaNAndZero requires exactly one external slot");
    return result;
}
// Pinned list_transform.cpp marks every call fallible because an arbitrary
// lambda may throw. This private template has a fixed lambda and one FLOAT or
// DOUBLE slot; inspect that body instead of inheriting the generic flag. Native
// function properties/snapshots remain untouched and are authenticated below.
bool template_can_throw(const d::Expression &expression) {
    if (const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(&expression)) {
        const auto *lambda=dynamic_cast<const d::LambdaFunctionData *>(function->BindInfo().get());
        if (function->Function().GetErrorMode()==d::FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
            const auto transform=d::ListTransformFun::GetFunction();
            const bool fixed_transform=lambda && lambda->GetLambdaExpression() &&
                function->Function().GetCallbacks()==transform.GetCallbacks() &&
                function->Function().GetProperties()==transform.GetProperties();
            // Pinned LIST extraction returns NULL for invalid offsets; its
            // VARCHAR overload can raise Unicode/index errors. Authenticate
            // only the LIST overload at this template's fixed index one.
            auto extracts=d::ListExtractFun::GetFunctions();
            const auto &extract=*extracts.GetFunctionByOffset(0);
            const auto &children=function->GetChildren();
            const auto *index=children.size()==2?dynamic_cast<const d::BoundConstantExpression *>(children[1].get()):nullptr;
            const bool fixed_extract=children.size()==2 && children[0]->GetReturnType().id()==d::LogicalTypeId::LIST &&
                d::ListType::GetChildType(children[0]->GetReturnType()).EqualsIncludingCollation(expression.GetReturnType()) &&
                index && index->GetValue().type()==d::LogicalType::BIGINT && !index->GetValue().IsNull() &&
                index->GetValue().GetValue<int64_t>()==1 &&
                function->Function().GetCallbacks()==extract.GetCallbacks() &&
                function->Function().GetProperties()==extract.GetProperties();
            if (!fixed_transform && !fixed_extract) return true;
        }
        if (lambda && lambda->GetLambdaExpression() && template_can_throw(*lambda->GetLambdaExpression())) return true;
    } else if (expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CASE &&
               expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CONSTANT &&
               expression.GetExpressionClass()!=d::ExpressionClass::BOUND_REF &&
               expression.GetExpressionClass()!=d::ExpressionClass::BOUND_LAMBDA) {
        return expression.CanThrow();
    }
    if (const auto *lambda=dynamic_cast<const d::BoundLambdaExpression *>(&expression)) {
        if (lambda->LambdaExpr() && template_can_throw(*lambda->LambdaExpr())) return true;
        for (const auto &capture:lambda->Captures()) if (template_can_throw(*capture)) return true;
    }
    bool can_throw=false;
    d::ExpressionIterator::EnumerateChildren(expression,[&](const auto &child) {
        can_throw=can_throw || template_can_throw(child);
    });
    return can_throw;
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

class Definition final : public c::NativeNormalizeNaNAndZeroDefinition {
    using Fields = c::PlanningFields<c::QualifiedNative<Types>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, Types arguments, NativeExpressionSnapshot snapshot, bool can_throw) {
        auto value_0 = c::qualify_native(std::move(arguments));
        auto value_1 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_2 = c::qualify_native(std::move(snapshot));
        auto value_3 = std::string("normalize_nan_and_zero");
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), can_throw))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeNormalizeNaNAndZeroDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeNormalizeNaNAndZeroDefinition::Trace(v); fields_.Trace(v); }
    Types input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool result_nullable() const override { return false; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return fields_.get<4>(); }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition = dynamic_cast<const Definition *>(&other);
        return definition && throwable() == definition->throwable() && stored_arguments() == definition->stored_arguments() && stored_result() == definition->stored_result() && same_snapshot(stored_snapshot(), definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload); }
    Native restore(d::Connection &connection) const {
        auto current = native_template(connection, stored_arguments());
        if (template_can_throw(*current)!=throwable())
            throw std::invalid_argument("NormalizeNaNAndZero intrinsic error contract changed");
        if (!same_snapshot(stored_snapshot(), snapshot_native_expression(connection, *current)))
            throw std::invalid_argument("NormalizeNaNAndZero native binding environment changed");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (!same_kernels(*current, *restored)) throw std::invalid_argument("NormalizeNaNAndZero native kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const Types &stored_arguments() const { return fields_.get<0>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<1>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<2>().get(); }
    const std::string &stored_name() const { return fields_.get<3>(); }

};
} // namespace
execution::PlanningBorrow<const c::NormalizeNaNAndZero> bind_native_normalize_nan_and_zero(d::Connection &connection,
    const execution::PlanningBorrow<const c::NormalizeNaNAndZero> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("NormalizeNaNAndZero requires nonnull expression");
    auto arguments = input_types(*expression);
    auto native = native_template(connection, arguments);
    return expression->with_native_definition(c::NodeFactory<Definition>::make(access,
        std::move(arguments), snapshot_native_expression(connection, *native),template_can_throw(*native)));
}
Native restore_native_normalize_nan_and_zero(d::Connection &connection, const c::NormalizeNaNAndZero &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const Definition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("NormalizeNaNAndZero requires a valid native definition provider");
    return definition->restore(connection);
}
} // namespace lemo
