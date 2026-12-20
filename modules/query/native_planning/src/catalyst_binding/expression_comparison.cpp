#include "expression_comparison.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/function/lambda_functions.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <vector>

namespace lemo::binding_detail {
namespace d = duckdb;

bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.payload == b.payload &&
           a.dialect_compatibility_mode == b.dialect_compatibility_mode &&
           a.properties.type.EqualsIncludingCollation(b.properties.type) &&
           a.properties.foldable == b.properties.foldable && a.properties.consistent == b.properties.consistent &&
           a.properties.volatile_expression == b.properties.volatile_expression &&
           a.properties.can_throw == b.properties.can_throw;
}

bool same_string_kernels(const d::Expression &a, const d::Expression &b) {
    if (a.GetExpressionClass() != b.GetExpressionClass() ||
        !a.GetReturnType().EqualsIncludingCollation(b.GetReturnType()))
        return false;
    const auto *af = dynamic_cast<const d::BoundFunctionExpression *>(&a),
               *bf = dynamic_cast<const d::BoundFunctionExpression *>(&b);
    if (bool(af) != bool(bf)) return false;
    if (af && (!(af->Function().GetCallbacks() == bf->Function().GetCallbacks()) ||
               !(af->Function().GetProperties() == bf->Function().GetProperties())))
        return false;
    std::vector<const d::Expression *> left, right;
    d::ExpressionIterator::EnumerateChildren(a, [&](const auto &e) { left.push_back(&e); });
    d::ExpressionIterator::EnumerateChildren(b, [&](const auto &e) { right.push_back(&e); });
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!same_string_kernels(*left[i], *right[i])) return false;
    return true;
}

bool same_bound_kernels(const d::Expression &a, const d::Expression &b) {
    if (a.GetExpressionClass() != b.GetExpressionClass() || !a.Equals(b) ||
        !a.GetReturnType().EqualsIncludingCollation(b.GetReturnType()))
        return false;
    const auto *af = dynamic_cast<const d::BoundFunctionExpression *>(&a);
    const auto *bf = dynamic_cast<const d::BoundFunctionExpression *>(&b);
    if (bool(af) != bool(bf)) return false;
    if (af) {
        if (!(af->Function().GetCallbacks() == bf->Function().GetCallbacks()) ||
            !(af->Function().GetProperties() == bf->Function().GetProperties()))
            return false;
        if (bool(af->BindInfo()) != bool(bf->BindInfo())) return false;
        if (af->BindInfo() && !af->BindInfo()->Equals(*bf->BindInfo())) return false;
        const auto *al = dynamic_cast<const d::LambdaFunctionData *>(af->BindInfo().get());
        const auto *bl = dynamic_cast<const d::LambdaFunctionData *>(bf->BindInfo().get());
        if (bool(al) != bool(bl)) return false;
        if (al) {
            const auto ae = al->GetLambdaExpression(), be = bl->GetLambdaExpression();
            if (bool(ae) != bool(be) || (ae && !same_bound_kernels(*ae, *be))) return false;
        }
    }
    const auto *al = dynamic_cast<const d::BoundLambdaExpression *>(&a);
    const auto *bl = dynamic_cast<const d::BoundLambdaExpression *>(&b);
    if (bool(al) != bool(bl)) return false;
    if (al) {
        if (al->ParameterCount() != bl->ParameterCount() || bool(al->LambdaExpr()) != bool(bl->LambdaExpr()) ||
            al->Captures().size() != bl->Captures().size())
            return false;
        if (al->LambdaExpr() && !same_bound_kernels(*al->LambdaExpr(), *bl->LambdaExpr())) return false;
        for (size_t i = 0; i < al->Captures().size(); ++i)
            if (!same_bound_kernels(*al->Captures()[i], *bl->Captures()[i])) return false;
    }
    // The ordinary iterator deliberately leaves lambda-local references alone.
    // Kernel verification above explicitly enters both persisted body copies.
    std::vector<const d::Expression *> left, right;
    d::ExpressionIterator::EnumerateChildren(a, [&](const auto &child) { left.push_back(&child); });
    d::ExpressionIterator::EnumerateChildren(b, [&](const auto &child) { right.push_back(&child); });
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!same_bound_kernels(*left[i], *right[i])) return false;
    return true;
}
} // namespace lemo::binding_detail
