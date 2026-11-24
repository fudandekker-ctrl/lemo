/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/binary_operator.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
namespace {
bool can_handle_type_coercion(const AnnotatedType &left, const AnnotatedType &right) {
    using Id = duckdb::LogicalTypeId;
    const auto l = left.native_type.id(), r = right.native_type.id();
    if ((l == Id::DECIMAL && r == Id::SQLNULL) || (l == Id::SQLNULL && r == Id::DECIMAL)) return true;
    return l != Id::DECIMAL && r != Id::DECIMAL && !(left == right);
}
}
Expression::Ptr ImplicitTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null implicit type coercion expression");
    if (const auto *binary = dynamic_cast<const BinaryOperator *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const AnnotatedType left(binary->left()->data_type(), binary->left()->type_annotations());
        const AnnotatedType right(binary->right()->data_type(), binary->right()->type_annotations());
        if (can_handle_type_coercion(left, right)) {
            if (!common_value()) throw UnsupportedAnalysisPath("ImplicitTypeCoercion native common-type service unavailable");
            const auto common = common_value()(left, right);
            if (!common) return expression;
            if (!common->native_type.IsComplete()) throw std::logic_error("native common-type service returned incomplete type");
            if (!binary->input_type().accepts_type(common->native_type)) return expression;
            const auto convert = [&](const Expression::Ptr &child, const AnnotatedType &type) -> Expression::Ptr {
                if (type == *common) return child;
                return cast(child, common->native_type)->with_target_annotations(common->annotations);
            };
            return expression->with_new_children({convert(binary->left(), left), convert(binary->right(), right)});
        }
    }
    const auto *expected = dynamic_cast<const ExpectsInputTypes *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    if (!expected) return expression;
    const auto types = expected->input_types();
    if (types.empty()) return expression;
    const auto original_children = expression->children();
    Expression::Children children(original_children.begin(), original_children.end());
    // TreeNode.withNewChildren also rejects source zip truncation for malformed
    // arity. Never discard extra arguments to make a descriptor resolve.
    if (types.size() != children.size()) throw std::invalid_argument("implicit coercion input requirement arity differs");
    if (dynamic_cast<const ImplicitCastInputTypes *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (!implicit_value()) throw UnsupportedAnalysisPath("ImplicitTypeCoercion native implicit-cast service unavailable");
        for (size_t i = 0; i < children.size(); ++i) {
            const auto replacement = implicit_value()(children[i], types[i]);
            if (!replacement) continue;
            if (!*replacement) throw std::logic_error("native implicit cast returned null expression");
            if ((*replacement)->fast_equals(*children[i])) continue;
            const auto *converted = dynamic_cast<const Cast *>(&**replacement);
            if (!converted || !converted->child()->fast_equals(*children[i]) || converted->mode() != CastMode::Native ||
                !converted->resolved() || !converted->binding_matches_input() || !types[i].accepts_type(converted->data_type()))
                throw std::logic_error("native implicit cast returned an incompatible descriptor");
            children[i] = *replacement;
        }
    } else {
        for (size_t i = 0; i < children.size(); ++i) {
            if (children[i]->data_type().id() != duckdb::LogicalTypeId::SQLNULL || types[i].accepts_type(children[i]->data_type())) continue;
            if (!concrete_value()) throw UnsupportedAnalysisPath("ImplicitTypeCoercion native default-concrete-type service unavailable");
            const auto target = concrete_value()(types[i]);
            if (!target.native_type.IsComplete() || !types[i].accepts_type(target.native_type))
                throw std::logic_error("native default concrete type violates the input requirement");
            children[i] = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(target.native_type), target.annotations); }();
        }
    }
    return expression->with_new_children(std::move(children));
}
Expression::Rule ImplicitTypeCasts::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
