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
#include "cspark/catalyst/analysis/in_type_coercion.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/in.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
AnnotatedType type_of(const Expression::Ptr &e) { return {e->data_type(), e->type_annotations()}; }
void require_complete(const AnnotatedType &type) {
    if (!type.native_type.IsComplete()) throw std::logic_error("native IN coercion returned incomplete common type");
}
}
Expression::Ptr InTypeCoercion::apply(const Expression::Ptr &expression) const {
    if (!expression) throw std::invalid_argument("null InTypeCoercion expression");
    if (const auto *in = dynamic_cast<const InSubquery *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); in && !in->resolved() && in->values().size() == in->query()->plan()->output().size()) {
        if (!wider_two_value()) throw UnsupportedAnalysisPath("InTypeCoercion native pair type service unavailable");
        const auto rhs = in->query()->plan()->output();
        std::vector<std::optional<AnnotatedType>> common;
        for (size_t i = 0; i < rhs.size(); ++i) {
            auto target = wider_two_value()(in->values()[i], rhs[i]);
            if (target) require_complete(*target);
            common.push_back(std::move(target));
        }
        if (std::any_of(common.begin(), common.end(), [](const auto &target) { return !target; })) return expression;
        bool changed = false;
        Project::ProjectList projected;
        Expression::Children values;
        for (size_t i = 0; i < rhs.size(); ++i) {
            const auto &target = *common[i];
            if (!(type_of(rhs[i]) == target)) {
                projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, cast(rhs[i], target.native_type)->with_target_annotations(target.annotations), rhs[i]->name()); }());
                changed = true;
            } else projected.push_back(rhs[i]);
        }
        for (size_t i = 0; i < rhs.size(); ++i) {
            const auto &target = *common[i];
            if (!(type_of(in->values()[i]) == target)) {
                values.push_back(cast(in->values()[i], target.native_type)->with_target_annotations(target.annotations));
                changed = true;
            } else values.push_back(in->values()[i]);
        }
        if (!changed) return expression;
        // Source always adds Project when either side changed, even for LHS-only casts.
        auto query = CurrentAccess::get().cast<const ListQuery>(in->query()->with_new_plan([&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projected), in->query()->plan()); }()));
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<InSubquery>::make(access, std::move(values), std::move(query), in->legacy_in_subquery_nullability()); }();
    }
    if (const auto *in = dynamic_cast<const In *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); in &&
        [&] { const auto planning_range_0 = in->list(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [&](const auto &item) { return !(type_of(item) == type_of(in->value())); }); }()) {
        if (!wider_common_value()) throw UnsupportedAnalysisPath("InTypeCoercion native common type service unavailable");
        const auto target = wider_common_value()(in->children().to_vector());
        if (!target) return expression;
        require_complete(*target);
        Expression::Children children;
        // Unlike If/CaseWhen, the source wraps every operand, including same-type children.
        for (const auto &child : in->children()) children.push_back(cast(child, target->native_type)->with_target_annotations(target->annotations));
        return in->with_new_children(std::move(children));
    }
    return expression;
}
Expression::Rule InConversion::transform() const {
    return [helper = helper()](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        if (!expression->children_resolved()) return {};
        auto result = helper->apply(expression);
        return result == expression ? std::nullopt : std::optional<Expression::Ptr>(std::move(result));
    };
}
} // namespace cspark::catalyst
