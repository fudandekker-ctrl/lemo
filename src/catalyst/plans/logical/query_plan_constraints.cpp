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
#include "cspark/catalyst/plans/logical/query_plan_constraints.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"

namespace cspark::catalyst {
namespace {
using Ptr = Expression::Ptr;
bool attribute(const Ptr &expression) { return CurrentAccess::get().cast<const Attribute>(expression) != nullptr; }
bool cast_attribute(const Ptr &expression) {
    const auto cast = CurrentAccess::get().cast<const Cast>(expression);
    return cast && attribute(cast->child());
}
ExpressionSet replace_constraints(const ExpressionSet &constraints, const Ptr &source, const Ptr &destination) {
    return constraints.map([&](const Ptr &expression) {
        return expression->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
            if (node->semantic_equals(*source)) return destination;
            return {};
        });
    });
}
bool is_extract_only(Ptr expression) {
    while (true) {
        if (const auto field = CurrentAccess::get().cast<const GetStructField>(expression)) expression = field->child();
        else if (const auto field = CurrentAccess::get().cast<const GetArrayStructFields>(expression)) expression = field->child();
        else return attribute(expression);
    }
}
std::vector<Ptr> scan_null_intolerant_attributes(const Ptr &expression) {
    if ((CurrentAccess::get().cast<const ExtractValue>(expression) && is_extract_only(expression)) || attribute(expression)) return {expression};
    std::vector<Ptr> result;
    if (expression->null_intolerant()) {
        for (const auto &child : expression->children()) {
            auto found = scan_null_intolerant_attributes(child);
            result.insert(result.end(),found.begin(),found.end());
        }
    }
    return result;
}
}
ExpressionSet ConstraintHelper::infer_additional_constraints(const ExpressionSet &constraints) {
    ExpressionSet inferred;
    const auto predicates = constraints.filter_not([](const Ptr &e) { return CurrentAccess::get().cast<const IsNotNull>(e) != nullptr; });
    for (const auto &expression : predicates.iterator()) {
        const auto equal = CurrentAccess::get().cast<const EqualTo>(expression);
        // Native semantic eligibility is separate from Spark's inference
        // mechanism. Unknown equality domains do not prove value substitution.
        if (!equal || !equal->supports_constraint_substitution()) continue;
        const auto &l = equal->left(), &r = equal->right();
        const auto candidates = predicates.removed(expression).removed([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(access, l,r,equal->native_binding()); }());
        if (attribute(l) && attribute(r)) {
            inferred = inferred.concat(replace_constraints(candidates,l,r).iterator());
            inferred = inferred.concat(replace_constraints(candidates,r,l).iterator());
        } else if (cast_attribute(l) && attribute(r)) {
            inferred = inferred.concat(replace_constraints(candidates,r,l).iterator());
        } else if (attribute(l) && cast_attribute(r)) {
            inferred = inferred.concat(replace_constraints(candidates,l,r).iterator());
        }
    }
    return inferred.difference(constraints.iterator());
}
ExpressionSet ConstraintHelper::construct_is_not_null_constraints(const ExpressionSet &constraints, const std::vector<AttributePtr> &output) {
    auto inferred = constraints.flat_map([](const Ptr &expression) {
        const auto check = CurrentAccess::get().cast<const IsNotNull>(expression);
        auto scanned = scan_null_intolerant_attributes(check ? check->child() : expression);
        std::vector<Ptr> result;
        for (const auto &candidate : scanned) result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, candidate); }());
        return result;
    });
    for (const auto &attribute : output) if (!attribute->nullable()) inferred = inferred.added([&] { auto access = CurrentAccess::get(); return NodeFactory<IsNotNull>::make(access, attribute); }());
    return inferred.difference(constraints.iterator());
}
} // namespace cspark::catalyst
