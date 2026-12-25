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
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
namespace lemo::catalyst {
ApplyFunctionExpression::Prepared ApplyFunctionExpression::prepare(PlanningOwnerAccess &access,
        execution::PlanningBorrow<const NativeScalarFunction> function, Children children) {
    auto origin = capture_origin();
    if (!function) throw std::invalid_argument("ApplyFunctionExpression requires a bound scalar function");
    auto definition = access.member(function);
    std::vector<cppgc::Member<const Expression>> stored;
    stored.reserve(children.size());
    for (const auto &child : children) {
        if (!child) throw std::invalid_argument("null scalar function argument");
        stored.push_back(access.member(child));
    }
    return {{std::move(origin), Fields(std::make_tuple(definition, std::move(stored)))}};
}
ExpectsInputTypes::InputTypes ApplyFunctionExpression::input_types() const {
    InputTypes result;
    for (const auto &argument : this->function()->input_types()) result.push_back(NativeInputType::exact(argument.native_type));
    return result;
}
bool ApplyFunctionExpression::deterministic() const { return this->function()->deterministic() && Expression::deterministic(); }
bool ApplyFunctionExpression::foldable() const {
    return function()->allows_constant_folding() && deterministic() &&
        std::all_of(children().begin(), children().end(), [](const auto &child) { return child->foldable(); });
}
TypeCheckResult ApplyFunctionExpression::check_input_data_types() const {
    const auto types = this->function()->input_types();
    if (types.size() == this->children().size()) {
        bool matches = true;
        for (size_t i=0;i<types.size();++i)
            matches &= this->children()[i]->resolved() && this->children()[i]->data_type().EqualsIncludingCollation(types[i].native_type) &&
                same_type_annotations(this->children()[i]->type_annotations(),types[i].annotations);
        if (matches) return {};
    }
    return {TypeCheckResult::Kind::Failure,"Native scalar arguments require rebinding",{}};
}
Expression::Ptr ApplyFunctionExpression::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    return NodeFactory<ApplyFunctionExpression>::make(access, this->function(),std::move(children));
}
bool ApplyFunctionExpression::same_parameters(const Expression &other) const {
    return this->function()->equals(*static_cast<const ApplyFunctionExpression &>(other).function());
}
} // namespace lemo::catalyst
