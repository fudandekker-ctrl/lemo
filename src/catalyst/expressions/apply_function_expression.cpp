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
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
namespace cspark::catalyst {
ApplyFunctionExpression::ApplyFunctionExpression(std::shared_ptr<const NativeScalarFunction> function, Children children)
    : function_(std::move(function)), children_(std::move(children)) {
    if (!function_) throw std::invalid_argument("ApplyFunctionExpression requires a bound scalar function");
    for (const auto &child : children_) if (!child) throw std::invalid_argument("null scalar function argument");
}
ExpectsInputTypes::InputTypes ApplyFunctionExpression::input_types() const {
    InputTypes result;
    for (const auto &argument : function_->input_types()) result.push_back(NativeInputType::exact(argument.native_type));
    return result;
}
bool ApplyFunctionExpression::deterministic() const { return function_->deterministic() && Expression::deterministic(); }
bool ApplyFunctionExpression::foldable() const {
    return deterministic() && std::all_of(children_.begin(),children_.end(),[](const auto &child){return child->foldable();});
}
TypeCheckResult ApplyFunctionExpression::check_input_data_types() const {
    const auto types = function_->input_types();
    if (types.size() == children_.size()) {
        bool matches = true;
        for (size_t i=0;i<types.size();++i)
            matches &= children_[i]->resolved() && children_[i]->data_type().EqualsIncludingCollation(types[i].native_type) &&
                same_type_annotations(children_[i]->type_annotations(),types[i].annotations);
        if (matches) return {};
    }
    return {TypeCheckResult::Kind::Failure,"Native scalar arguments require rebinding",{}};
}
Expression::Ptr ApplyFunctionExpression::copy_with_children(Children children) const {
    return std::make_shared<ApplyFunctionExpression>(function_,std::move(children));
}
bool ApplyFunctionExpression::same_parameters(const Expression &other) const {
    return function_->equals(*static_cast<const ApplyFunctionExpression &>(other).function_);
}
} // namespace cspark::catalyst
