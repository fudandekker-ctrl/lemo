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
#include "cspark/catalyst/expressions/least.hpp"

namespace cspark::catalyst {
bool NativeLeastBinding::operator==(const NativeLeastBinding &other) const {
    return input_type.EqualsIncludingCollation(other.input_type) && consistent == other.consistent &&
        volatile_expression == other.volatile_expression && can_throw == other.can_throw;
}
size_t NativeLeastBinding::hash_code() const {
    return input_type.Hash() ^ (static_cast<size_t>(consistent) << 1) ^
        (static_cast<size_t>(volatile_expression) << 2) ^ (static_cast<size_t>(can_throw) << 3);
}
Least::Least(Children children, std::optional<NativeLeastBinding> binding)
    : children_(std::move(children)), binding_(std::move(binding)) {
    for (const auto &child : children_) if (!child) throw std::invalid_argument("null Least child");
}
bool Least::binding_matches_input() const {
    return binding_ && children_.size() > 1 && children_resolved() &&
        std::all_of(children_.begin(), children_.end(), [&](const auto &child) {
            return child->data_type().EqualsIncludingCollation(binding_->input_type);
        });
}
std::shared_ptr<const Least> Least::with_native_binding(NativeLeastBinding binding) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return std::make_shared<Least>(children_, std::move(binding)); });
    result->copy_tags_from(*this);
    return result;
}
bool Least::nullable() const {
    return std::all_of(children_.begin(), children_.end(), [](const auto &child) { return child->nullable(); });
}
bool Least::foldable() const {
    return std::all_of(children_.begin(), children_.end(), [](const auto &child) { return child->foldable(); });
}
bool Least::deterministic() const {
    return binding_matches_input() && binding_->consistent && !binding_->volatile_expression && Expression::deterministic();
}
bool Least::throwable() const { return !binding_matches_input() || binding_->can_throw || Expression::throwable(); }
TypeCheckResult Least::check_input_data_types() const {
    if (children_.size() <= 1) throw std::invalid_argument("WRONG_NUM_ARGS.WITHOUT_SUGGESTION: least requires > 1 inputs");
    const auto types = input_types_for_merging();
    for (const auto &type : types) if (!type.EqualsIncludingCollation(types[0])) {
        std::string names = "[";
        for (size_t i = 0; i < types.size(); ++i) { if (i) names += ", "; names += types[i].ToString(); }
        return {TypeCheckResult::Kind::DataTypeMismatch, "DATA_DIFF_TYPES", {{"functionName", "least"}, {"dataType", names + ']'}}};
    }
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure, "Least requires native ordering/builtin qualification for current inputs", {}};
    return {};
}
bool Least::same_parameters(const Expression &other) const { return binding_ == static_cast<const Least &>(other).binding_; }
Expression::Ptr Least::compute_canonicalized() const {
    return std::make_shared<Least>(order_commutative(*this, [](const Expression &node) -> std::optional<Children> {
        if (const auto *least = dynamic_cast<const Least *>(&node)) return least->children();
        return {};
    }), binding_);
}
std::string Least::arg_string(size_t fields) const {
    std::string text;
    for (const auto &child : children_) { if (!text.empty()) text += ", "; text += child->simple_string(fields); }
    return text;
}
std::string Least::code_arguments() const {
    std::string text = "Seq(";
    for (size_t i = 0; i < children_.size(); ++i) { if (i) text += ','; text += children_[i]->as_code(); }
    return text + ')';
}
AnyTreeNode::JsonFields Least::json_fields() const {
    std::string text = "[";
    for (size_t i = 0; i < children_.size(); ++i) { if (i) text += ','; text += children_[i]->to_json(); }
    return {{"children", text + ']'}, {"nativeBound", binding_matches_input() ? "true" : "false"}};
}
} // namespace cspark::catalyst
