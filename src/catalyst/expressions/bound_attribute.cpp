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
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include <limits>
#include "cspark/catalyst/expressions/metadata_attribute.hpp"

namespace cspark::catalyst {
AttributeSeq::AttributeSeq(std::vector<AttributePtr> attributes) : attributes_(std::move(attributes)) {
    if (attributes_.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::invalid_argument("AttributeSeq exceeds ordinal range");
    for (const auto &attribute : attributes_) {
        if (!attribute) throw std::invalid_argument("null AttributeSeq input");
        has_three_or_less_qualifier_parts_ &= attribute->qualifier().size() <= 3;
    }
}
int32_t AttributeSeq::index_of(const ExprId &id) const {
    std::call_once(index_once_, [&] {
        for (size_t i = 0; i < attributes_.size(); ++i) index_.emplace(attributes_[i]->expr_id(), static_cast<int32_t>(i));
    });
    const auto found = index_.find(id);
    return found == index_.end() ? -1 : found->second;
}
std::string BoundReference::simple_string(size_t) const { return "input[" + std::to_string(ordinal_) + ", " + type_.ToString() + ", " + (nullable_ ? "true" : "false") + ']'; }
std::string BoundReference::arg_string(size_t) const { return simple_string(); }
std::string BoundReference::code_arguments() const { return std::to_string(ordinal_) + ", " + quote_json(type_.ToString()) + ", " + (nullable_ ? "true" : "false"); }
AnyTreeNode::JsonFields BoundReference::json_fields() const { return {{"ordinal", std::to_string(ordinal_)}, {"dataType", quote_json(type_.ToString())}, {"nullable", nullable_ ? "true" : "false"}}; }
bool BoundReference::same_parameters(const Expression &other) const {
    const auto &right = static_cast<const BoundReference &>(other);
    return ordinal_ == right.ordinal_ && type_.EqualsIncludingCollation(right.type_) && nullable_ == right.nullable_ && same_type_annotations(annotations_, right.annotations_);
}
size_t BoundReference::parameter_hash() const { return static_cast<size_t>(type_.Hash()) ^ (std::hash<int32_t>{}(ordinal_) << 1) ^ static_cast<size_t>(nullable_) ^ type_annotations_hash(annotations_); }
Expression::Ptr BoundReference::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BoundReference leaf arity");
    return std::make_shared<BoundReference>(ordinal_, type_, nullable_, annotations_);
}
Expression::Ptr BindReferences::bind_reference(const Expression::Ptr &expression, const AttributeSeq &input, bool allow_failures) {
    if (!expression) throw std::invalid_argument("null expression to BindReferences");
    return expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        auto attribute = std::dynamic_pointer_cast<const AttributeReference>(node);
        if (!attribute) return {};
        const auto ordinal = input.index_of(attribute->expr_id());
        if (ordinal < 0) {
            if (allow_failures) return {};
            throw std::runtime_error("Couldn't find " + attribute->simple_string() + " in BindReferences input");
        }
        return std::make_shared<BoundReference>(ordinal, attribute->data_type(), input[static_cast<size_t>(ordinal)]->nullable(), attribute->type_annotations());
    });
}
std::vector<Expression::Ptr> BindReferences::bind_references(const std::vector<Expression::Ptr> &expressions, const AttributeSeq &input) {
    std::vector<Expression::Ptr> result;
    for (const auto &expression : expressions) result.push_back(bind_reference(expression, input));
    return result;
}
} // namespace cspark::catalyst
