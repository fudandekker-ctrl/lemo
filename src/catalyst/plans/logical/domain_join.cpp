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
#include "cspark/catalyst/plans/logical/domain_join.hpp"

namespace cspark::catalyst {
DomainJoin::DomainJoin(Attributes domain_attrs, Ptr child, JoinType::Ptr join_type,
        std::optional<Expression::Ptr> condition)
    : UnaryNode(std::move(child)), domain_attrs_(std::move(domain_attrs)),
      join_type_(std::move(join_type)), condition_(std::move(condition)) {
    if (!join_type_ || !(dynamic_cast<const Inner *>(join_type_.get()) ||
            dynamic_cast<const LeftOuter *>(join_type_.get()))) {
        throw std::invalid_argument("Unsupported domain join type");
    }
    for (const auto &attribute : domain_attrs_) {
        if (!attribute) throw std::invalid_argument("null DomainJoin domain attribute");
    }
    if (condition_ && !*condition_) throw std::invalid_argument("null DomainJoin condition");
}
LogicalPlan::Attributes DomainJoin::output() const {
    auto result = domain_attrs_;
    auto child_output = child()->output();
    if (dynamic_cast<const LeftOuter *>(join_type_.get())) {
        for (auto &attribute : child_output) attribute = attribute->with_nullability(true);
    }
    result.insert(result.end(), child_output.begin(), child_output.end());
    return result;
}
AttributeSet DomainJoin::produced_attributes() const {
    return AttributeSet::from_expressions(Expressions(domain_attrs_.begin(), domain_attrs_.end()));
}
LogicalPlan::Expressions DomainJoin::expression_arguments() const {
    Expressions result(domain_attrs_.begin(), domain_attrs_.end());
    if (condition_) result.push_back(*condition_);
    return result;
}
LogicalPlan::Ptr DomainJoin::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != domain_attrs_.size() + size_t(condition_.has_value())) {
        throw std::invalid_argument("DomainJoin expression arity");
    }
    Attributes attrs;
    attrs.reserve(domain_attrs_.size());
    for (size_t i = 0; i < domain_attrs_.size(); ++i) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("DomainJoin domain requires Attribute");
        attrs.push_back(std::move(attribute));
    }
    std::optional<Expression::Ptr> condition;
    if (condition_) condition = expressions.back();
    return std::make_shared<DomainJoin>(std::move(attrs), child(), join_type_, std::move(condition));
}
LogicalPlan::Ptr DomainJoin::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DomainJoin child arity");
    return std::make_shared<DomainJoin>(domain_attrs_, children[0], join_type_, condition_);
}
bool DomainJoin::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DomainJoin &>(plan);
    if (!(*join_type_ == *other.join_type_) || domain_attrs_.size() != other.domain_attrs_.size() ||
            condition_.has_value() != other.condition_.has_value()) return false;
    for (size_t i = 0; i < domain_attrs_.size(); ++i) {
        if (!domain_attrs_[i]->fast_equals(*other.domain_attrs_[i])) return false;
    }
    return !condition_ || (*condition_)->fast_equals(**other.condition_);
}
size_t DomainJoin::parameter_hash() const {
    size_t hash = join_type_->hash_code();
    const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    add(domain_attrs_.size());
    for (const auto &attribute : domain_attrs_) add(attribute->hash_code());
    add(condition_.has_value());
    if (condition_) add((*condition_)->hash_code());
    return hash;
}
std::string DomainJoin::arg_string(size_t max_fields) const {
    std::string result = "[";
    for (size_t i = 0; i < domain_attrs_.size() && i < max_fields; ++i) {
        if (i) result += ", ";
        result += domain_attrs_[i]->simple_string(max_fields);
    }
    if (domain_attrs_.size() > max_fields) result += "...";
    result += "], " + join_type_->to_string();
    if (condition_) result += ", " + (*condition_)->simple_string(max_fields);
    return result;
}
LogicalPlan::JsonFields DomainJoin::json_fields() const {
    std::string attrs = "[";
    for (size_t i = 0; i < domain_attrs_.size(); ++i) {
        if (i) attrs += ',';
        attrs += domain_attrs_[i]->to_json();
    }
    attrs += ']';
    return {{"domainAttrs", attrs}, {"joinType", quote_json(join_type_->to_string())},
        {"condition", condition_ ? (*condition_)->to_json() : "null"}};
}
} // namespace cspark::catalyst
