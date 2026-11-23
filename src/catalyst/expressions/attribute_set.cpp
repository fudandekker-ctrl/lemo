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
#include "cspark/catalyst/expressions/attribute_set.hpp"

namespace cspark::catalyst {
bool AttributeEquals::operator()(const AttributePtr &a, const AttributePtr &b) const {
    const auto *left = dynamic_cast<const AttributeReference *>(a.get());
    const auto *right = dynamic_cast<const AttributeReference *>(b.get());
    return left && right ? left->expr_id() == right->expr_id() : a->fast_equals(*b);
}
size_t AttributeHash::operator()(const AttributePtr &attribute) const {
    if (const auto *ref = dynamic_cast<const AttributeReference *>(attribute.get())) return ref->expr_id().hash_code();
    return attribute->hash_code();
}
void AttributeSet::add(AttributePtr attribute) {
    if (!attribute) throw std::invalid_argument("null AttributeSet member");
    if (members_.insert(attribute).second) ordered_.push_back(std::move(attribute));
}
AttributeSet::AttributeSet(AttributePtr attribute) { add(std::move(attribute)); }
AttributeSet AttributeSet::from_expressions(const std::vector<Expression::Ptr> &expressions) {
    AttributeSet result;
    for (const auto &expression : expressions) {
        const auto references = expression->references();
        for (const auto &attribute : references.ordered_) result.add(attribute);
    }
    return result;
}
AttributeSet AttributeSet::from_attribute_sets(const std::vector<AttributeSet> &sets) {
    AttributeSet result;
    for (const auto &set : sets) for (const auto &attribute : set.ordered_) result.add(attribute);
    return result;
}
bool AttributeSet::contains(const NamedExpression &expression) const { return members_.count(expression.to_attribute()); }
std::vector<AttributePtr> AttributeSet::to_seq() const {
    auto result = ordered_;
    std::stable_sort(result.begin(), result.end(), [](const auto &a, const auto &b) {
        return a->name() != b->name() ? a->name() < b->name() : a->expr_id().id < b->expr_id().id;
    });
    return result;
}
AttributeSet AttributeSet::added(AttributePtr attribute) const { auto result = *this; result.add(std::move(attribute)); return result; }
AttributeSet AttributeSet::removed(AttributePtr attribute) const { return difference(AttributeSet(std::move(attribute))); }
AttributeSet AttributeSet::united(const AttributeSet &other) const {
    auto result = *this;
    for (const auto &attribute : other.ordered_) result.add(attribute);
    return result;
}
AttributeSet AttributeSet::difference(const AttributeSet &other) const {
    return filter([&](const auto &attribute) { return !other.members_.count(attribute); });
}
AttributeSet AttributeSet::intersect(const AttributeSet &other) const {
    return filter([&](const auto &attribute) { return other.members_.count(attribute); });
}
AttributeSet AttributeSet::filter(const std::function<bool(const AttributePtr &)> &predicate) const {
    AttributeSet result;
    for (const auto &attribute : ordered_) if (predicate(attribute)) result.add(attribute);
    return result;
}
bool AttributeSet::subset_of(const AttributeSet &other) const {
    return std::all_of(ordered_.begin(), ordered_.end(), [&](const auto &attribute) { return other.members_.count(attribute); });
}
bool AttributeSet::operator==(const AttributeSet &other) const { return size() == other.size() && subset_of(other); }
size_t AttributeSet::hash_code() const {
    size_t result = 0;
    for (const auto &attribute : ordered_) result += AttributeHash{}(attribute);
    return result;
}
} // namespace cspark::catalyst
