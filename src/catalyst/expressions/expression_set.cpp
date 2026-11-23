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
#include "cspark/catalyst/expressions/expression_set.hpp"

namespace cspark::catalyst {
ExpressionSet::ExpressionSet(std::vector<Expression::Ptr> expressions) { for (auto &e : expressions) add(std::move(e)); }
void ExpressionSet::add(Expression::Ptr expression) {
    if (!expression) throw std::invalid_argument("null ExpressionSet member");
    if (!expression->deterministic() || base_.insert(expression->canonicalized()).second) originals_.push_back(std::move(expression));
}
void ExpressionSet::remove(const Expression::Ptr &expression) {
    if (expression->deterministic()) {
        base_.erase(expression->canonicalized());
        originals_.erase(std::remove_if(originals_.begin(), originals_.end(), [&](const auto &e) { return e->semantic_equals(*expression); }), originals_.end());
    }
}
bool ExpressionSet::contains(const Expression::Ptr &expression) const { return base_.count(expression->canonicalized()); }
ExpressionSet ExpressionSet::added(Expression::Ptr e) const { auto result = *this; result.add(std::move(e)); return result; }
ExpressionSet ExpressionSet::removed(const Expression::Ptr &e) const { auto result = *this; result.remove(e); return result; }
ExpressionSet ExpressionSet::concat(const std::vector<Expression::Ptr> &expressions) const {
    auto result = *this;
    for (const auto &e : expressions) result.add(e);
    return result;
}
ExpressionSet ExpressionSet::difference(const std::vector<Expression::Ptr> &expressions) const {
    auto result = *this;
    for (const auto &e : expressions) result.remove(e);
    return result;
}
ExpressionSet ExpressionSet::filter(const std::function<bool(const Expression::Ptr &)> &predicate) const {
    ExpressionSet result;
    for (const auto &e : base_) if (predicate(e)) result.base_.insert(e);
    for (const auto &e : originals_) if (predicate(e->canonicalized())) result.originals_.push_back(e);
    return result;
}
ExpressionSet ExpressionSet::filter_not(const std::function<bool(const Expression::Ptr &)> &predicate) const {
    return filter([&](const auto &e) { return !predicate(e); });
}
ExpressionSet ExpressionSet::map(const std::function<Expression::Ptr(const Expression::Ptr &)> &function) const {
    ExpressionSet result;
    for (const auto &e : originals_) result.add(function(e));
    return result;
}
ExpressionSet ExpressionSet::flat_map(const std::function<std::vector<Expression::Ptr>(const Expression::Ptr &)> &function) const {
    ExpressionSet result;
    for (const auto &e : originals_) for (auto &output : function(e)) result.add(std::move(output));
    return result;
}
bool ExpressionSet::operator==(const ExpressionSet &other) const {
    if (base_.size() != other.base_.size()) return false;
    for (const auto &e : base_) if (!other.base_.count(e)) return false;
    return true;
}
size_t ExpressionSet::hash_code() const { size_t hash = 0; for (const auto &e : base_) hash += e->hash_code(); return hash; }
} // namespace cspark::catalyst
