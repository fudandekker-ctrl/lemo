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
ExpressionSet ExpressionSet::from_stored(ExpressionSetStored stored) {
    auto access = execution::CurrentAccess::get(); return ExpressionSet(FrameLocal<ExpressionSetStored>::load(access, stored));
}
ExpressionSet::ExpressionSet() : ExpressionSet(from_stored(ExpressionSetStored{})) {}
ExpressionSet::ExpressionSet(std::vector<Expression::Ptr> expressions) : ExpressionSet() {
    auto access = execution::CurrentAccess::get(); ExpressionSetStored stored;
    for (const auto &e : expressions) add(access, stored, e);
    *this = from_stored(std::move(stored));
}
void ExpressionSet::add(PlanningOwnerAccess &access, ExpressionSetStored &stored, const Expression::Ptr &e) {
    if (!e) throw std::invalid_argument("null ExpressionSet member");
    if (!e->deterministic() || stored.fields_.get<0>().insert(access.member(e->canonicalized())).second)
        stored.fields_.get<1>().push_back(access.member(e));
}
void ExpressionSet::remove(PlanningOwnerAccess &access, ExpressionSetStored &stored, const Expression::Ptr &e) {
    if (e->deterministic()) {
        stored.fields_.get<0>().erase(access.member(e->canonicalized()));
        auto &originals = stored.fields_.get<1>();
        originals.erase(std::remove_if(originals.begin(), originals.end(), [&](const auto &item) {
            return access.local(item)->semantic_equals(*e);
        }), originals.end());
    }
}
bool ExpressionSet::contains(const Expression::Ptr &e) const {
    auto access = execution::CurrentAccess::get(); return state(access).fields_.get<0>().count(access.member(e->canonicalized()));
}
size_t ExpressionSet::size() const { auto access = execution::CurrentAccess::get(); return state(access).fields_.get<1>().size(); }
std::vector<Expression::Ptr> ExpressionSet::iterator() const {
    auto access = execution::CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access, state(access).fields_.get<1>());
}
ExpressionSet ExpressionSet::added(Expression::Ptr e) const {
    auto access = execution::CurrentAccess::get(); auto stored = state(access); add(access, stored, e); return from_stored(std::move(stored));
}
ExpressionSet ExpressionSet::removed(const Expression::Ptr &e) const {
    auto access = execution::CurrentAccess::get(); auto stored = state(access); remove(access, stored, e); return from_stored(std::move(stored));
}
ExpressionSet ExpressionSet::concat(const std::vector<Expression::Ptr> &expressions) const {
    auto access = execution::CurrentAccess::get(); auto stored = state(access);
    for (const auto &e : expressions) add(access, stored, e); return from_stored(std::move(stored));
}
ExpressionSet ExpressionSet::difference(const std::vector<Expression::Ptr> &expressions) const {
    auto access = execution::CurrentAccess::get(); auto stored = state(access);
    for (const auto &e : expressions) remove(access, stored, e); return from_stored(std::move(stored));
}
ExpressionSet ExpressionSet::filter(const std::function<bool(const Expression::Ptr &)> &predicate) const {
    auto access = execution::CurrentAccess::get(); const auto &source = state(access); ExpressionSetStored stored;
    for (const auto &e : source.fields_.get<0>()) if (predicate(access.local(e))) stored.fields_.get<0>().insert(e);
    for (const auto &e : source.fields_.get<1>()) if (predicate(access.local(e)->canonicalized())) stored.fields_.get<1>().push_back(e);
    return from_stored(std::move(stored));
}
ExpressionSet ExpressionSet::filter_not(const std::function<bool(const Expression::Ptr &)> &predicate) const { return filter([&](const auto &e) { return !predicate(e); }); }
ExpressionSet ExpressionSet::map(const std::function<Expression::Ptr(const Expression::Ptr &)> &function) const {
    std::vector<Expression::Ptr> values; for (const auto &e : iterator()) values.push_back(function(e)); return ExpressionSet(std::move(values));
}
ExpressionSet ExpressionSet::flat_map(const std::function<std::vector<Expression::Ptr>(const Expression::Ptr &)> &function) const {
    std::vector<Expression::Ptr> values; for (const auto &e : iterator()) { auto items = function(e); values.insert(values.end(), items.begin(), items.end()); } return ExpressionSet(std::move(values));
}
bool ExpressionSet::operator==(const ExpressionSet &other) const {
    auto access = execution::CurrentAccess::get(); const auto &left = state(access).fields_.get<0>(), &right = other.state(access).fields_.get<0>();
    if (left.size() != right.size()) return false; for (const auto &e : left) if (!right.count(e)) return false; return true;
}
size_t ExpressionSet::hash_code() const {
    auto access = execution::CurrentAccess::get(); size_t hash = 0; for (const auto &e : state(access).fields_.get<0>()) hash += access.local(e)->hash_code(); return hash;
}
} // namespace cspark::catalyst
