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
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include <cctype>

namespace lemo::catalyst {
Expression::Expression(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
    : TreeNode<Expression>(access, std::move(origin)),
      graph_cache_(std::tuple<std::unique_ptr<AttributeSetStored>, std::optional<cppgc::Member<const Expression>>>{}) {
    static_assert(std::is_nothrow_default_constructible_v<std::once_flag>);
    static_assert(std::is_nothrow_default_constructible_v<std::unique_ptr<AttributeSetStored>>);
    // The fixed compressed Member default constructor lacks a noexcept
    // specification. Keep it disengaged during placement; construct the real
    // traced edge only when this cache is published outside the constructor.
    static_assert(std::is_nothrow_default_constructible_v<std::optional<cppgc::Member<const Expression>>>);
}
Expression::~Expression() = default;
void PlanningFieldTraits<std::unique_ptr<AttributeSetStored>>::trace(cppgc::Visitor *visitor,
        const std::unique_ptr<AttributeSetStored> &value) { if (value) value->Trace(visitor); }
void PlanningFieldTraits<std::unique_ptr<AttributeSetStored>>::pin_into(PlanningOwnerAccess &access,
        const std::unique_ptr<AttributeSetStored> &value) { if (value) value->pin_into(access); }
void Expression::Trace(cppgc::Visitor *visitor) const {
    TreeNode<Expression>::Trace(visitor);
    graph_cache_.Trace(visitor);
}
bool Expression::deterministic() const {
    std::call_once(deterministic_once_, [&] { deterministic_ = std::all_of(children().begin(), children().end(), [](const auto &c) { return c->deterministic(); }); });
    return deterministic_;
}
bool Expression::same_annotated_type(const Expression &other) const {
    return data_type().EqualsIncludingCollation(other.data_type()) &&
        same_type_annotations(type_annotations(), other.type_annotations());
}
bool Expression::can_supply_type(const Expression &required) const {
    return (required.nullable() || !nullable()) && same_annotated_type(required);
}
bool Expression::throwable() const {
    std::call_once(throwable_once_, [&] { throwable_ = std::any_of(children().begin(), children().end(), [](const auto &c) { return c->throwable(); }); });
    return throwable_;
}
bool Expression::children_resolved() const { return std::all_of(children().begin(), children().end(), [](const auto &c) { return c->resolved(); }); }
bool Expression::resolved() const {
    std::call_once(resolved_once_, [&] { resolved_ = children_resolved() && check_input_data_types().is_success(); });
    return resolved_;
}
AttributeSet Expression::references() const {
    std::call_once(references_once_, [&] { auto access = execution::CurrentAccess::get();
        auto value = AttributeSet::from_expressions(Children(children().begin(), children().end()));
        auto stored = FieldCodec<AttributeSet>::store(access, std::move(value));
        graph_cache_.get<0>() = std::make_unique<AttributeSetStored>(std::move(stored)); });
    auto access = execution::CurrentAccess::get();
    graph_cache_.get<0>()->pin_into(access);
    return FieldRead<AttributeSetStored>::read(access, *graph_cache_.get<0>());
}
Expression::Ptr Expression::compute_canonicalized() const {
    Children canonical;
    for (const auto &child : children()) canonical.push_back(child->canonicalized());
    return with_new_children(std::move(canonical));
}
Expression::Ptr Expression::canonicalized() const {
    std::call_once(canonical_once_, [&] {
        auto result = compute_canonicalized();
        if (!result) throw std::invalid_argument("null canonical expression");
        // Self is a real traced graph edge; cppgc can collect canonical cycles.
        auto access = execution::CurrentAccess::get();
        graph_cache_.get<1>().emplace(access.member(result));
    });
    auto access = execution::CurrentAccess::get();
    return access.local(*graph_cache_.get<1>());
}
bool Expression::semantic_equals(const Expression &other) const {
    return deterministic() && other.deterministic() && canonicalized()->fast_equals(*other.canonicalized());
}
size_t Expression::semantic_hash() const { return canonicalized()->hash_code(); }
Expression::Ptr Expression::fresh_copy_if_contains_stateful_expression() const {
    Children replacement;
    bool changed = stateful();
    for (const auto &child : children()) {
        auto copy = child->fresh_copy_if_contains_stateful_expression();
        auto access = execution::CurrentAccess::get();
        changed |= !access.same_identity(copy, child);
        replacement.push_back(std::move(copy));
    }
    // Bypass structural equality: an equal stateful leaf must still be fresh.
    return changed ? make_copy(std::move(replacement)) : self();
}
std::string Expression::pretty_name() const {
    if (auto alias = get_tag_value(TreeNodeTag<std::string>{"functionAliasName"})) return *alias;
    auto name = node_name();
    for (auto &c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    return name;
}
std::string Expression::sql() const {
    auto result = pretty_name() + "(";
    for (size_t i = 0; i < children().size(); ++i) { if (i) result += ", "; result += children()[i]->sql(); }
    return result + ")";
}
} // namespace lemo::catalyst
