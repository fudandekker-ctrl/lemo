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
#include "lemo/catalyst/plans/logical/domain_join.hpp"

namespace lemo::catalyst {
DomainJoin::GCArgs DomainJoin::prepare(PlanningOwnerAccess &access, Attributes attributes, Ptr child,
        JoinType::Ptr join_type, std::optional<Expression::Ptr> condition) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!join_type || !(access.cast<const Inner>(join_type) || access.cast<const LeftOuter>(join_type)))
        throw std::invalid_argument("Unsupported domain join type");
    for (const auto &attribute : attributes) if (!attribute) throw std::invalid_argument("null DomainJoin domain attribute");
    if (condition && !*condition) throw std::invalid_argument("null DomainJoin condition");
    StoredAttributes stored;
    stored.reserve(attributes.size());
    for (const auto &attribute : attributes) stored.push_back(access.member(attribute));
    std::optional<cppgc::Member<const Expression>> stored_condition;
    if (condition) stored_condition.emplace(access.member(*condition));
    return {std::move(origin), std::move(children), {std::move(stored), access.member(join_type), std::move(stored_condition)}};
}
DomainJoin::DomainJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes DomainJoin::domain_attrs() const { auto access = CurrentAccess::get(); return FieldRead<StoredAttributes>::read(access, fields_.get<0>()); }
JoinType::Ptr DomainJoin::join_type() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
std::optional<Expression::Ptr> DomainJoin::condition() const { auto access = CurrentAccess::get(); return FieldRead<std::optional<cppgc::Member<const Expression>>>::read(access, fields_.get<2>()); }
LogicalPlan::Attributes DomainJoin::output() const {
    auto result = domain_attrs();
    auto access = CurrentAccess::get();
    auto child_output = child()->output();
    if (access.cast<const LeftOuter>(join_type())) {
        for (auto &attribute : child_output) attribute = attribute->with_nullability(true);
    }
    result.insert(result.end(), child_output.begin(), child_output.end());
    return result;
}
AttributeSet DomainJoin::produced_attributes() const {
    const auto attributes = domain_attrs();
    return AttributeSet::from_expressions(Expressions(attributes.begin(), attributes.end()));
}
LogicalPlan::Expressions DomainJoin::expression_arguments() const {
    const auto attributes = domain_attrs();
    Expressions result(attributes.begin(), attributes.end());
    if (condition()) result.push_back(*condition());
    return result;
}
LogicalPlan::Ptr DomainJoin::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    if (expressions.size() != fields_.get<0>().size() + size_t(fields_.get<2>().has_value())) {
        throw std::invalid_argument("DomainJoin expression arity");
    }
    Attributes attrs;
    attrs.reserve(fields_.get<0>().size());
    for (size_t i = 0; i < fields_.get<0>().size(); ++i) {
        auto attribute = access.cast<const Attribute>(expressions[i]);
        if (!attribute) throw std::invalid_argument("DomainJoin domain requires Attribute");
        attrs.push_back(std::move(attribute));
    }
    std::optional<Expression::Ptr> replacement_condition;
    if (condition()) replacement_condition = expressions.back();
    return NodeFactory<DomainJoin>::make(access, std::move(attrs), child(), join_type(), std::move(replacement_condition));
}
LogicalPlan::Ptr DomainJoin::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("DomainJoin child arity");
    auto access = CurrentAccess::get();
    return NodeFactory<DomainJoin>::make(access, domain_attrs(), children[0], join_type(), condition());
}
bool DomainJoin::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const DomainJoin &>(plan);
    if (!(*join_type() == *other.join_type()) || domain_attrs().size() != other.domain_attrs().size() ||
            condition().has_value() != other.condition().has_value()) return false;
    const auto attributes = domain_attrs(), other_attributes = other.domain_attrs();
    for (size_t i = 0; i < attributes.size(); ++i) {
        if (!attributes[i]->fast_equals(*other_attributes[i])) return false;
    }
    return !condition() || (*condition())->fast_equals(**other.condition());
}
size_t DomainJoin::parameter_hash() const {
    size_t hash = join_type()->hash_code();
    const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
    add(domain_attrs().size());
    for (const auto &attribute : domain_attrs()) add(attribute->hash_code());
    add(condition().has_value());
    if (condition()) add((*condition())->hash_code());
    return hash;
}
std::string DomainJoin::arg_string(int32_t max_fields) const {
    const auto attributes = domain_attrs();
    std::string result = "[";
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += attributes[i]->simple_string(max_fields);
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "...";
    result += "], " + join_type()->to_string();
    if (condition()) result += ", " + (*condition())->simple_string(max_fields);
    return result;
}
LogicalPlan::JsonFields DomainJoin::json_fields() const {
    const auto attributes = domain_attrs();
    std::string attrs = "[";
    for (size_t i = 0; i < attributes.size(); ++i) {
        if (i) attrs += ',';
        attrs += attributes[i]->to_json();
    }
    attrs += ']';
    return {{"domainAttrs", attrs}, {"joinType", quote_json(join_type()->to_string())},
        {"condition", condition() ? (*condition())->to_json() : "null"}};
}
} // namespace lemo::catalyst
