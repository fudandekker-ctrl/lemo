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
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
namespace lemo::catalyst {
UnresolvedHint::GCArgs UnresolvedHint::prepare(PlanningOwnerAccess &access, std::string name, Expressions parameters, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &parameter : parameters) if (!parameter) throw std::invalid_argument("null UnresolvedHint parameter");
    StoredParameters stored;
    stored.reserve(parameters.size());
    for (const auto &parameter : parameters) stored.push_back(access.member(parameter));
    return {std::move(origin), std::move(children), {std::move(name), std::move(stored)}};
}
UnresolvedHint::UnresolvedHint(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Expressions UnresolvedHint::parameters() const {
    auto access = CurrentAccess::get();
    return FieldRead<StoredParameters>::read(access, fields_.get<1>());
}
bool UnresolvedHint::same_parameters(const LogicalPlan &plan) const {
    const auto &hint = static_cast<const UnresolvedHint &>(plan);
    if (name()!=hint.name() || fields_.get<1>().size()!=hint.fields_.get<1>().size()) return false;
    const auto own_parameters = parameters(), other_parameters = hint.parameters();
    for (size_t i=0; i<own_parameters.size(); ++i) if (!own_parameters[i]->fast_equals(*other_parameters[i])) return false;
    return true;
}
size_t UnresolvedHint::parameter_hash() const { size_t hash=std::hash<std::string>{}(name()); for (const auto &e : parameters()) hash^=e->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2); return hash; }
std::string UnresolvedHint::arg_string(int32_t fields) const {
    const auto expressions = parameters();
    std::string result=name()+", [";
    for (size_t i=0; i<std::min(lemo::catalyst::diagnostic_field_count(fields), expressions.size()); ++i) { if (i) result+=", "; result+=expressions[i]->simple_string(fields); }
    return result+']';
}
std::string UnresolvedHint::code_arguments() const {
    const auto expressions = parameters();
    std::string text="[";
    for (size_t i=0; i<expressions.size(); ++i) { if (i) text+=','; text+=expressions[i]->as_code(); }
    return quote_json(name())+','+text+"],"+child()->as_code();
}
AnyTreeNode::JsonFields UnresolvedHint::json_fields() const {
    const auto expressions = parameters();
    std::string text="[";
    for (size_t i=0; i<expressions.size(); ++i) { if (i) text+=','; text+=expressions[i]->to_json(); }
    return {{"name",quote_json(name())},{"parameters",text+']'},{"child",child()->to_json()}};
}
} // namespace lemo::catalyst
