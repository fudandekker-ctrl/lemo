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
#include "cspark/catalyst/analysis/unresolved_alias.hpp"

namespace cspark::catalyst {
namespace {
std::string names_json(const std::vector<std::string> &names) {
    std::string result = "[";
    for (size_t i = 0; i < names.size(); ++i) { if (i) result += ','; result += AnyTreeNode::quote_json(names[i]); }
    return result + ']';
}
}
MultiAlias::Prepared MultiAlias::prepare(PlanningOwnerAccess &access, Ptr child, std::vector<std::string> names) {
    auto origin = capture_origin();
    if (!child) throw std::invalid_argument("null MultiAlias child");
    std::vector<cppgc::Member<const Expression>> children{access.member(child)};
    return {{std::move(origin), Fields(std::make_tuple(std::move(children), std::move(names)))}};
}
std::string MultiAlias::simple_string(size_t fields) const {
    auto result = child()->simple_string(fields) + " AS (";
    for (size_t i = 0; i < names().size(); ++i) { if (i) result += ", "; result += names()[i]; }
    return result + ')';
}
std::string MultiAlias::arg_string(size_t) const { return names_json(names()); }
std::string MultiAlias::code_arguments() const { return child()->as_code() + ", " + names_json(names()); }
AnyTreeNode::JsonFields MultiAlias::json_fields() const { return {{"child", child()->to_json()}, {"names", names_json(names())}}; }
bool MultiAlias::same_parameters(const Expression &other) const { return names() == static_cast<const MultiAlias &>(other).names(); }
size_t MultiAlias::parameter_hash() const {
    size_t hash = 0;
    for (const auto &name : names()) hash ^= std::hash<std::string>{}(name) + (hash << 6) + (hash >> 2);
    return hash;
}
Expression::Ptr MultiAlias::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("MultiAlias arity");
    return NodeFactory<MultiAlias>::make(access, children[0], names());
}
UnresolvedAlias::Prepared UnresolvedAlias::prepare(PlanningOwnerAccess &access, Ptr child, AliasFunctionPtr function) {
    auto origin = capture_origin();
    if (!child) throw std::invalid_argument("null UnresolvedAlias child");
    std::vector<cppgc::Member<const Expression>> children{access.member(child)};
    auto stored = FieldCodec<AliasFunctionPtr>::store(access, function);
    return {{std::move(origin), Fields(std::make_tuple(std::move(children), std::move(stored)))}};
}
std::string UnresolvedAlias::code_arguments() const { return child()->as_code() + (alias_function() ? ", <function>" : ", None"); }
AnyTreeNode::JsonFields UnresolvedAlias::json_fields() const {
    return {{"child", child()->to_json()}, {"aliasFunc", alias_function() ? quote_json("<function>") : "null"}};
}
bool UnresolvedAlias::same_parameters(const Expression &other) const { auto access = execution::CurrentAccess::get(); return access.same_identity(alias_function().state(), static_cast<const UnresolvedAlias &>(other).alias_function().state()); }
size_t UnresolvedAlias::parameter_hash() const { return execution::CurrentAccess::get().identity_hash(alias_function().state()); }
Expression::Ptr UnresolvedAlias::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("UnresolvedAlias arity");
    return NodeFactory<UnresolvedAlias>::make(access, children[0], alias_function());
}
} // namespace cspark::catalyst
