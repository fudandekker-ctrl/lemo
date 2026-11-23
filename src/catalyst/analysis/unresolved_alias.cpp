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
MultiAlias::MultiAlias(Ptr child, std::vector<std::string> names) : children_{std::move(child)}, names_(std::move(names)) {
    if (!children_[0]) throw std::invalid_argument("null MultiAlias child");
}
std::string MultiAlias::simple_string(size_t fields) const {
    auto result = child()->simple_string(fields) + " AS (";
    for (size_t i = 0; i < names_.size(); ++i) { if (i) result += ", "; result += names_[i]; }
    return result + ')';
}
std::string MultiAlias::arg_string(size_t) const { return names_json(names_); }
std::string MultiAlias::code_arguments() const { return child()->as_code() + ", " + names_json(names_); }
AnyTreeNode::JsonFields MultiAlias::json_fields() const { return {{"child", child()->to_json()}, {"names", names_json(names_)}}; }
bool MultiAlias::same_parameters(const Expression &other) const { return names_ == static_cast<const MultiAlias &>(other).names_; }
size_t MultiAlias::parameter_hash() const {
    size_t hash = 0;
    for (const auto &name : names_) hash ^= std::hash<std::string>{}(name) + (hash << 6) + (hash >> 2);
    return hash;
}
Expression::Ptr MultiAlias::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MultiAlias arity");
    return std::make_shared<MultiAlias>(children[0], names_);
}
UnresolvedAlias::UnresolvedAlias(Ptr child, AliasFunctionPtr alias_function) : children_{std::move(child)}, alias_function_(std::move(alias_function)) {
    if (!children_[0]) throw std::invalid_argument("null UnresolvedAlias child");
}
std::string UnresolvedAlias::code_arguments() const { return child()->as_code() + (alias_function_ ? ", <function>" : ", None"); }
AnyTreeNode::JsonFields UnresolvedAlias::json_fields() const {
    return {{"child", child()->to_json()}, {"aliasFunc", alias_function_ ? quote_json("<function>") : "null"}};
}
bool UnresolvedAlias::same_parameters(const Expression &other) const { return alias_function_ == static_cast<const UnresolvedAlias &>(other).alias_function_; }
size_t UnresolvedAlias::parameter_hash() const { return std::hash<const void *>{}(alias_function_.get()); }
Expression::Ptr UnresolvedAlias::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("UnresolvedAlias arity");
    return std::make_shared<UnresolvedAlias>(children[0], alias_function_);
}
} // namespace cspark::catalyst
