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
#include "lemo/catalyst/plans/logical/transpose.hpp"
namespace lemo::catalyst {
Transpose::GCArgs Transpose::prepare(PlanningOwnerAccess &access, Attributes output, Data data) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    for (const auto &attribute : output) if (!attribute) throw std::invalid_argument("null Transpose output attribute");
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {std::move(stored), access.member(data)}};
}
Transpose::Transpose(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr Transpose::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    Attributes output;
    for (const auto &e : expressions) {
        auto a = access.cast<const Attribute>(e);
        if (!a) throw std::invalid_argument("Transpose output requires Attribute");
        output.push_back(std::move(a));
    }
    return NodeFactory<Transpose>::make(access, std::move(output),data());
}
LogicalPlan::Ptr Transpose::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("Transpose has no children");
    return NodeFactory<Transpose>::make(access, output(),data());
}
bool Transpose::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const Transpose &>(p);
    const auto own_data = data(), other_data = other.data();
    const uint64_t rows = own_data ? own_data->row_count() : 0;
    if (rows != (other_data ? other_data->row_count() : 0) || fields_.get<0>().size()!=other.fields_.get<0>().size()) return false;
    const auto attributes = output(), other_attributes = other.output();
    for (size_t i=0; i<attributes.size(); ++i) if (!attributes[i]->fast_equals(*other_attributes[i])) return false;
    auto access = CurrentAccess::get();
    return rows==0 || access.same_identity(own_data, other_data) || own_data->equals(*other_data);
}
size_t Transpose::parameter_hash() const {
    size_t h = std::hash<uint64_t>{}(data() ? data()->row_count() : 0);
    for (const auto &a : output()) h ^= a->hash_code() + (h << 6) + (h >> 2);
    return h;
}
std::string Transpose::arg_string(int32_t max_fields) const {
    const auto attributes = output();
    std::string result = "[";
    for (size_t i = 0; i < attributes.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) {
        if (i) result += ", ";
        result += attributes[i]->simple_string(max_fields);
    }
    if (attributes.size() > lemo::catalyst::diagnostic_field_count(max_fields)) result += "...";
    return result + "], nativeRows=" + std::to_string(data() ? data()->row_count() : 0);
}
Transpose::JsonFields Transpose::json_fields() const {
    std::string attributes = "[";
    for (auto attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"output", attributes + ']'}, {"data", "{\"nativeRowCount\":" + std::to_string(data() ? data()->row_count() : 0) + '}'}};
}
} // namespace lemo::catalyst
