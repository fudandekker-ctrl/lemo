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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>
#include "lemo/catalyst/plans/logical/event_time_watermark.hpp"

namespace lemo::catalyst {
Deduplicate::GCArgs Deduplicate::prepare(PlanningOwnerAccess &access, Attributes keys, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &key : keys) if (!key) throw std::invalid_argument("Deduplicate key is missing");
    StoredKeys stored; stored.reserve(keys.size());
    for (const auto &key : keys) stored.push_back(access.member(key));
    return {std::move(origin), std::move(children), {std::move(stored)}};
}
Deduplicate::Deduplicate(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr Deduplicate::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    Attributes keys;
    for (const auto &expression:expressions) {
        auto attribute=access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("Deduplicate keys require Attribute");
        keys.push_back(std::move(attribute));
    }
    return NodeFactory<Deduplicate>::make(access, std::move(keys),child());
}
bool Deduplicate::same_parameters(const LogicalPlan &other) const {
    const auto &d=static_cast<const Deduplicate &>(other);
    if (fields_.get<0>().size()!=d.fields_.get<0>().size()) return false;
    const auto values=keys(), other_values=d.keys();
    for (size_t i=0;i<values.size();++i) if (!values[i]->fast_equals(*other_values[i])) return false;
    return true;
}
size_t Deduplicate::parameter_hash() const {
    size_t hash=fields_.get<0>().size();
    for (const auto &key:keys()) hash^=key->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);
    return hash;
}
std::string Deduplicate::arg_string(int32_t fields) const {
    const auto values=keys();
    std::string result="[";
    for (size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),values.size());++i) {if (i) result+=", ";result+=values[i]->simple_string(fields);}
    return result+']';
}
std::string Deduplicate::code_arguments() const {return arg_string(std::numeric_limits<int32_t>::max())+','+child()->as_code();}
AnyTreeNode::JsonFields Deduplicate::json_fields() const {
    std::string keys="[";
    for (const auto &key:this->keys()) {if (keys.size()>1) keys+=',';keys+=key->to_json();}
    return {{"keys",keys+']'},{"child",child()->to_json()}};
}
DeduplicateWithinWatermark::GCArgs DeduplicateWithinWatermark::prepare(PlanningOwnerAccess &access, Attributes keys, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    for (const auto &key : keys) if (!key) throw std::invalid_argument("DeduplicateWithinWatermark key is missing");
    StoredKeys stored; stored.reserve(keys.size());
    for (const auto &key : keys) stored.push_back(access.member(key));
    return {std::move(origin), std::move(children), {std::move(stored)}};
}
DeduplicateWithinWatermark::DeduplicateWithinWatermark(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Ptr DeduplicateWithinWatermark::copy_with_expressions(Expressions expressions) const {
    auto access = CurrentAccess::get();
    Attributes keys;
    for (const auto &expression:expressions) {
        auto attribute=access.cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("DeduplicateWithinWatermark keys require Attribute");
        keys.push_back(std::move(attribute));
    }
    return NodeFactory<DeduplicateWithinWatermark>::make(access, std::move(keys),child());
}
bool DeduplicateWithinWatermark::same_parameters(const LogicalPlan &other) const {
    const auto &d=static_cast<const DeduplicateWithinWatermark &>(other);
    if (fields_.get<0>().size()!=d.fields_.get<0>().size()) return false;
    const auto values=keys(), other_values=d.keys();
    for (size_t i=0;i<values.size();++i) if (!values[i]->fast_equals(*other_values[i])) return false;
    return true;
}
size_t DeduplicateWithinWatermark::parameter_hash() const {
    size_t hash=fields_.get<0>().size();
    for (const auto &key:keys()) hash^=key->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);
    return hash;
}
std::string DeduplicateWithinWatermark::arg_string(int32_t fields) const {
    const auto values=keys();
    std::string result="[";
    for (size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),values.size());++i) {if (i) result+=", ";result+=values[i]->simple_string(fields);}
    return result+']';
}
std::string DeduplicateWithinWatermark::code_arguments() const {return arg_string(std::numeric_limits<int32_t>::max())+','+child()->as_code();}
AnyTreeNode::JsonFields DeduplicateWithinWatermark::json_fields() const {
    std::string keys="[";
    for (const auto &key:this->keys()) {if (keys.size()>1) keys+=',';keys+=key->to_json();}
    return {{"keys",keys+']'},{"child",child()->to_json()}};
}
AttributeSet DeduplicateWithinWatermark::references() const {
    const auto values = keys();
    auto result = AttributeSet::from_expressions({values.begin(), values.end()});
    for (const auto &attribute : child()->output())
        if (attribute->metadata().contains(EventTimeWatermark::delay_key))
            result = result.united(AttributeSet::from_expressions({attribute}));
    return result;
}
} // namespace lemo::catalyst
