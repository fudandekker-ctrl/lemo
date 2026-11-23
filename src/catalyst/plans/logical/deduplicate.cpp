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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <limits>

namespace cspark::catalyst {
Deduplicate::Deduplicate(Attributes keys,Ptr child) : UnaryNode(std::move(child)),keys_(std::move(keys)) {
    for (const auto &key:keys_) if (!key) throw std::invalid_argument("Deduplicate key is missing");
}
LogicalPlan::Ptr Deduplicate::copy_with_expressions(Expressions expressions) const {
    Attributes keys;
    for (const auto &expression:expressions) {
        auto attribute=std::dynamic_pointer_cast<const Attribute>(expression);
        if (!attribute) throw std::invalid_argument("Deduplicate keys require Attribute");
        keys.push_back(std::move(attribute));
    }
    return std::make_shared<Deduplicate>(std::move(keys),child());
}
bool Deduplicate::same_parameters(const LogicalPlan &other) const {
    const auto &d=static_cast<const Deduplicate &>(other);
    if (keys_.size()!=d.keys_.size()) return false;
    for (size_t i=0;i<keys_.size();++i) if (!keys_[i]->fast_equals(*d.keys_[i])) return false;
    return true;
}
size_t Deduplicate::parameter_hash() const {
    size_t hash=keys_.size();
    for (const auto &key:keys_) hash^=key->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);
    return hash;
}
std::string Deduplicate::arg_string(size_t fields) const {
    std::string result="[";
    for (size_t i=0;i<std::min(fields,keys_.size());++i) {if (i) result+=", ";result+=keys_[i]->simple_string(fields);}
    return result+']';
}
std::string Deduplicate::code_arguments() const {return arg_string(std::numeric_limits<size_t>::max())+','+child()->as_code();}
AnyTreeNode::JsonFields Deduplicate::json_fields() const {
    std::string keys="[";
    for (const auto &key:keys_) {if (keys.size()>1) keys+=',';keys+=key->to_json();}
    return {{"keys",keys+']'},{"child",child()->to_json()}};
}
} // namespace cspark::catalyst
