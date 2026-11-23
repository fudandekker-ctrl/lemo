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

namespace cspark::catalyst {
Sort::Sort(SortOrder::Ordering order,bool global,Ptr child,std::shared_ptr<const SortHint> hint)
    : UnaryNode(std::move(child)),order_(std::move(order)),global_(global),hint_(std::move(hint)) {
    for (const auto &key : order_) if (!key) throw std::invalid_argument("null Sort ordering");
}
LogicalPlan::Ptr Sort::copy_with_children(Children children) const { return std::make_shared<Sort>(order_,global_,children.at(0),hint_); }
LogicalPlan::Ptr Sort::copy_with_expressions(Expressions expressions) const {
    SortOrder::Ordering order;
    for (const auto &expression : expressions) {
        auto key=std::dynamic_pointer_cast<const SortOrder>(expression);
        if (!key) throw std::invalid_argument("Sort requires SortOrder expressions");
        order.push_back(std::move(key));
    }
    return std::make_shared<Sort>(std::move(order),global_,child(),hint_);
}
bool Sort::same_parameters(const LogicalPlan &other) const {
    const auto &sort=static_cast<const Sort &>(other);
    if (global_!=sort.global_ || hint_!=sort.hint_ || order_.size()!=sort.order_.size()) return false;
    for (size_t i=0;i<order_.size();++i) if (!order_[i]->fast_equals(*sort.order_[i])) return false;
    return true;
}
size_t Sort::parameter_hash() const {
    size_t hash=std::hash<const SortHint *>{}(hint_.get()) ^ static_cast<size_t>(global_);
    for (const auto &key : order_) hash^=key->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);
    return hash;
}
std::string Sort::arg_string(size_t fields) const {
    std::string result="[";
    for (size_t i=0;i<std::min(fields,order_.size());++i) { if(i)result+=", ";result+=order_[i]->simple_string(fields); }
    return result+"], "+(global_ ? "true" : "false");
}
std::string Sort::code_arguments() const { return arg_string(order_.size())+','+child()->as_code(); }
AnyTreeNode::JsonFields Sort::json_fields() const {
    std::string order="[";
    for (size_t i=0;i<order_.size();++i) { if(i)order+=',';order+=order_[i]->to_json(); }
    return {{"order",order+']'},{"global",global_?"true":"false"},{"child",child()->to_json()},{"hint",hint_?quote_json("SortHint"):"null"}};
}
} // namespace cspark::catalyst
