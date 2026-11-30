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

namespace lemo::catalyst {
Sort::GCArgs Sort::prepare(PlanningOwnerAccess &access,SortOrder::Ordering order,bool global,Ptr child,PlanningBorrow<const SortHint> hint) {
    Children raw_children{std::move(child)};auto origin=capture_origin();
    auto children=UnaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
    for(const auto &key:order)if(!key)throw std::invalid_argument("null Sort ordering");
    StoredOrder stored;stored.reserve(order.size());for(const auto &key:order)stored.push_back(access.member(key));
    return {std::move(origin),std::move(children),{std::move(stored),global,access.member(hint)}};
}
Sort::Sort(PlanningOwnerAccess &access,GCArgs &&args) noexcept:UnaryNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
LogicalPlan::Ptr Sort::copy_with_children(Children children) const { auto access=CurrentAccess::get();return NodeFactory<Sort>::make(access, order(),global(),children.at(0),hint()); }
LogicalPlan::Ptr Sort::copy_with_expressions(Expressions expressions) const {
    auto access=CurrentAccess::get();
    SortOrder::Ordering order;
    for (const auto &expression : expressions) {
        auto key=access.cast<const SortOrder>(expression);
        if (!key) throw std::invalid_argument("Sort requires SortOrder expressions");
        order.push_back(std::move(key));
    }
    return NodeFactory<Sort>::make(access, std::move(order),global(),child(),hint());
}
bool Sort::same_parameters(const LogicalPlan &other) const {
    const auto &sort=static_cast<const Sort &>(other);
    auto access=CurrentAccess::get();if(global()!=sort.global()||!access.same_identity(hint(),sort.hint())||fields_.get<0>().size()!=sort.fields_.get<0>().size())return false;
    const auto values=order(),other_values=sort.order();for(size_t i=0;i<values.size();++i)if(!values[i]->fast_equals(*other_values[i]))return false;
    return true;
}
size_t Sort::parameter_hash() const {
    auto access=CurrentAccess::get();size_t hash=access.identity_hash(hint()) ^ static_cast<size_t>(global());
    for (const auto &key : order()) hash^=key->hash_code()+0x9e3779b9+(hash<<6)+(hash>>2);
    return hash;
}
std::string Sort::arg_string(int32_t fields) const {
    const auto values=order();
    std::string result="[";
    for (size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),values.size());++i) { if(i)result+=", ";result+=values[i]->simple_string(fields); }
    return result+"], "+(global() ? "true" : "false");
}
std::string Sort::code_arguments() const { return arg_string(INT32_MAX)+','+child()->as_code(); }
AnyTreeNode::JsonFields Sort::json_fields() const {
    const auto values=order();std::string order_text="[";
    for(size_t i=0;i<values.size();++i){if(i)order_text+=',';order_text+=values[i]->to_json();}
    return {{"order",order_text+']'},{"global",global()?"true":"false"},{"child",child()->to_json()},{"hint",hint()?quote_json("SortHint"):"null"}};
}
} // namespace lemo::catalyst
