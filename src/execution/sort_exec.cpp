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
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
namespace cspark::execution {
SortExec::SortExec(catalyst::SortOrder::Ordering order,bool global,Ptr child,int32_t frequency)
    : UnaryExecNode(std::move(child)),order_(std::move(order)),global_(global),spill_frequency_(frequency) {
    for(const auto &key:order_)if(!key)throw std::invalid_argument("Sort requires SortOrder expressions");
}
std::vector<std::shared_ptr<const catalyst::Distribution>> SortExec::required_child_distribution() const {
    if(global_)return {std::make_shared<catalyst::OrderedDistribution>(order_)};
    return {std::make_shared<catalyst::UnspecifiedDistribution>()};
}
std::string SortExec::arg_string(size_t fields) const {
    std::string result;for(size_t i=0;i<std::min(fields,order_.size());++i){if(i)result+=", ";result+=order_[i]->simple_string(fields);}return result+(global_?", true":", false");
}
SparkPlan::JsonFields SortExec::json_fields() const {return {{"global",global_?"true":"false"},{"testSpillFrequency",std::to_string(spill_frequency_)}};}
SparkPlan::Ptr SortExec::copy_with_children(Children children) const {if(children.size()!=1)throw std::invalid_argument("Sort requires one child");return std::make_shared<SortExec>(order_,global_,children[0],spill_frequency_);}
SparkPlan::Ptr SortExec::copy_with_expressions(Expressions expressions) const {
    catalyst::SortOrder::Ordering order;for(const auto &expression:expressions){auto key=std::dynamic_pointer_cast<const catalyst::SortOrder>(expression);if(!key)throw std::invalid_argument("Sort requires SortOrder expressions");order.push_back(key);}return std::make_shared<SortExec>(order,global_,child(),spill_frequency_);
}
bool SortExec::same_parameters(const SparkPlan &plan) const {
    const auto &other=static_cast<const SortExec &>(plan);if(global_!=other.global_ || spill_frequency_!=other.spill_frequency_ || order_.size()!=other.order_.size())return false;
    for(size_t i=0;i<order_.size();++i)if(!order_[i]->fast_equals(*other.order_[i]))return false;return true;
}
size_t SortExec::parameter_hash() const {size_t hash=spill_frequency_;hash=hash*31+global_;for(const auto &key:order_)hash=hash*31+key->hash_code();return hash;}
SparkPlan::BatchRDDPtr SortExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->sort(std::dynamic_pointer_cast<const SortExec>(self()), child()->execute());
    if (!result) throw std::logic_error("Sort RDD backend returned null");
    return result;
}
} // namespace cspark::execution
