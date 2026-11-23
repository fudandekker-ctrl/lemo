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
#include "cspark/execution/exchange/broadcast_exchange_exec.hpp"
#include <typeinfo>
namespace cspark::execution::exchange {
BroadcastExchangeExec::BroadcastExchangeExec(catalyst::BroadcastMode::Ptr mode, Ptr child)
    : BroadcastExchangeLike(std::move(child)), mode_(std::move(mode)) {
    if (!mode_) throw std::invalid_argument("BroadcastExchange requires a BroadcastMode");
}
catalyst::PartitioningPtr BroadcastExchangeExec::output_partitioning() const {
    return std::make_shared<catalyst::BroadcastPartitioning>(mode_);
}
SparkPlan::Ptr BroadcastExchangeExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("BroadcastExchange requires one child");
    return std::make_shared<BroadcastExchangeExec>(mode_, children[0]);
}
SparkPlan::Ptr BroadcastExchangeExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("BroadcastExchange has no expression fields");
    return std::make_shared<BroadcastExchangeExec>(mode_, child());
}
bool BroadcastExchangeExec::same_parameters(const SparkPlan &plan) const {
    return *mode_ == *static_cast<const BroadcastExchangeExec &>(plan).mode_;
}
size_t BroadcastExchangeExec::parameter_hash() const {
    const auto *value = mode_.get();
    return typeid(*value).hash_code(); // unequal modes may collide; equality still compares full modes
}
SparkPlan::Ptr BroadcastExchangeExec::do_canonicalize() const {
    return std::make_shared<BroadcastExchangeExec>(mode_->canonicalized(), child()->canonicalized());
}
std::string BroadcastExchangeExec::arg_string(size_t fields) const {
    const auto name = dynamic_cast<const catalyst::IdentityBroadcastMode *>(mode_.get())
        ? "IdentityBroadcastMode" : "BroadcastMode";
    return std::string(name) + ", " + Exchange::arg_string(fields);
}
std::string BroadcastExchangeExec::code_arguments() const { return "BroadcastMode," + child()->as_code(); }
SparkPlan::JsonFields BroadcastExchangeExec::json_fields() const {
    return {{"mode", dynamic_cast<const catalyst::IdentityBroadcastMode *>(mode_.get())
        ? "\"IdentityBroadcastMode\"" : "\"BroadcastMode\""}};
}
SparkPlan::BatchRDDPtr BroadcastExchangeExec::do_execute() const {
    throw std::logic_error("BroadcastExchange does not support ordinary RDD execution");
}
std::any BroadcastExchangeExec::do_execute_broadcast() const {
    throw std::logic_error("BroadcastExchange requires the Stage/Task broadcast backend");
}
} // namespace cspark::execution::exchange
