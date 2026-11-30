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
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include <typeinfo>
namespace lemo::execution::exchange {
BroadcastExchangeExec::Prepared BroadcastExchangeExec::prepare(PlanningOwnerAccess &access,
        catalyst::BroadcastMode::Ptr mode, Ptr child) {
    if (!mode) throw std::invalid_argument("BroadcastExchange requires a BroadcastMode");
    auto stored = access.member(mode);
    return {{prepare_base(access, child), {stored}}};
}
BroadcastExchangeExec::BroadcastExchangeExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : BroadcastExchangeLike(access, std::move(args.base)), fields_(std::move(args.fields)) {}
catalyst::PartitioningPtr BroadcastExchangeExec::output_partitioning() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<catalyst::BroadcastPartitioning>::make(access, mode());
}
SparkPlan::Ptr BroadcastExchangeExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("BroadcastExchange requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<BroadcastExchangeExec>::make(access, mode(), children[0]);
}
SparkPlan::Ptr BroadcastExchangeExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("BroadcastExchange has no expression fields");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<BroadcastExchangeExec>::make(access, mode(), child());
}
bool BroadcastExchangeExec::same_parameters(const SparkPlan &plan) const {
    return *mode() == *static_cast<const BroadcastExchangeExec &>(plan).mode();
}
size_t BroadcastExchangeExec::parameter_hash() const {
    const auto value = mode();
    return typeid(*value).hash_code(); // unequal modes may collide; equality still compares full modes
}
SparkPlan::Ptr BroadcastExchangeExec::do_canonicalize() const {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<BroadcastExchangeExec>::make(access, mode()->canonicalized(), child()->canonicalized());
}
std::string BroadcastExchangeExec::arg_string(int32_t fields) const {
    const auto name = catalyst::CurrentAccess::get().cast<const catalyst::IdentityBroadcastMode>(mode())
        ? "IdentityBroadcastMode" : "BroadcastMode";
    return std::string(name) + ", " + Exchange::arg_string(fields);
}
std::string BroadcastExchangeExec::code_arguments() const { return "BroadcastMode," + child()->as_code(); }
SparkPlan::JsonFields BroadcastExchangeExec::json_fields() const {
    return {{"mode", catalyst::CurrentAccess::get().cast<const catalyst::IdentityBroadcastMode>(mode())
        ? "\"IdentityBroadcastMode\"" : "\"BroadcastMode\""}};
}
PlanningRDD::Ptr BroadcastExchangeExec::do_execute() const {
    throw std::logic_error("BroadcastExchange does not support ordinary RDD execution");
}
std::any BroadcastExchangeExec::do_execute_broadcast() const {
    auto input = child()->execute();
    return rdd_backend()->broadcast_exchange(
        catalyst::CurrentAccess::get().cast<const BroadcastExchangeExec>(self()), std::move(input));
}
} // namespace lemo::execution::exchange
