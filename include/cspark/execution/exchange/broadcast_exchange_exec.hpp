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
#pragma once
#include "cspark/execution/exchange/exchange.hpp"

namespace cspark::execution::exchange {
// The source common role is retained; job tags, relation/completion futures,
// submission and cancellation await the corresponding runtime modules.
class BroadcastExchangeLike : public Exchange {
protected:
    BroadcastExchangeLike(PlanningOwnerAccess &access, GCBase &&base) noexcept : Exchange(access, std::move(base)) {}
};
class BroadcastExchangeExec final : public BroadcastExchangeLike {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const catalyst::BroadcastMode>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<BroadcastExchangeExec>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::BroadcastMode::Ptr, Ptr);
public:
    BroadcastExchangeExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::BroadcastMode::Ptr mode() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { BroadcastExchangeLike::Trace(v); fields_.Trace(v); }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::string node_name() const override { return "BroadcastExchange"; }
    std::string arg_string(size_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
    std::any do_execute_broadcast() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::BroadcastMode>> fields_;
};
} // namespace cspark::execution::exchange
