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
// Spark 4.0.1 costing.scala / simpleCosting.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
namespace lemo::execution { class QueryExecutionSession; }
namespace lemo::execution::adaptive {
class Cost : public PlanningHeapObject {
protected:
    explicit Cost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const Cost>;
    virtual int compare(Ptr) const = 0;
    virtual bool equals(Ptr) const = 0;
};
class SimpleCost final : public Cost {
    struct GCArgs { int64_t value; };
    friend struct catalyst::NodeFactory<SimpleCost>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t value) { return {value}; }
public:
    SimpleCost(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Cost(access), value_(args.value) {}
    int64_t value() const { return value_; }
    bool equals(Ptr other) const override {
        auto cost = catalyst::CurrentAccess::get().cast<const SimpleCost>(other);
        return cost && value_ == cost->value_;
    }
    int compare(Ptr other) const override {
        auto cost = catalyst::CurrentAccess::get().cast<const SimpleCost>(other);
        if (!cost) throw std::invalid_argument("cannot compare SimpleCost with another cost type");
        return value_ < cost->value_ ? -1 : value_ > cost->value_ ? 1 : 0;
    }
private:
    const int64_t value_;
};
class CostEvaluator : public PlanningHeapObject {
protected:
    explicit CostEvaluator(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const CostEvaluator>;
    virtual Cost::Ptr evaluate_cost(SparkPlan::Ptr) const = 0;
    static Ptr instantiate(const std::string &, PlanningBorrow<const QueryExecutionSession>);
};
class SimpleCostEvaluator final : public CostEvaluator {
    struct GCArgs { bool force; };
    friend struct catalyst::NodeFactory<SimpleCostEvaluator>;
    static GCArgs prepare(PlanningOwnerAccess &, bool force) { return {force}; }
public:
    SimpleCostEvaluator(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CostEvaluator(access), force_(args.force) {}
    Cost::Ptr evaluate_cost(SparkPlan::Ptr) const override;
private:
    const bool force_;
};
} // namespace lemo::execution::adaptive
