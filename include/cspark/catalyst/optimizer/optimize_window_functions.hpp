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
// Fixed Spark 4.0.1 Optimizer.scala OptimizeWindowFunctions.
#pragma once
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/nth_value.hpp"
namespace cspark::catalyst {
class OptimizeWindowFunctionsBackend {
public:
    virtual ~OptimizeWindowFunctionsBackend() = default;
    virtual std::optional<bool> first_ignore_nulls(const AggregateFunction &) const = 0;
    virtual std::shared_ptr<const NthValue> bind_nth_value(const std::shared_ptr<const NthValue> &) const = 0;
};
class OptimizeWindowFunctions final : public Rule<LogicalPlan> {
public:
    explicit OptimizeWindowFunctions(std::shared_ptr<const OptimizeWindowFunctionsBackend>);
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const OptimizeWindowFunctionsBackend> backend_;
};
} // namespace cspark::catalyst
