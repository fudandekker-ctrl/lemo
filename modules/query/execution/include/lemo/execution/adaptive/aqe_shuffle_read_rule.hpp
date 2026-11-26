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

// Spark 4.0.1 AQEShuffleReadRule.scala, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
class AQEShuffleReadRule : public catalyst::Rule<SparkPlan> {
protected:
    AQEShuffleReadRule(PlanningOwnerAccess &access, std::string name) noexcept : Rule(access, std::move(name)) {}
    virtual std::vector<exchange::ShuffleOrigin> supported_shuffle_origins() const = 0;
    virtual bool is_supported(PlanningBorrow<const exchange::ShuffleExchangeLike> shuffle) const {
        const auto origins = supported_shuffle_origins();
        return std::find(origins.begin(), origins.end(), shuffle->shuffle_origin()) != origins.end();
    }
};
} // namespace lemo::execution::adaptive
