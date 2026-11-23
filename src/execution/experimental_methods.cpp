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
// Fixed Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/execution/experimental_methods.hpp"
namespace cspark::sql {
ExperimentalMethods::Strategies ExperimentalMethods::extra_strategies() const {
    return *std::atomic_load(&strategies_);
}
void ExperimentalMethods::set_extra_strategies(Strategies values) {
    auto retired = std::atomic_exchange(&strategies_, std::make_shared<const Strategies>(std::move(values)));
} // Release old native captures after the atomic publication operation.
ExperimentalMethods::Optimizations ExperimentalMethods::extra_optimizations() const {
    return *std::atomic_load(&optimizations_);
}
void ExperimentalMethods::set_extra_optimizations(Optimizations values) {
    auto retired = std::atomic_exchange(&optimizations_, std::make_shared<const Optimizations>(std::move(values)));
}
std::shared_ptr<ExperimentalMethods> ExperimentalMethods::clone() const {
    auto result = std::make_shared<ExperimentalMethods>();
    result->set_extra_strategies(extra_strategies());
    result->set_extra_optimizations(extra_optimizations());
    return result;
}
} // namespace cspark::sql
