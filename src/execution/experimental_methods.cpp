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
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::sql {
ExperimentalMethods::Strategies ExperimentalMethods::extra_strategies() const {
    auto access = execution::CurrentAccess::get();
    return catalyst::FieldRead<StoredStrategies>::read(access, fields_.get<0>());
}
void ExperimentalMethods::set_extra_strategies(Strategies values) const {
    auto access = execution::CurrentAccess::get();
    StoredStrategies stored;
    stored.reserve(values.size());
    for (auto strategy : values) {
        stored.push_back(access.member(strategy));
    }
    // All validation/allocation precedes the owner-serialized publication.
    fields_.get<0>().swap(stored);
}
ExperimentalMethods::Optimizations ExperimentalMethods::extra_optimizations() const {
    auto access = execution::CurrentAccess::get();
    return catalyst::FieldRead<StoredOptimizations>::read(access, fields_.get<1>());
}
void ExperimentalMethods::set_extra_optimizations(Optimizations values) const {
    auto access = execution::CurrentAccess::get();
    StoredOptimizations stored;
    stored.reserve(values.size());
    for (auto rule : values) {
        stored.push_back(access.member(rule));
    }
    fields_.get<1>().swap(stored);
}
ExperimentalMethods::Ptr ExperimentalMethods::clone() const {
    auto access = execution::CurrentAccess::get();
    auto result = catalyst::NodeFactory<ExperimentalMethods>::make(access);
    result->set_extra_strategies(extra_strategies());
    result->set_extra_optimizations(extra_optimizations());
    return result;
}
void ExperimentalMethods::Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
} // namespace cspark::sql
