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
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_seed.hpp"
namespace cspark::catalyst {
PlanningBorrow<const UnresolvedSeed> UnresolvedSeed::instance() {
    auto access = execution::CurrentAccess::get();
    return access.host_service<UnresolvedSeed>("instance", [](PlanningOwnerAccess &owner) { return NodeFactory<UnresolvedSeed>::make(owner); });
}
Expression::Ptr UnresolvedSeed::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("UnresolvedSeed has no children");
    return instance();
}
PlanningBorrow<const Rand> Rand::from_seed(int64_t seed) {
    auto access = execution::CurrentAccess::get();
    auto literal = NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(seed));
    return NodeFactory<Rand>::make(access, literal);
}
Expression::Ptr Rand::with_new_seed(int64_t seed) const {
    auto access = execution::CurrentAccess::get();
    auto literal = NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(seed));
    return NodeFactory<Rand>::make(access, literal, hide_seed());
}
Expression::Ptr Randn::with_new_seed(int64_t seed) const {
    auto access = execution::CurrentAccess::get();
    auto literal = NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(seed));
    return NodeFactory<Randn>::make(access, literal, hide_seed());
}
} // namespace cspark::catalyst
