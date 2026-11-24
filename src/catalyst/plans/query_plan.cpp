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
#include "cspark/catalyst/plans/query_plan.hpp"
#include <duckdb/common/identifier.hpp>

namespace cspark::catalyst {
duckdb::LogicalType PlanSchema::data_type() const {
    duckdb::child_list_t<duckdb::LogicalType> children;
    duckdb::identifier_set_t seen;
    bool unnamed = false;
    for (const auto &field : fields) {
        if (field.name.empty() || !seen.insert(duckdb::Identifier(field.name)).second) unnamed = true;
        children.emplace_back(field.name, field.data_type);
    }
    return unnamed ? duckdb::LogicalType::TUPLE(std::move(children)) : duckdb::LogicalType::STRUCT(std::move(children));
}
PlanningBorrow<const PlanOperatorIds> PlanOperatorIds::get() {
    auto access = CurrentAccess::get();
    return access.host_service<PlanOperatorIds>("query_plan.operator_ids", [](PlanningOwnerAccess &owner) {
        return NodeFactory<PlanOperatorIds>::make(owner);
    });
}
} // namespace cspark::catalyst
