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
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
AliasHelper::AliasMap AliasHelper::get_alias_map(const Project &project) {
    return get_alias_map(project.project_list().to_vector());
}
AliasHelper::AliasMap AliasHelper::get_alias_map(const Aggregate &aggregate) {
    AliasMap::Entries aliases;
    for (const auto &expression : aggregate.aggregate_expressions()) {
        auto alias = CurrentAccess::get().cast<const Alias>(expression);
        // Preserve the code's actual predicate. Despite its source comment,
        // this does not add a Python/native-UDF or determinism exclusion.
        if (alias && !AggregateExpression::contains_aggregate(*alias->child()))
            aliases.emplace_back(alias->to_attribute(), alias);
    }
    return AliasMap(std::move(aliases));
}
} // namespace cspark::catalyst
