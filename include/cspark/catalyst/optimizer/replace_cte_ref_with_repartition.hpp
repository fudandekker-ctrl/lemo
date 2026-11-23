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
// Fixed Spark 4.0.1 ReplaceCTERefWithRepartition.scala, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <unordered_map>
namespace cspark::catalyst {
// End-of-optimization lowering. Each apply owns its map; definitions/references
// share plans until source identity repair requires DeduplicateRelations.
class ReplaceCTERefWithRepartition final : public Rule<LogicalPlan> {
public:
    explicit ReplaceCTERefWithRepartition(PartitionExpressionOptions options = {})
        : Rule("org.apache.spark.sql.catalyst.optimizer.ReplaceCTERefWithRepartition"), options_(options) {}
    Ptr apply(const Ptr &) const override;
private:
    using CTEMap = std::unordered_map<int64_t, Ptr>;
    Ptr replace_with_repartition(const Ptr &, CTEMap &) const;
    static bool can_skip_extra_repartition(const Ptr &);
    const PartitionExpressionOptions options_;
};
} // namespace cspark::catalyst
