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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class ResolveWithCTE final : public Rule<LogicalPlan> {
public:
    private:
    struct GCArgs { std::string rule_name; };
    friend struct NodeFactory<ResolveWithCTE>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.catalyst.analysis.ResolveWithCTE"}; }
public:
    ResolveWithCTE(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)) {}
    Ptr apply(const Ptr &) const override;
    static void check_if_self_reference_is_placed_correctly(const Ptr &, int64_t cte_id, bool allow_recursive_ref = true);
private:
    using Definitions = std::unordered_map<int64_t, std::shared_ptr<const CTERelationDef>>;
    static Ptr resolve_with_cte(const Ptr &, Definitions &);
    static Ptr rewrite_recursive_cte_refs(const Ptr &recursion, const Ptr &anchor, int64_t,
        const std::optional<std::vector<std::string>> &column_names);
    static void check_number_of_self_references(const std::shared_ptr<const CTERelationDef> &);
};
} // namespace cspark::catalyst
