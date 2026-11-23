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
#include "cspark/catalyst/internal/legacy_behavior_policy.hpp"
namespace cspark::catalyst {
class UnresolvedRelation;
struct CTESubstitutionSettings {
    LegacyBehaviorPolicy precedence_policy = LegacyBehaviorPolicy::CORRECTED;
    bool legacy_inline_cte_in_commands = false;
    LogicalPlan::Resolver resolver = [](const std::string &a, const std::string &b) {
        return duckdb::Identifier(a) == duckdb::Identifier(b);
    };
};
class CTESubstitution final : public Rule<LogicalPlan> {
public:
    explicit CTESubstitution(CTESubstitutionSettings settings = {});
    Ptr apply(const Ptr &) const override;
private:
    using Def = std::shared_ptr<const CTERelationDef>;
    using Relations = std::vector<std::pair<std::string, Def>>;
    using Recursive = std::optional<std::pair<std::string, Def>>;
    using Definitions = WithCTE::Definitions;
    void assert_no_name_conflicts(const Ptr &, std::vector<std::string> outer = {}, bool start_of_query = true) const;
    Ptr legacy_traverse(const Ptr &, Definitions &) const;
    std::pair<Ptr, Ptr> traverse(const Ptr &, bool force_inline, const Relations &, Definitions &) const;
    Relations resolve_cte_relations(const UnresolvedWith::Relations &, bool legacy, bool force_inline,
                                   const Relations &, Definitions &, bool allow_recursion) const;
    Ptr resolve_with_cte_relations(const std::string &, bool always_inline, const Relations &,
                                  const Recursive &, const std::shared_ptr<const UnresolvedRelation> &) const;
    Ptr substitute_cte(const Ptr &, bool always_inline, const Relations &, const Recursive &) const;
    static Ptr with_cte_defs(const Ptr &, const Definitions &);
    const CTESubstitutionSettings settings_;
};
} // namespace cspark::catalyst
