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
#include "cspark/catalyst/analysis/resolve_relations.hpp"
#include "cspark/catalyst/plans/logical/view.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
namespace cspark::catalyst {
ResolveRelations::GCArgs ResolveRelations::prepare(PlanningOwnerAccess &access,PlanningBorrow<const RelationResolution> relations) {
    std::string name="org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations";
    if (!relations) throw std::invalid_argument("null ResolveRelations RelationResolution");
    return {std::move(name),{access.member(relations)}};
}
std::optional<LogicalPlan::Ptr> ResolveRelations::resolve_relation(
        const PlanningBorrow<const UnresolvedRelation> &input, std::optional<TimeTravelSpec> spec) const {
    auto relation = relation_resolution()->resolve_relation(input, std::move(spec));
    if (relation) {
        if (!*relation) throw std::logic_error("null resolved relation");
        if (const auto bridge = AnalysisContext::get()->get_single_pass_resolver_bridge_state())
            bridge->insert_or_assign(input, *relation);
    }
    return relation;
}
LogicalPlan::Ptr ResolveRelations::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveRelations plan");
    // ViewResolution must enter captured namespace/configuration before resolving
    // children. Refuse the unsupported path before the bottom-up traversal can
    // bind any view child against the caller's ambient context.
    if (plan->exists([](const Ptr &p) {
        const auto view = CurrentAccess::get().cast<const View>(p);
        return view && !view->resolved();
    })) throw UnsupportedAnalysisPath("ViewResolution captured context/configuration is not supported");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &) { return true; }, rule_id(),
        [&](const Ptr &node) -> std::optional<Ptr> {
            if (const auto input = CurrentAccess::get().cast<const UnresolvedRelation>(node))
                return resolve_relation(input);
            // DDL/write/time-travel descriptors are not yet in the supported node domain.
            // Do not reinterpret unrelated operators or fabricate a partially resolved command.
            return {};
        });
}
} // namespace cspark::catalyst
