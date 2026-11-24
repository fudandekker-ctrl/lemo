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
#include "cspark/catalyst/analysis/resolver/delegates_resolution_to_extensions.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
namespace cspark::catalyst {
std::optional<LogicalPlan::Ptr> DelegatesResolutionToExtensions::try_delegate_resolution_to_extension(
    const LogicalPlan::Ptr &plan, const LogicalPlanResolver &resolver) const {
    std::optional<LogicalPlan::Ptr> result;
    PlanningBorrow<const ResolverExtension> matched;
    for (const auto &extension : extensions()) {
        auto candidate = extension->resolve_operator(plan, resolver);
        if (candidate && !*candidate) throw CatalystInternalError("ResolverExtension returned null plan", plan->origin());
        if (candidate) {
            if (matched) throw AnalysisException("AMBIGUOUS_RESOLVER_EXTENSION", "XX000",
                {{"operator", plan->node_name()}, {"extensions", matched->name() + ", " + extension->name()}},
                plan->origin(), "Ambiguous resolver extension");
            result = candidate;
            matched = extension;
        }
    }
    return result;
}
} // namespace cspark::catalyst
