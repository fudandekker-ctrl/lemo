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
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"

namespace cspark::execution::exchange {
namespace c = catalyst;
bool ValidateRequirements::validate(const SparkPlan &plan, const c::Distribution &distribution) {
    return validate(plan) && plan.output_partitioning()->satisfies(distribution);
}
bool ValidateRequirements::validate(const SparkPlan &plan) {
    for (const auto &child : plan.children()) if (!validate(*child)) return false;
    return validate_internal(plan);
}
bool ValidateRequirements::validate_node(const SparkPlan &plan) { return validate_internal(plan); }
bool ValidateRequirements::validate_internal(const SparkPlan &plan) {
    const auto &children = plan.children();
    const auto distributions = plan.required_child_distribution();
    const auto orderings = plan.required_child_ordering();
    // Source Scala assert is a hard invariant, never a false validation result.
    if (distributions.size() != children.size() || orderings.size() != children.size())
        throw c::CatalystInternalError("required child distribution/ordering arity differs from children", plan.origin());
    for (size_t i = 0; i < children.size(); ++i) {
        if (!children[i]->output_partitioning()->satisfies(*distributions[i]) ||
            !c::SortOrder::ordering_satisfies(children[i]->output_ordering(), orderings[i])) return false;
    }
    // Source only checks co-partitioning when ALL children are Clustered, not
    // merely the clustered subset of a mixed requirement list.
    bool all_clustered = true;
    for (const auto &distribution : distributions)
        all_clustered = all_clustered && bool(c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distribution));
    if (children.size() > 1 && all_clustered) {
        std::vector<c::ShuffleSpecPtr> specs;
        for (size_t i = 0; i < children.size(); ++i)
            specs.push_back(children[i]->output_partitioning()->create_shuffle_spec(
                *c::CurrentAccess::get().cast<const c::ClusteredDistribution>(distributions[i])));
        for (size_t i = 1; i < specs.size(); ++i) if (!specs[i]->is_compatible_with(*specs[0])) return false;
    }
    return true;
}
} // namespace cspark::execution::exchange
