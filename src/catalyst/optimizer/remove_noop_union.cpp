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
#include "cspark/catalyst/optimizer/remove_noop_union.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <unordered_set>

namespace cspark::catalyst {
namespace {
using Ptr=LogicalPlan::Ptr;
Ptr remove_alias_only_project(const Ptr &plan) {
    const auto *project=dynamic_cast<const Project *>(plan.get());
    if (!project) return plan;
    const auto output=project->child()->output();
    const auto &list=project->project_list();
    if (list.size()!=output.size()) return plan;
    for (size_t i=0;i<list.size();++i) {
        const Expression *expression=list[i].get();
        if (const auto *alias=dynamic_cast<const Alias *>(expression)) expression=alias->child().get();
        const auto *attribute=dynamic_cast<const Attribute *>(expression);
        if (!attribute || !attribute->semantic_equals(*output[i])) return plan;
    }
    return project->child();
}
struct PlanHash {size_t operator()(const Ptr &plan) const {return plan->hash_code();}};
struct PlanEquals {bool operator()(const Ptr &left,const Ptr &right) const {return left->fast_equals(*right);}};
Ptr simplify_union(const Union &u) {
    LogicalPlan::Children unique;
    std::unordered_set<Ptr,PlanHash,PlanEquals> seen;
    for (const auto &child:u.children()) {
        const auto key=remove_alias_only_project(child)->canonicalized();
        if (seen.insert(key).second) unique.push_back(child);
    }
    // Keep the original representative, not its stripped canonical key.
    if (unique.size()==1) return u.children().front();
    // Source u.copy(children=...) may change arity; TreeNode.withNewChildren
    // intentionally requires the same arity and must not be used here.
    return std::make_shared<Union>(std::move(unique),u.by_name(),u.allow_missing_col(),u.options());
}
}
LogicalPlan::Ptr RemoveNoopUnion::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null Union simplification plan");
    // As in the source, no synthetic RuleIdCollection entry is added.
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_all_patterns({TreePattern::DISTINCT_LIKE,TreePattern::UNION});
    },unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        if (!dynamic_cast<const Distinct *>(node.get()) && !dynamic_cast<const Deduplicate *>(node.get())) return {};
        const auto *u=dynamic_cast<const Union *>(node->children().front().get());
        if (!u) return {};
        return node->with_new_children({simplify_union(*u)});
    });
}
} // namespace cspark::catalyst
