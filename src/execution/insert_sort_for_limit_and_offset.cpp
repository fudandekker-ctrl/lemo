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
#include "cspark/execution/insert_sort_for_limit_and_offset.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::execution {
namespace c = catalyst;
namespace {
using Extracted = std::optional<std::pair<c::SortOrder::Ordering, SparkPlan::Ptr>>;
Extracted extract_ordering(const SparkPlan::Ptr &plan) {
    if (auto sort = catalyst::CurrentAccess::get().cast<const SortExec>(plan); sort && sort->global())
        return std::make_pair(sort->sort_order(), plan);
    if (c::CurrentAccess::get().cast<const LocalLimitExec>(plan) || c::CurrentAccess::get().cast<const FilterExec>(plan)) {
        auto found = extract_ordering(plan->children()[0]);
        if (found) return std::make_pair(found->first, plan->with_new_children({found->second}));
        return {};
    }
    if (auto project = catalyst::CurrentAccess::get().cast<const ProjectExec>(plan)) {
        auto found = extract_ordering(project->child());
        if (!found) return {};
        auto projects = project->project_list();
        const auto output = project->output_set();
        bool missing = false;
        for (const auto &order : found->first) {
            const auto references = order->references();
            for (const auto &attribute : references.iterator()) {
                if (!output.contains(*attribute)) { projects.push_back(attribute); missing = true; }
            }
        }
        if (!missing) return std::make_pair(found->first, project->with_new_children({found->second}));
        return std::make_pair(found->first, project->with_project_list_and_child(std::move(projects), found->second));
    }
    // WholeStageCodegen/EvalPython are not represented in the DuckDB Task PP
    // domain. Do not replace the source whitelist with arbitrary unary nodes.
    return {};
}
bool same_output(const SparkPlan::Attributes &left, const SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
}
SparkPlan::Ptr InsertSortForLimitAndOffset::apply(const Ptr &plan) const {
    auto access = catalyst::CurrentAccess::get();
    if (!plan) throw std::invalid_argument("null ordering-aware limit input");
    if (!enabled()) return plan;
    return plan->transform([&](const Ptr &node) -> std::optional<Ptr> {
        auto limit = catalyst::CurrentAccess::get().cast<const GlobalLimitExec>(node);
        if (!limit) return {};
        auto shuffle = catalyst::CurrentAccess::get().cast<const exchange::ShuffleExchangeExec>(limit->child());
        if (!shuffle || !c::CurrentAccess::get().cast<const c::SinglePartition>(shuffle->output_partitioning())) return {};
        auto logical = shuffle->child()->logical_link();
        if (!logical) return {};
        auto found = extract_ordering(shuffle->child());
        if (!found) return node;
        auto new_shuffle = shuffle->with_new_children({found->second});
        auto sorted = catalyst::NodeFactory<SortExec>::make(access, found->first, false, new_shuffle);
        auto logical_sort = catalyst::NodeFactory<c::Sort>::make(access, found->first, false, std::move(logical));
        sorted->set_logical_link(logical_sort);
        Ptr result = sorted;
        const auto original_output = shuffle->output();
        if (!same_output(sorted->output(), original_output)) {
            auto projected = catalyst::NodeFactory<ProjectExec>::make(access, ProjectExec::NamedList(original_output.begin(), original_output.end()), sorted);
            projected->set_logical_link(catalyst::NodeFactory<c::Project>::make(access, c::Project::ProjectList(original_output.begin(), original_output.end()), logical_sort));
            result = std::move(projected);
        }
        return limit->with_new_children({result});
    });
}
} // namespace cspark::execution
