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
#include "cspark/catalyst/analysis/resolve_subquery_column_aliases.hpp"
#include "cspark/catalyst/analysis/unresolved_subquery_column_aliases.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveSubqueryColumnAliases::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null subquery column aliases plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNRESOLVED_SUBQUERY_COLUMN_ALIAS);
    }, rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
        const auto aliases = CurrentAccess::get().cast<const UnresolvedSubqueryColumnAliases>(node);
        if (!aliases || !aliases->child()->resolved()) return {};
        const auto output = aliases->child()->output();
        const auto &names = aliases->output_column_names();
        if (names.size() != output.size()) {
            throw QueryCompilationErrors::alias_number_not_match_column_number_error(names.size(), output.size(), aliases->origin());
        }
        Project::ProjectList projected;
        for (size_t i = 0; i < names.size(); ++i) projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, output[i], names[i]); }());
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(projected), aliases->child()); }();
    });
}
} // namespace cspark::catalyst
