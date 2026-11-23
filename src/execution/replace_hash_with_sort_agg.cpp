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
#include "cspark/execution/replace_hash_with_sort_agg.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
namespace cspark::execution {
namespace {
using Hash = aggregate::HashAggregateExec;
bool all_mode(const Hash &node, catalyst::AggregateMode mode) {
    const auto &expressions = node.aggregate_expressions();
    return std::all_of(expressions.begin(), expressions.end(), [&](const auto &expression) { return expression->mode() == mode; });
}
bool is_partial(const Hash &partial, const Hash &final) {
    if (!all_mode(partial, catalyst::AggregateMode::Partial) || !all_mode(final, catalyst::AggregateMode::Final)) return false;
    const auto partial_link = partial.logical_link(), final_link = final.logical_link();
    return partial_link && final_link && final_link->same_result(*partial_link);
}
}
ReplaceHashWithSortAgg::Ptr ReplaceHashWithSortAgg::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ReplaceHashWithSortAgg plan");
    if (!enabled_) return plan;
    return plan->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        // ObjectHashAggregateExec is not in the represented physical domain.
        const auto hash = std::dynamic_pointer_cast<const Hash>(node);
        if (!hash || hash->grouping_expressions().empty()) return {};
        auto sort = hash->to_sort_aggregate();
        const auto partial = std::dynamic_pointer_cast<const Hash>(hash->child());
        if (partial && !partial->grouping_expressions().empty() && is_partial(*partial, *hash)) {
            if (!catalyst::SortOrder::ordering_satisfies(partial->child()->output_ordering(), sort->required_child_ordering().at(0))) return {};
            auto expressions = sort->aggregate_expressions();
            for (auto &expression : expressions)
                expression = std::make_shared<catalyst::AggregateExpression>(expression->aggregate_function(),
                    catalyst::AggregateMode::Complete, expression->is_distinct(), expression->filter(), expression->result_id());
            return sort->with_aggregate_expressions_and_child(std::move(expressions), partial->child());
        }
        if (catalyst::SortOrder::ordering_satisfies(hash->child()->output_ordering(), sort->required_child_ordering().at(0))) return sort;
        return {};
    });
}
} // namespace cspark::execution
