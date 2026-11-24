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
#include "cspark/catalyst/optimizer/combine_filters.hpp"
namespace cspark::catalyst {
std::optional<LogicalPlan::Ptr> CombineFilters::apply_locally(const Ptr &node) const {
    const auto *outer=dynamic_cast<const Filter *>(node.get());
    if (!outer) return {};
    const auto inner=std::dynamic_pointer_cast<const Filter>(outer->child());
    if (!inner || !inner->condition()->deterministic()) return {};
    Expression::Children candidates,rest;
    for (const auto &predicate:PredicateHelper::split_conjunctive_predicates(outer->condition())) {
        if (predicate->deterministic() && !predicate->throwable()) candidates.push_back(predicate);
        else rest.push_back(predicate);
    }
    const auto additions=ExpressionSet(std::move(candidates)).difference(
        ExpressionSet(PredicateHelper::split_conjunctive_predicates(inner->condition())).iterator());
    auto reduce=[&](const Expression::Children &predicates)->std::optional<Expression::Ptr> {
        if (predicates.empty()) return {};
        auto result=predicates.front();
        for (size_t i=1;i<predicates.size();++i) result=std::make_shared<And>(result,predicates[i],options_value());
        return result;
    };
    Ptr merged=inner;
    if (auto additional=reduce(additions.iterator())) {
        auto config=inner->projection_options();config.empty_to_null_ordering_compatible=false;
        merged=std::make_shared<Filter>(std::make_shared<And>(inner->condition(),*additional,options_value()),inner->child(),config);
    }
    if (auto remaining=reduce(rest)) {
        auto config=outer->projection_options();config.empty_to_null_ordering_compatible=false;
        return std::make_shared<Filter>(*remaining,merged,config);
    }
    return merged;
}
LogicalPlan::Ptr CombineFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null Filter combination plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {return bits.contains_pattern(TreePattern::FILTER);},
        rule_id(),[&](const Ptr &node) {return apply_locally(node);});
}
} // namespace cspark::catalyst
