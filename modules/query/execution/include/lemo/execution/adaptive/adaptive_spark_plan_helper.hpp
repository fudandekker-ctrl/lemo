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
// Apache Spark 4.0.1 AdaptiveSparkPlanHelper.scala, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::adaptive {
// These traversals deliberately enter the non-child plans of AQE/Stage leaves.
// Ordinary TreeNode/QueryPlan traversals retain their original leaf semantics.
struct AdaptiveSparkPlanHelper {
    using Ptr = SparkPlan::Ptr;
    static SparkPlan::Children all_children(Ptr);
    template<class F> static Ptr find(Ptr plan, F &&predicate) {
        if (predicate(plan)) return plan;
        for (auto child : all_children(plan)) if (auto found = find(child, predicate)) return found;
        return {};
    }
    template<class F> static void foreach(Ptr plan, F &&function) {
        function(plan);
        for (auto child : all_children(plan)) foreach(child, function);
    }
    template<class F> static void foreach_up(Ptr plan, F &&function) {
        for (auto child : all_children(plan)) foreach_up(child, function);
        function(plan);
    }
    template<class T, class F> static std::vector<T> map_plans(Ptr plan, F &&function) {
        std::vector<T> result;
        foreach(plan, [&](Ptr node) { result.push_back(function(node)); });
        return result;
    }
    template<class T, class F> static std::vector<T> flat_map(Ptr plan, F &&function) {
        std::vector<T> result;
        foreach(plan, [&](Ptr node) {
            auto values = function(node);
            result.insert(result.end(), values.begin(), values.end());
        });
        return result;
    }
    template<class T, class F> static std::vector<T> collect(Ptr plan, F &&function) {
        std::vector<T> result;
        foreach(plan, [&](Ptr node) { if (auto value = function(node)) result.push_back(*value); });
        return result;
    }
    static SparkPlan::Children collect_leaves(Ptr);
    template<class T, class F> static std::optional<T> collect_first(Ptr plan, F &&function) {
        if (auto value = function(plan)) return value;
        for (auto child : all_children(plan)) if (auto value = collect_first<T>(child, function)) return value;
        return {};
    }
    static SparkPlan::Children subqueries_all(Ptr);
    template<class T, class F> static std::vector<T> collect_with_subqueries(Ptr plan, F &&function) {
        auto result = collect<T>(plan, function);
        for (auto query : subqueries_all(plan)) {
            auto values = collect<T>(query, function);
            result.insert(result.end(), values.begin(), values.end());
        }
        return result;
    }
    static Ptr strip_aqe_plan(Ptr);
};
} // namespace lemo::execution::adaptive
