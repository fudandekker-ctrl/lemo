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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <map>
#include <set>
#include <tuple>
#include "cspark/catalyst/analysis/time_travel_spec.hpp"

namespace cspark::catalyst {
class AnalyzerBridgeState;

class AnalysisContext {
public:
    using Ptr = std::shared_ptr<AnalysisContext>;
    using Names = std::vector<std::string>;
    using RelationCacheKey = std::pair<Names, std::optional<TimeTravelSpec>>;
    using RelationCache = std::map<RelationCacheKey, LogicalPlan::Ptr>;
    // Snapshot of the CatalogTable view getters used by Analyzer.scala. The
    // catalog adapter owns extraction; this context performs no catalog I/O.
    struct ViewMetadata {
        Names catalog_and_namespace;
        std::vector<Names> referred_temp_view_names;
        std::set<std::string> referred_temp_function_names;
        std::vector<Names> referred_temp_variable_names;
        std::optional<std::string> collation;
    };
    struct Values {
        Names catalog_and_namespace;
        int nested_view_depth = 0;
        int max_nested_view_depth = -1;
        std::shared_ptr<RelationCache> relation_cache = std::make_shared<RelationCache>();
        std::vector<Names> referred_temp_view_names;
        std::shared_ptr<std::set<std::string>> referred_temp_function_names = std::make_shared<std::set<std::string>>();
        std::vector<Names> referred_temp_variable_names;
        LogicalPlan::Ptr outer_plan;
        bool is_execute_immediate = false;
        std::optional<std::string> collation;
    };
    AnalysisContext() = default;
    const Values &values() const { return values_; }
    void set_single_pass_resolver_bridge_state(std::shared_ptr<AnalyzerBridgeState> state) { bridge_state_ = std::move(state); }
    const std::shared_ptr<AnalyzerBridgeState> &get_single_pass_resolver_bridge_state() const { return bridge_state_; }
    static Ptr get();
    static void reset();

    template<class F> static decltype(auto) with_new_analysis_context(F &&action) {
        RestoreScope scope;
        reset();
        return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) with_outer_plan(LogicalPlan::Ptr plan, F &&action) {
        RestoreScope scope;
        auto context = std::make_shared<AnalysisContext>(*get());
        context->values_.outer_plan = std::move(plan);
        set(std::move(context));
        return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) with_execute_immediate_context(F &&action) {
        RestoreScope scope;
        auto context = std::make_shared<AnalysisContext>(*get());
        context->values_.is_execute_immediate = true;
        set(std::move(context));
        return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) with_analysis_context(
        const ViewMetadata &view, int configured_max_nested_view_depth, F &&action) {
        RestoreScope scope;
        const auto original = get();
        auto context = std::make_shared<AnalysisContext>();
        auto &value = context->values_;
        value.catalog_and_namespace = view.catalog_and_namespace;
        value.nested_view_depth = original->values_.nested_view_depth + 1;
        value.max_nested_view_depth = original->values_.max_nested_view_depth == -1 ?
            configured_max_nested_view_depth : original->values_.max_nested_view_depth;
        value.relation_cache = original->values_.relation_cache;
        value.referred_temp_view_names = view.referred_temp_view_names;
        value.referred_temp_function_names = std::make_shared<std::set<std::string>>(view.referred_temp_function_names);
        value.referred_temp_variable_names = view.referred_temp_variable_names;
        value.is_execute_immediate = original->values_.is_execute_immediate;
        value.collation = view.collation;
        set(std::move(context));
        return std::forward<F>(action)();
    }
private:
    class RestoreScope {
    public:
        RestoreScope() : previous_(get()) {}
        ~RestoreScope() { set(std::move(previous_)); }
        RestoreScope(const RestoreScope &) = delete;
        RestoreScope &operator=(const RestoreScope &) = delete;
    private:
        Ptr previous_;
    };
    static void set(Ptr);
    Values values_;
    std::shared_ptr<AnalyzerBridgeState> bridge_state_;
};
} // namespace cspark::catalyst
