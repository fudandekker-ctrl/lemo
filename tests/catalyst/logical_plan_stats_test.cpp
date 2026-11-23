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
#include "cspark/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"
#include <iostream>

// Test-only visitor specializations probe the production cache trait. They do
// not stand in for BasicStatsPlanVisitor's unported operator estimators.
namespace cspark::catalyst {
class CachePlan : public LogicalPlanStats<CachePlan> {
public:
    using Ptr = std::shared_ptr<const CachePlan>;
    using Children = std::vector<Ptr>;
    explicit CachePlan(Children children = {}, Ptr embedded = {}) : children_(std::move(children)), embedded_(std::move(embedded)) {}
    const Children &children() const { return children_; }
    bool cached() const { return stats_cache_.has_value(); }
    const Ptr &embedded() const { return embedded_; }
    Statistics estimate(const StatisticsOptions &options) const {
        if (options.cbo_enabled) ++basic_calls;
        else ++size_calls;
        BigInt bytes = 8;
        for (const auto &child : children_) bytes += child->stats(options).size_in_bytes;
        if (fail_next) { fail_next = false; throw std::runtime_error("estimation failed"); }
        return Statistics(bytes, options.cbo_enabled ? std::optional<BigInt>(2) : std::nullopt, {}, options.cbo_enabled);
    }
    mutable int basic_calls = 0, size_calls = 0;
    mutable bool fail_next = false;
private:
    Children children_;
    Ptr embedded_;
};
template<> class BasicStatsPlanVisitor<CachePlan> {
public:
    static Statistics visit(const CachePlan &plan, const StatisticsOptions &options) { return plan.estimate(options); }
};
template<> class SizeInBytesOnlyStatsPlanVisitor<CachePlan> {
public:
    static Statistics visit(const CachePlan &plan, const StatisticsOptions &options) { return plan.estimate(options); }
};
}
namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void first_configuration_and_invalidation() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = std::make_shared<CachePlan>();
    auto root = std::make_shared<CachePlan>(CachePlan::Children{leaf});
    check(!root->cached() && !leaf->cached(), "construction must not estimate eagerly");
    auto initial = root->stats(bytes_only);
    check(initial.size_in_bytes == 16 && !initial.row_count && !initial.is_runtime, "size-only result cached unchanged");
    auto changed_configuration = root->stats(cbo);
    check(changed_configuration == initial && root->size_calls == 1 && root->basic_calls == 0, "new CBO configuration cannot change cached result");
    check(leaf->size_calls == 1 && leaf->basic_calls == 0, "cache hits cannot revisit children");
    root->invalidate_stats_cache();
    check(!root->cached() && !leaf->cached(), "ordinary children recursively invalidated");
    auto updated = root->stats(cbo);
    check(updated.row_count == 2 && updated.is_runtime && root->basic_calls == 1 && leaf->basic_calls == 1,
        "new configuration first applies after invalidation");
    check(root->stats(bytes_only) == updated && root->size_calls == 1, "cache contract works in both config directions");
    root->invalidate_stats_cache();
    root->invalidate_stats_cache();
    check(!root->cached() && !leaf->cached(), "repeated invalidation is harmless");
}
void failure_and_shared_subtree() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = std::make_shared<CachePlan>();
    auto left = std::make_shared<CachePlan>(CachePlan::Children{leaf});
    auto right = std::make_shared<CachePlan>(CachePlan::Children{leaf});
    auto root = std::make_shared<CachePlan>(CachePlan::Children{left, right});
    root->fail_next = true;
    bool failed = false;
    try { root->stats(cbo); } catch (const std::runtime_error &error) { failed = std::string(error.what()) == "estimation failed"; }
    check(failed && !root->cached() && left->cached() && right->cached(), "exception cannot cache a partial parent result");
    check(leaf->basic_calls == 1, "shared child computed once through its own cache");
    check(root->stats(bytes_only).size_in_bytes == 40 && root->size_calls == 1 && root->basic_calls == 1,
        "retry may use a new configuration after failure");
    check(left->basic_calls == 1 && left->size_calls == 0, "retry preserves already completed child caches");
    root->invalidate_stats_cache();
    check(!leaf->cached() && !left->cached() && !right->cached(), "shared graph invalidation reaches all ordinary descendants");
    root->stats(bytes_only);
    check(leaf->size_calls == 1, "shared leaf still estimated once after invalidation");
}
class OverriddenStatsPlan final : public CachePlan {
public:
    Statistics stats(const StatisticsOptions &) const override { ++override_calls; return Statistics(42, BigInt(7)); }
    mutable int override_calls = 0;
};
void override_dispatch() {
    auto overridden = std::make_shared<OverriddenStatsPlan>();
    auto root = std::make_shared<CachePlan>(CachePlan::Children{overridden});
    check(root->stats({false}).size_in_bytes == 50 && overridden->override_calls == 1,
        "non-final stats retains LogicalPlan override dispatch through ordinary children");
    root->invalidate_stats_cache();
    check(root->stats({true}).size_in_bytes == 50 && overridden->override_calls == 2,
        "cache invalidation does not suppress explicit stats override");
    check(overridden->basic_calls == 0 && overridden->size_calls == 0, "override must not invoke default visitors");
}
void embedded_plan_boundary_and_protected_cache() {
    const StatisticsOptions cbo{true}, bytes_only{false};
    auto leaf = std::make_shared<CachePlan>();
    auto embedded = std::make_shared<CachePlan>();
    auto root = std::make_shared<CachePlan>(CachePlan::Children{leaf}, embedded);
    embedded->stats(cbo); root->stats(bytes_only);
    root->invalidate_stats_cache();
    check(embedded->cached() && !leaf->cached() && !root->cached(), "embedded plan is not an ordinary child");
    check(embedded->stats(bytes_only).row_count == 2 && embedded->basic_calls == 1 && embedded->size_calls == 0,
        "embedded cache remains governed by its own invalidation");
    check(leaf->size_calls == 1 && root->size_calls == 1, "invalidation performs no estimation");
}
}
int main() {
    try { first_configuration_and_invalidation(); failure_and_shared_subtree(); override_dispatch(); embedded_plan_boundary_and_protected_cache();
        std::cout << "LogicalPlanStats cache contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
