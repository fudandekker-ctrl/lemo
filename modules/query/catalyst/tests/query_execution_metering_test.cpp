#include "gtest_runner.hpp"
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
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using namespace lemo::catalyst;
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}
void check_totals(const QueryExecutionMetering &meter, int64_t time, int64_t runs,
        int64_t effective_runs, int64_t effective_time) {
    const auto metrics = meter.get_metrics();
    check(metrics.time == time && metrics.num_runs == runs &&
        metrics.num_effective_runs == effective_runs && metrics.time_effective == effective_time,
        "snapshot totals differ from the recorded invocations");
    check(meter.total_time() == metrics.time && meter.total_num_runs() == metrics.num_runs &&
        meter.total_num_effective_runs() == metrics.num_effective_runs &&
        meter.total_effective_time() == metrics.time_effective, "public getters differ from a quiescent snapshot");
}
class Node : public TreeNode<Node> {
protected:
    Node(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : TreeNode(access, std::move(origin)) {}
};
class Value final : public LeafLike<Node> {
private:
    using Base = LeafLike<Node>;
    friend struct lemo::catalyst::NodeFactory<Value>;
    using GCArgs = std::tuple<PreparedOrigin, Base::PreparedChildren, int>;
    static GCArgs prepare(PlanningOwnerAccess &access, int value) {
        return {capture_origin(), Base::prepare_children(access, {}), value};
    }
public:
    Value(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(std::get<0>(args)), std::move(std::get<1>(args))), value_(std::get<2>(args)) {}
    std::string node_name() const override { return "Value"; }
    std::string arg_string(int32_t) const override { return std::to_string(value_); }
    std::string code_arguments() const override { return std::to_string(value_); }
    JsonFields json_fields() const override { return {{"value", std::to_string(value_)}}; }
protected:
    bool same_parameters(const Node &other) const override { return value_ == dynamic_cast<const Value &>(other).value_; }
    size_t parameter_hash() const override { return std::hash<int>{}(value_); }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("metering Value is a leaf");
        auto access = lemo::execution::CurrentAccess::get();
        return NodeFactory<Value>::make(access, value_);
    }
private:
    int value_;
};
constexpr const char *failed_rule = "metering-validation-failure";
class InvalidRewrite final : public Rule<Node> {
private:
    friend struct lemo::catalyst::NodeFactory<InvalidRewrite>;
    using GCArgs = std::tuple<std::string>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {failed_rule}; }
public:
    InvalidRewrite(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(std::get<0>(args))) {}
    Ptr apply(const Ptr &) const override {
        auto access = lemo::execution::CurrentAccess::get(); return NodeFactory<Value>::make(access, 0);
    }
};
class RejectingExecutor final : public RuleExecutor<Node> {
private:
    friend struct lemo::catalyst::NodeFactory<RejectingExecutor>;
    using GCArgs = std::tuple<cppgc::Member<const InvalidRewrite>>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return {access.member(NodeFactory<InvalidRewrite>::make(access))}; }
public:
    RejectingExecutor(PlanningOwnerAccess &access, GCArgs &&args) noexcept : RuleExecutor(access), rewrite_(std::get<0>(args)) {}
    void Trace(cppgc::Visitor *visitor) const override { visitor->Trace(rewrite_); RuleExecutor::Trace(visitor); }
protected:
    std::string name() const override { return "MeteringValidation"; }
    std::vector<Batch> batches() const override {
        auto access = lemo::execution::CurrentAccess::get();
        return {{"validation", fixed_point(1), {access.local(rewrite_)}}};
    }
    RuleExecutorSettings settings() const override {
        RuleExecutorSettings result; result.full_validation = true; return result;
    }
    std::optional<std::string> validate_plan_changes(const Ptr &before, const Ptr &after) const override {
        return before == after ? std::nullopt : std::optional<std::string>("invalid replacement");
    }
private:
    cppgc::Member<const InvalidRewrite> rewrite_;
};
void failed_validation_visibility() {
    auto &meter = QueryExecutionMetering::global();
    meter.reset_metrics();
    struct ResetMetrics {
        QueryExecutionMetering &meter;
        ~ResetMetrics() { meter.reset_metrics(); }
    } reset{meter};
    // Spark RuleExecutor.scala:245-275 records effective metrics before validation,
    // then total time/runs only after validation succeeds. Exercise that real path.
    try {
        lemo::execution::PlanningHeapHost host;
        host.invoke([](PlanningOwnerAccess &access) {
            auto executor = NodeFactory<RejectingExecutor>::make(access);
            executor->execute(NodeFactory<Value>::make(access, 1));
        });
        throw std::runtime_error("expected validation failure");
    } catch (const PlanValidationError &error) {
        check(error.error_class() == "PLAN_VALIDATION_FAILED_RULE_IN_BATCH", "wrong validation failure");
    }
    const auto failed = meter.get_metrics();
    check(failed.num_effective_runs == 1 && failed.num_runs == 0 && failed.time == 0,
        "failed validation must retain effective metrics without successful totals");
    check_totals(meter, 0, 0, 1, failed.time_effective);
    check(meter.dump_time_spent().find(failed_rule) == std::string::npos,
        "effective-only name is absent from Spark timeMap keys and dump rows");
    // AtomicLongMap.addAndGet(name, 0) still records a timeMap key.
    meter.inc_execution_time_by(failed_rule, 0);
    const auto visible = meter.dump_time_spent();
    check(visible.find(failed_rule) != std::string::npos && visible.find("1 / 0") != std::string::npos &&
        visible.find(std::to_string(failed.time_effective) + " / 0") != std::string::npos,
        "zero total-time update must expose the retained effective metrics");
    check_totals(meter, 0, 0, 1, failed.time_effective);
    meter.reset_metrics();
    meter.inc_num_effective_execution(failed_rule);
    check(meter.dump_time_spent().find(failed_rule) == std::string::npos,
        "reset must clear a previously visible timeMap key");
    meter.reset_metrics();
    check_totals(meter, 0, 0, 0, 0);
}
void independent_counters_and_sorted_rows() {
    QueryExecutionMetering meter;
    check(meter.dump_time_spent().find("Total number of runs: 0\n") != std::string::npos,
        "empty dump must remain usable (SPARK-27243)");
    meter.inc_num_execution("runs-only");
    meter.inc_time_effective_execution_by("effective-time-only", 7);
    meter.inc_num_effective_execution("effective-count-only");
    check_totals(meter, 0, 1, 1, 7);
    auto dump = meter.dump_time_spent();
    check(dump.find("Total number of runs: 1\n") != std::string::npos &&
        dump.find("runs-only") == std::string::npos && dump.find("effective-time-only") == std::string::npos &&
        dump.find("effective-count-only") == std::string::npos,
        "all independent maps contribute totals, but only timeMap contributes row names");
    // Normal effective and ineffective successful invocations retain numeric rows
    // and descending time order; equal-time order is intentionally unspecified.
    meter.inc_num_effective_execution("slow");
    meter.inc_time_effective_execution_by("slow", 300);
    meter.inc_execution_time_by("slow", 300);
    meter.inc_num_execution("slow");
    meter.inc_execution_time_by("fast", 100);
    meter.inc_num_execution("fast");
    check_totals(meter, 400, 3, 2, 307);
    dump = meter.dump_time_spent();
    check(dump.find("Total number of runs: 3\n") != std::string::npos &&
        dump.find("slow") < dump.find("fast"), "dump totals must include hidden names and rows sort by total time");
    const auto slow = dump.substr(dump.find("slow"), dump.find('\n', dump.find("slow")) - dump.find("slow"));
    const auto fast = dump.substr(dump.find("fast"), dump.find('\n', dump.find("fast")) - dump.find("fast"));
    check(slow.find("300 / 300") != std::string::npos && slow.find("1 / 1") != std::string::npos &&
        fast.find("0 / 100") != std::string::npos && fast.find("0 / 1") != std::string::npos,
        "successful dump rows preserve effective and total values");
    meter.reset_metrics();
    check_totals(meter, 0, 0, 0, 0);
    check(meter.dump_time_spent().find("slow") == std::string::npos, "reset removes dump rows");
}
void concurrent_accumulation() {
    QueryExecutionMetering meter;
    constexpr int workers = 4, invocations = 250;
    std::vector<std::thread> threads;
    for (int worker = 0; worker < workers; ++worker) {
        threads.emplace_back([&, worker] {
            const auto name = "parallel-" + std::to_string(worker);
            for (int run = 0; run < invocations; ++run) {
                meter.inc_num_effective_execution(name);
                meter.inc_time_effective_execution_by(name, 2);
                meter.inc_execution_time_by(name, 3);
                meter.inc_num_execution(name);
                // Observe snapshots during writes without requiring a four-map
                // transaction or per-query isolation that the source does not offer.
                if (run % 50 == 0) {
                    (void)meter.get_metrics();
                    (void)meter.dump_time_spent();
                }
            }
        });
    }
    for (auto &thread : threads) thread.join();
    constexpr int64_t total = workers * invocations;
    check_totals(meter, total * 3, total, total, total * 2);
    const auto dump = meter.dump_time_spent();
    for (int worker = 0; worker < workers; ++worker) {
        check(dump.find("parallel-" + std::to_string(worker)) != std::string::npos,
            "concurrent timeMap name was lost");
    }
}
} // namespace

TEST(CatalystQueryExecutionMetering, FailedValidationVisibility) {
    failed_validation_visibility();
}

TEST(CatalystQueryExecutionMetering, IndependentCountersAndSortedRows) {
    independent_counters_and_sorted_rows();
}

TEST(CatalystQueryExecutionMetering, ConcurrentAccumulation) {
    concurrent_accumulation();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
