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
#include "cspark/execution/adaptive/query_stage_exec.hpp"
#include "cspark/execution/adaptive/logical_query_stage.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
#include <thread>
#include <atomic>
#include <thread>
#include <type_traits>
namespace {
namespace c = cspark::catalyst; namespace e = cspark::execution; namespace aq = e::adaptive;
using PP = e::SparkPlan::Ptr; using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Input final : public e::SparkPlan {
public:
    Input(Attributes output, Children children = {}, bool columnar = true, bool row = false)
        : output_(std::move(output)), children_(std::move(children)), columnar_(columnar), row_(row) {}
    const Children &children() const override { return children_; }
    Attributes output() const override { return output_; }
    bool supports_columnar() const override { return columnar_; }
    bool supports_row_based() const override { return row_; }
    c::PartitioningPtr output_partitioning() const override { return std::make_shared<c::SinglePartition>(); }
    c::SortOrder::Ordering output_ordering() const override {
        return output_.empty() ? c::SortOrder::Ordering{} : c::SortOrder::Ordering{std::make_shared<c::SortOrder>(output_[0], c::SortDirection::ascending())};
    }
    mutable int rows = 0, columns = 0, broadcasts = 0, cleanups = 0;
    void cleanup_resources() const override { ++cleanups; }
    std::string node_name() const override { return "StageInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Input>(output_, std::move(children), columnar_, row_); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "fixture expressions"); return copy_with_children(children_); }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input = static_cast<const Input &>(other); return output_ == input.output_ && columnar_ == input.columnar_ && row_ == input.row_;
    }
    size_t parameter_hash() const override { return output_.size(); }
    BatchRDDPtr do_execute() const override { ++rows; return {}; }
    BatchRDDPtr do_execute_columnar() const override { ++columns; return {}; }
    std::any do_execute_broadcast() const override { ++broadcasts; return std::string("opaque broadcast fixture"); }
private:
    const Attributes output_; const Children children_; const bool columnar_, row_;
};
class Stage final : public aq::ExchangeQueryStageExec {
public:
    Stage(int32_t id, PP plan, c::Statistics stats) : ExchangeQueryStageExec(id, plan, plan->canonicalized(), "Stage"), stats_(std::move(stats)) {}
    mutable int submissions = 0, cancellations = 0, statistics_reads = 0;
    mutable std::string reason;
    bool fail_submit = false;
    c::Statistics get_runtime_statistics() const override { ++statistics_reads; return stats_; }
    void publish(std::any result) const { result_option_->set(std::optional<std::any>(std::move(result))); }
    void publish_error(std::exception_ptr error) const { error_->set(std::optional<std::exception_ptr>(std::move(error))); }
    std::shared_ptr<const aq::ExchangeQueryStageExec> new_reuse_instance(int32_t id, Attributes output) const override {
        // Fixture for the source shared-cell contract; concrete Exchange/output
        // remapping is intentionally not supplied by this abstract-stage test.
        check(output == this->output(), "fixture reuses the same output layout only");
        auto reuse = std::make_shared<Stage>(id, plan(), stats_);
        reuse->result_option_ = result_option_; reuse->error_ = error_;
        return reuse;
    }
    std::string node_name() const override { return "StageFixture"; }
protected:
    MaterializationFuture do_materialize() const override {
        ++submissions; if (fail_submit) throw std::runtime_error("synchronous materialize failure");
        std::promise<std::any> promise; promise.set_value(17); return promise.get_future().share();
    }
    void do_cancel(const std::string &value) const override { ++cancellations; reason = value; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "query stage remains leaf"); return std::make_shared<Stage>(id(), plan(), stats_);
    }
private:
    const c::Statistics stats_;
};
auto attribute() { return std::make_shared<c::AttributeReference>("k", duckdb::LogicalType::INTEGER); }
void stage_contract() {
    static_assert(std::is_abstract_v<aq::QueryStageExec> && std::is_abstract_v<aq::ExchangeQueryStageExec>);
    auto k = attribute(); auto input = std::make_shared<Input>(e::SparkPlan::Attributes{k});
    c::ColumnStat column; column.distinct_count = 7;
    c::Statistics raw(-12, c::BigInt(-4), c::AttributeMap<c::ColumnStat>({{k, column}}));
    auto stage = std::make_shared<Stage>(41, input, raw); PP physical = stage;
    check(physical->id() == 41 && stage->name() == "Stage-41", "stage id overrides base physical id");
    check(stage->children().empty() && stage->plan() == input && stage->output() == input->output(), "stage hides retained plan from ordinary children");
    check(!stage->compute_stats() && stage->statistics_reads == 0 && !stage->has_failed(), "unmaterialized stage has no runtime stats read");
    check(std::any_cast<int>(stage->materialize().get()) == 17, "materialization delegates native owner future");
    stage->materialize();
    check(stage->submissions == 2 && !stage->is_materialized(), "base adds neither once flag nor automatic future completion publication");
    struct Payload {
        explicit Payload(std::shared_ptr<int> count) : copies(std::move(count)) {}
        Payload(const Payload &other) : copies(other.copies) { ++*copies; }
        std::shared_ptr<int> copies;
    };
    auto copies = std::make_shared<int>(0);
    stage->publish(Payload(copies)); const auto copy_count = *copies;
    check(stage->is_materialized() && stage->compute_stats() && *copies == copy_count,
        "reading completion/statistics never copies the materialization payload");
    auto reused = stage->new_reuse_instance(42, stage->output());
    stage->publish(std::nullptr_t{});
    check(stage->is_materialized() && reused->is_materialized(), "Some(null) differs from not materialized and reuse sees shared result");
    const auto stats = stage->compute_stats();
    check(stats && stats->size_in_bytes == 0 && stats->row_count == c::BigInt(0) && stats->is_runtime &&
        stats->attribute_stats.contains(*k), "runtime size/rows clipped without losing attribute stats");
    stage->publish_error(std::make_exception_ptr(std::runtime_error("selected output failure")));
    check(stage->has_failed() && reused->has_failed() && stage->is_materialized(), "error cell shared independently from result cell");
    stage->cancel("query cancelled"); check(stage->cancellations == 1 && stage->reason == "query cancelled", "cancel delegates and retains reason");
    check(stage->supports_columnar() && !stage->supports_row_based() &&
        stage->output_ordering()[0]->fast_equals(*input->output_ordering()[0]), "capabilities and ordering delegate");
    stage->execute(); stage->execute_columnar(); stage->execute_broadcast_value();
    check(input->rows == 1 && input->columns == 1 && input->broadcasts == 1, "three execution paths delegate to retained plan");
    stage->cleanup_resources(); check(input->cleanups == 1, "stage cleanup delegates retained plan exactly once");
    auto clone = std::dynamic_pointer_cast<const Stage>(stage->clone());
    check(clone && clone->id() == 41 && clone->plan() == input && !clone->is_materialized() && !clone->has_failed(),
        "ordinary clone retains non-child plan and starts fresh transient facts; reuse alone shares cells");
    check(stage->canonicalized()->fast_equals(*input->canonicalized()), "Exchange stage canonical identity uses frozen pre-optimization plan");
    auto pending = std::make_shared<Stage>(44, input, c::Statistics(3)); pending->fail_submit = true;
    bool failed = false; try { pending->materialize(); } catch (const std::runtime_error &) { failed = true; }
    check(failed && !pending->has_failed() && !pending->is_materialized(), "synchronous submission failure is left to AQE event owner");
    auto slot = std::make_shared<aq::detail::AtomicStageReference<std::optional<std::any>>>();
    std::thread publisher([&] { for (int i = 0; i < 1000; ++i) slot->set(std::optional<std::any>(i)); });
    for (int i = 0; i < 1000; ++i) if (auto result = slot->get(); result->has_value()) check(std::any_cast<int>(**result) >= 0, "publication retains whole value");
    publisher.join(); check(std::any_cast<int>(**slot->get()) == 999, "atomic reference final publication visible");
}
// Reproduce the pinned JVM graph with real LP/PP objects. This test-only raw
// tag write deliberately bypasses the unqualified-domain production guard;
// it is evidence for the ownership problem, not a proposed cleanup mechanism.
void pinned_back_link_lifetime() {
    std::weak_ptr<const e::SparkPlan> physical;
    std::weak_ptr<const c::LogicalPlan> logical;
    struct Cleanup {
        std::weak_ptr<const e::SparkPlan> &physical;
        ~Cleanup() { if (auto plan = physical.lock()) plan->unset_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG); }
    } cleanup{physical};
    {
        auto k = attribute();
        auto input = std::make_shared<Input>(e::SparkPlan::Attributes{k});
        auto stage = std::make_shared<Stage>(51, input, c::Statistics(1));
        auto source = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k});
        auto wrapper = std::make_shared<aq::LogicalQueryStage>(source, stage);
        physical = stage; logical = wrapper;
        stage->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG, LP(wrapper));
        check(stage->logical_link() == wrapper && wrapper->physical_spark_plan() == stage,
            "pinned strategy/logicalLink path retains the same LP and PP identities");
    }
    check(!physical.expired() && !logical.expired(),
        "source-shaped strong cycle retains both real nodes after external roots are gone");
    {
        auto retained = physical.lock();
        retained->unset_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG);
    }
    check(physical.expired() && logical.expired(),
        "controlled test cleanup removes the cycle; no retained graph escapes this fixture");

    // A deterministic interleaving, not a collector: sample the LP before
    // an external root handoff, then the PP after it. Even an unchanged graph
    // cannot yield a coherent root snapshot from independent use_count reads.
    {
        auto k = attribute();
        auto input = std::make_shared<Input>(e::SparkPlan::Attributes{k});
        PP external_physical = std::make_shared<Stage>(52, input, c::Statistics(1));
        auto source = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k});
        {
            auto wrapper = std::make_shared<aq::LogicalQueryStage>(source, external_physical);
            physical = external_physical; logical = wrapper;
            external_physical->set_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG, LP(wrapper));
        }
        auto physical_pin = physical.lock();
        auto logical_pin = logical.lock();
        constexpr long internal_references = 1, observer_pins = 1;
        check(physical_pin.use_count() == 3 && logical_pin.use_count() == 2,
            "fixture has one internal edge and one observer pin per node, plus the external PP root");
        const auto observed_logical_roots = logical_pin.use_count() - internal_references - observer_pins;
        LP external_logical = external_physical->logical_link();
        external_physical.reset();
        const auto observed_physical_roots = physical_pin.use_count() - internal_references - observer_pins;
        check(observed_logical_roots == 0 && observed_physical_roots == 0,
            "independent count samples can report no external roots across a legal root handoff");
        check(logical_pin.use_count() == 3 && external_logical == logical_pin &&
                std::dynamic_pointer_cast<const aq::LogicalQueryStage>(external_logical)->physical_spark_plan() == physical_pin,
            "the external LP root still retains the same live graph despite the incoherent samples");
        physical_pin->unset_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG);
    }
    check(physical.expired() && logical.expired(),
        "root-handoff counterexample releases all fixture nodes after controlled cleanup");
}
void logical_stats() {
    auto k = attribute(); auto logical = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k});
    c::StatisticsOptions options; options.local_relation_row_count_in_tests = true;
    auto input = std::make_shared<Input>(e::SparkPlan::Attributes{k});
    auto stage = std::make_shared<Stage>(1, input, c::Statistics(8, c::BigInt(0)));
    auto bridge = std::make_shared<aq::LogicalQueryStage>(logical, stage, options);
    check(bridge->children().empty() && bridge->logical_plan() == logical &&
        bridge->physical_plan()->as_tree_node().get() == stage.get(), "existential QueryPlan role retains same PP object without reverse dependency");
    const auto old_link = stage->logical_link();
    bool rejected = false;
    try { stage->set_logical_link(bridge); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && stage->logical_link() == old_link, "unqualified AQE back-link refuses before mutating tags or forming shared ownership cycle");
    auto parent = std::make_shared<c::Project>(c::Project::ProjectList{k}, bridge);
    rejected = false;
    try { input->set_logical_link(parent); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && !input->logical_link(), "ancestor logical plan containing stage also requires lifecycle adapter");
    auto scalar = std::make_shared<c::ScalarSubquery>(bridge);
    auto expression_parent = std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(scalar, "subquery")}, std::make_shared<c::OneRowRelation>());
    rejected = false;
    try { input->set_logical_link(expression_parent); } catch (const std::logic_error &) { rejected = true; }
    check(rejected && !input->logical_link(), "stage inside expression subquery cannot form an unqualified back-link");
    check(bridge->is_direct_stage() && !bridge->is_materialized() && bridge->stats(options) == logical->stats(options), "pending stage falls back to original LP stats");
    stage->publish(17);
    check(bridge->is_materialized(), "materialization query reads live stage fact");
    bridge->invalidate_stats_cache(); auto stats = bridge->stats(options);
    check(stats.is_runtime && stats.size_in_bytes == 8 && stats.row_count == c::BigInt(0) && bridge->max_rows() == 0,
        "existing LP statistics cache consumes published runtime stats after owner invalidation");
    auto result = std::make_shared<c::Alias>(std::make_shared<c::Literal>(duckdb::Value::INTEGER(1)), "one");
    auto global = std::make_shared<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{result}, stage);
    auto global_bridge = std::make_shared<aq::LogicalQueryStage>(logical, global, options);
    check(global_bridge->stats(options).row_count == c::BigInt(1) && !global_bridge->is_direct_stage() && global_bridge->is_materialized(),
        "zero-row stage under global ordered aggregate has one output row");
    e::aggregate::HashAggregateSupport metadata{{}, {}, "metadata fixture; no backend execution", 0, true};
    auto global_hash = std::make_shared<e::aggregate::HashAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::HashAggregateExec::NamedList{}, e::aggregate::HashAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::HashAggregateExec::NamedList{result}, stage, metadata);
    check(aq::LogicalQueryStage(logical, global_hash, options).stats(options).row_count == c::BigInt(1), "global hash base family gets the same empty-input adjustment");
    auto grouped = std::make_shared<e::aggregate::SortAggregateExec>(std::nullopt, false, std::nullopt,
        e::aggregate::SortAggregateExec::NamedList{k}, e::aggregate::SortAggregateExec::AggregateList{}, e::SparkPlan::Attributes{}, 0,
        e::aggregate::SortAggregateExec::NamedList{k}, stage);
    check(aq::LogicalQueryStage(logical, grouped, options).stats(options).row_count == c::BigInt(0), "grouped aggregate does not get global one-row adjustment");
    auto pending = std::make_shared<Stage>(2, input, c::Statistics(99, c::BigInt(99)));
    auto siblings = std::make_shared<Input>(e::SparkPlan::Attributes{k}, e::SparkPlan::Children{pending, stage});
    aq::LogicalQueryStage sibling_bridge(logical, siblings, options);
    check(sibling_bridge.is_materialized() && sibling_bridge.stats(options) == logical->stats(options),
        "isMaterialized is any stage, while collectFirst stops on first unmaterialized stage");
    c::BigInt huge = std::numeric_limits<int64_t>::max(); huge += 1;
    auto large = std::make_shared<Stage>(3, input, c::Statistics(1, huge)); large->publish(1);
    check(aq::LogicalQueryStage(logical, large, options).max_rows() == std::numeric_limits<int64_t>::max(), "maxRows upper bound saturates at Long.MaxValue");
    auto unknown = std::make_shared<Stage>(4, input, c::Statistics(5)); unknown->publish(1);
    check(!aq::LogicalQueryStage(logical, unknown, options).max_rows(), "unknown runtime row count remains unknown");
    auto repartition = std::make_shared<c::Repartition>(3, true, logical);
    aq::LogicalQueryStage partitioned(repartition, stage, options);
    check(partitioned.tree_pattern_bits().contains_all_patterns({c::TreePattern::LOGICAL_QUERY_STAGE, c::TreePattern::REPARTITION_OPERATION}),
        "repartition stage keeps both original tree patterns");
    auto clone = std::dynamic_pointer_cast<const aq::LogicalQueryStage>(bridge->clone());
    check(clone && clone->logical_plan() == logical && clone->physical_spark_plan() == stage, "logical leaf clone keeps both non-child plans");
}
}
int main() { try { stage_contract(); pinned_back_link_lifetime(); logical_stats(); } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; } }
