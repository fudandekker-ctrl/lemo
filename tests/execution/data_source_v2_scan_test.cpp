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
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/execution/native_preparations.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/catalog/supports_read.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <atomic>
#include <iostream>
#include <thread>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace v = e::datasources::v2;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected scan error"); return;
    }
    throw std::runtime_error("expected scan failure: " + message);
}
struct State {
    std::atomic<int> builders{0}, builds{0}, batches{0}, partition_calls{0}, preferred_calls{0};
    mutable int fail_builder = 0, fail_build = 0, fail_batch = 0, fail_partitions = 0;
    bool null_builder = false, null_scan = false, null_batch = false, null_partition = false;
    bool empty = false, readable = true;
    c::PlanSchema schema{{{"key", d::LogicalType::INTEGER, true, {}, {}},
        {"value", d::LogicalType::INTEGER, true, {}, {}}}};
};
class Partition final : public c::InputPartition {
public:
    Partition(std::shared_ptr<State> state, int split) : state_(std::move(state)), split_(split) {}
    std::vector<std::string> preferred_locations() const override { ++state_->preferred_calls; return {"worker-" + std::to_string(split_)}; }
private:
    const std::shared_ptr<State> state_;
    const int split_;
};
class Batch final : public c::Batch {
public:
    explicit Batch(std::shared_ptr<State> state) : state_(std::move(state)) {}
    Partitions plan_input_partitions() const override {
        ++state_->partition_calls;
        if (state_->fail_partitions > 0) { --state_->fail_partitions; throw std::runtime_error("partition planning failure"); }
        if (state_->null_partition) return {{}};
        if (state_->empty) return {};
        return {std::make_shared<Partition>(state_, 0), std::make_shared<Partition>(state_, 1)};
    }
private:
    const std::shared_ptr<State> state_;
};
class Scan final : public c::Scan {
public:
    explicit Scan(std::shared_ptr<State> state) : state_(std::move(state)), batch_(std::make_shared<Batch>(state_)) {}
    c::PlanSchema read_schema() const override { return state_->schema; }
    c::Batch::Ptr to_batch() const override {
        ++state_->batches;
        if (state_->fail_batch > 0) { --state_->fail_batch; throw std::runtime_error("to_batch failure"); }
        return state_->null_batch ? c::Batch::Ptr{} : batch_;
    }
private:
    const std::shared_ptr<State> state_;
    const c::Batch::Ptr batch_;
};
class Builder final : public c::ScanBuilder {
public:
    explicit Builder(std::shared_ptr<State> state) : state_(std::move(state)) {}
    c::Scan::Ptr build() override {
        ++state_->builds;
        if (state_->fail_build > 0) { --state_->fail_build; throw std::runtime_error("scan build failure"); }
        return state_->null_scan ? c::Scan::Ptr{} : std::make_shared<Scan>(state_);
    }
private:
    const std::shared_ptr<State> state_;
};
class Table final : public c::SupportsRead {
public:
    explicit Table(std::shared_ptr<State> state) : state_(std::move(state)) {}
    std::string name() const override { return "fixed_native_scan"; }
    c::PlanSchema schema() const override { return state_->schema; }
    std::vector<c::Column::Ptr> columns() const override {
        std::vector<c::Column::Ptr> columns;
        for (const auto &field : state_->schema.fields)
            columns.push_back(c::Column::create(field.name, c::AnnotatedType(field.data_type, field.type_annotations), field.nullable));
        return columns;
    }
    std::set<c::TableCapability> capabilities() const override {
        return state_->readable ? std::set<c::TableCapability>{c::TableCapability::BATCH_READ} : std::set<c::TableCapability>{};
    }
    std::unique_ptr<c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override {
        ++state_->builders;
        check(options.get("path") == std::optional<std::string>("fixed://object"), "source options passed to each builder");
        if (state_->fail_builder > 0) { --state_->fail_builder; throw std::runtime_error("builder factory failure"); }
        if (state_->null_builder) return {};
        return std::make_unique<Builder>(state_);
    }
private:
    const std::shared_ptr<State> state_;
};
auto relation(const std::shared_ptr<State> &state) {
    return c::DataSourceV2Relation::create(std::make_shared<Table>(state), {}, {},
        c::CaseInsensitiveStringMap({{"PaTh", "fixed://object"}}));
}
auto build_scan(const std::shared_ptr<State> &state) {
    auto scanned = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(v::V2ScanRelationPushDown().apply(relation(state)));
    check(bool(scanned), "ordinary V2 relation receives a real Scan");
    return std::make_shared<v::BatchScanExec>(scanned->output(), scanned->scan(), e::SparkPlan::Expressions{},
        scanned->ordering(), scanned->relation()->table(), scanned->key_grouped_partitioning());
}
void planning_and_occurrences() {
    auto state = std::make_shared<State>(); auto source = relation(state);
    auto alias = std::make_shared<c::Alias>(source->output()[1], "projected_value");
    auto condition = std::make_shared<c::IsNotNull>(source->output()[0]);
    auto filtered = std::make_shared<c::Filter>(condition, source);
    auto project = std::make_shared<c::Project>(c::Project::ProjectList{alias}, filtered);
    auto lowered = v::V2ScanRelationPushDown().apply(project);
    auto final_project = std::dynamic_pointer_cast<const c::Project>(lowered);
    auto final_filter = std::dynamic_pointer_cast<const c::Filter>(final_project->child());
    auto scan_relation = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(final_filter->child());
    check(final_project->project_list()[0] == alias && final_filter->condition() == condition &&
        scan_relation->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "no-pushdown path preserves Project/Filter and relation ExprId");
    check(state->builders == 1 && state->builds == 1 && state->batches == 0 && state->partition_calls == 0,
        "builder creates metadata Scan without obtaining execution partitions");
    auto second = v::V2ScanRelationPushDown().apply(lowered);
    check(second == lowered && state->builders == 1, "already built ScanRelation is idempotent");
    auto physical = v::DataSourceV2Strategy().apply(lowered);
    check(physical.size() == 1, "V2 strategy selects ordinary ScanRelation");
    auto pp_project = std::dynamic_pointer_cast<const e::ProjectExec>(physical[0]);
    auto pp_filter = std::dynamic_pointer_cast<const e::FilterExec>(pp_project->child());
    auto pp_scan = std::dynamic_pointer_cast<const v::BatchScanExec>(pp_filter->child());
    check(pp_scan && pp_project->output()[0]->expr_id() == alias->expr_id() &&
        pp_scan->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "strategy retains output identity and post-scan consumers");
    auto prepared = e::prepare_native_batch_plan(physical[0]);
    check(prepared && state->batches == 0 && state->partition_calls == 0,
        "ordinary preparation/explain need not materialize batch partitions");
    auto repeated = std::make_shared<c::Union>(c::LogicalPlan::Children{source, source});
    const auto before = state->builders.load();
    const auto union_plan = v::V2ScanRelationPushDown().apply(repeated);
    const auto left = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(union_plan->children()[0]);
    const auto right = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(union_plan->children()[1]);
    check(state->builders == before + 2 && left->scan() != right->scan(),
        "same shared relation in two occurrences gets independent mutable builders");
    check(left->output()[0]->expr_id() == source->output()[0]->expr_id() &&
        right->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "scan construction preserves identities; analysis owns self-join deduplication");
}
void ordinary_lazy_values_and_copy() {
    auto state = std::make_shared<State>(); auto scan = build_scan(state);
    check(dynamic_cast<const c::UnknownPartitioning *>(scan->output_partitioning().get()) &&
        scan->output_partitioning()->num_partitions() == 0 && state->batches == 0,
        "ordinary scan output partitioning remains Unknown(0), not invented from split count");
    std::vector<std::thread> threads;
    std::vector<const c::Batch::Partitions *> snapshots(8);
    for (size_t i = 0; i < snapshots.size(); ++i)
        threads.emplace_back([&, i] { snapshots[i] = &scan->input_partitions(); });
    for (auto &thread : threads) thread.join();
    for (const auto *snapshot : snapshots) check(snapshot == snapshots[0], "concurrent readers share successful partition initialization");
    check(state->batches == 1 && state->partition_calls == 1 && scan->partitions().size() == 2 &&
        scan->partitions()[0].size() == 1 && state->preferred_calls == 0,
        "one split per partition without eager preferred-location or reader calls");
    check(scan->input_partitions()[0]->preferred_locations() == std::vector<std::string>{"worker-0"},
        "partition host preference remains a separate provider contract");
    auto copied = std::dynamic_pointer_cast<const v::BatchScanExec>(scan->clone());
    check(copied && copied->scan() == scan->scan() && copied->output()[0]->expr_id() == scan->output()[0]->expr_id(),
        "ordinary clone retains Scan and output identity");
    check(copied->fast_equals(*scan) && copied->hash_code() == scan->hash_code(),
        "source equality/hash use the common real Batch");
    auto renamed = std::dynamic_pointer_cast<const v::BatchScanExec>(scan->map_expressions([](const c::Expression::Ptr &expression) {
        return std::dynamic_pointer_cast<const c::AttributeReference>(expression)->with_name("renamed");
    }));
    check(renamed && renamed->output()[0]->name() == "renamed" && renamed->output()[0]->expr_id() == scan->output()[0]->expr_id(),
        "copy changes names without rebinding ids or enforcing scan field names");
    rejects([&] { scan->execute(); }, "SparkPlan native RDD backend unavailable");
    rejects([&] { scan->execute_columnar(); }, "distributed native Task input backend");
    auto empty_state = std::make_shared<State>(); empty_state->empty = true;
    auto empty = build_scan(empty_state);
    check(empty->input_partitions().empty() && empty->partitions().empty(), "empty split set is retained without synthetic task");
}
void failures_and_capability_boundaries() {
    auto state = std::make_shared<State>(); state->fail_batch = 1; state->fail_partitions = 1;
    auto scan = build_scan(state);
    rejects([&] { scan->input_partitions(); }, "to_batch failure");
    rejects([&] { scan->input_partitions(); }, "partition planning failure");
    check(scan->input_partitions().size() == 2 && state->batches == 2 && state->partition_calls == 2,
        "ordinary lazy values retry their own failed initializer while retaining successful parent batch");
    for (int failure = 0; failure < 3; ++failure) {
        auto bad = std::make_shared<State>();
        if (failure == 0) bad->fail_builder = 1;
        if (failure == 1) bad->fail_build = 1;
        if (failure == 2) bad->readable = false;
        auto logical = relation(bad);
        rejects([&] { v::V2ScanRelationPushDown().apply(logical); },
            failure == 0 ? "builder factory failure" : failure == 1 ? "scan build failure" : "SupportsRead and BATCH_READ");
        if (failure != 2) check(bool(v::V2ScanRelationPushDown().apply(logical)), "retry builds a fresh occurrence after failure");
    }
    for (bool factory : {true, false}) {
        auto null_result = std::make_shared<State>();
        null_result->null_builder = factory;
        null_result->null_scan = !factory;
        rejects([&] { v::V2ScanRelationPushDown().apply(relation(null_result)); }, "returned null");
    }
    auto null_batch = std::make_shared<State>(); null_batch->null_batch = true;
    rejects([&] { build_scan(null_batch)->batch(); }, "returned null");
    auto null_partition = std::make_shared<State>(); null_partition->null_partition = true;
    auto invalid_parts = build_scan(null_partition);
    rejects([&] { invalid_parts->input_partitions(); }, "null InputPartition");
    null_partition->null_partition = false;
    check(invalid_parts->input_partitions().size() == 2, "invalid partitions do not publish partial lazy state");
    auto source = relation(state);
    auto physical = build_scan(state);
    rejects([&] { v::BatchScanExec(e::SparkPlan::Attributes{physical->output()[0]}, physical->scan(), {}, {}, source->table()); }, "width differs");
    rejects([&] { v::BatchScanExec(physical->output(), physical->scan(), {c::Literal::true_literal()}, {}, source->table()); }, "runtime filtering");
    auto ordering = c::SortOrder::Ordering{std::make_shared<c::SortOrder>(physical->output()[0], c::SortDirection::ascending())};
    rejects([&] { v::BatchScanExec(physical->output(), physical->scan(), {}, ordering, source->table()); }, "reported ordering");
    rejects([&] { v::BatchScanExec(physical->output(), physical->scan(), {}, {}, source->table(),
        e::SparkPlan::Expressions{physical->output()[0]}); }, "storage partition joins");
    check(v::DataSourceV2Strategy().apply(source).empty(), "unbuilt DataSourceV2Relation does not silently bypass scan planning");
}
}
int main() {
    try {
        planning_and_occurrences();
        ordinary_lazy_values_and_copy();
        failures_and_capability_boundaries();
        std::cout << "native V2 batch scan planning passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
