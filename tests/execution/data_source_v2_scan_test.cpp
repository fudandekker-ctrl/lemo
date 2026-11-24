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
#include "managed_physical_fixture.hpp"

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace v = e::datasources::v2;
namespace d = duckdb;
using cspark::test::physical::make;
using cspark::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected scan error"); return;
    }
    throw std::runtime_error("expected scan failure: " + message);
}
class State final : public e::PlanningHeapObject {
    using Fields = c::PlanningFields<int, int, int, int, int, int, int, int, int, bool, bool, bool, bool, bool, bool, c::QualifiedNative<c::PlanSchema>, c::FieldCodec<c::Batch::Partitions>::Stored, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &) {
        c::PlanSchema schema{{{"key", d::LogicalType::INTEGER, true, {}, {}}, {"value", d::LogicalType::INTEGER, true, {}, {}}}};
        return {Fields(std::make_tuple(0, 0, 0, 0, 0, 0, 0, 0, 0, false, false, false, false, false, true, c::qualify_native(std::move(schema)), c::FieldCodec<c::Batch::Partitions>::Stored{}, false))};
    }
public:
    using Ptr = e::PlanningBorrow<const State>;
    State(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
    int &builders() const { return fields_.get<0>(); }
    int &builds() const { return fields_.get<1>(); }
    int &batches() const { return fields_.get<2>(); }
    int &partition_calls() const { return fields_.get<3>(); }
    int &preferred_calls() const { return fields_.get<4>(); }
    int &fail_builder() const { return fields_.get<5>(); }
    int &fail_build() const { return fields_.get<6>(); }
    int &fail_batch() const { return fields_.get<7>(); }
    int &fail_partitions() const { return fields_.get<8>(); }
    bool &null_builder() const { return fields_.get<9>(); }
    bool &null_scan() const { return fields_.get<10>(); }
    bool &null_batch() const { return fields_.get<11>(); }
    bool &null_partition() const { return fields_.get<12>(); }
    bool &empty() const { return fields_.get<13>(); }
    bool &readable() const { return fields_.get<14>(); }
    const c::PlanSchema &schema() const { return fields_.get<15>().get(); }
    void observe_snapshot(const c::Batch::Partitions &partitions) const {
        auto access = c::CurrentAccess::get();
        if (!fields_.get<17>()) { fields_.get<16>() = c::FieldCodec<c::Batch::Partitions>::store(access, partitions); fields_.get<17>() = true; }
        else check(c::FieldRead<c::FieldCodec<c::Batch::Partitions>::Stored>::read(access, fields_.get<16>()) == partitions, "concurrent readers share successful partition initialization");
    }
private:
    mutable Fields fields_;
};
class Partition final : public c::InputPartition {
private:
    struct GCArgs { std::tuple<cppgc::Member<const State>, int> fields; };
    friend struct c::NodeFactory<Partition>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state, int split) { return {{access.member(state), split}}; }
public:
    Partition(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::InputPartition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::InputPartition::Trace(visitor); fields_.Trace(visitor); }
    std::vector<std::string> preferred_locations() const override { ++state()->preferred_calls(); return {"worker-" + std::to_string(fields_.get<1>())}; }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const State>, int> fields_;

};
class Batch final : public c::Batch {
private:
    struct GCArgs { std::tuple<cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<Batch>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {{access.member(state)}}; }
public:
    Batch(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::Batch(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::Batch::Trace(visitor); fields_.Trace(visitor); }
    Partitions plan_input_partitions() const override {
        ++state()->partition_calls();
        if (state()->fail_partitions() > 0) { --state()->fail_partitions(); throw std::runtime_error("partition planning failure"); }
        if (state()->null_partition()) return {{}};
        if (state()->empty()) return {};
        return {make<Partition>(state(), 0), make<Partition>(state(), 1)};
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
class Scan final : public c::Scan {
private:
    struct GCArgs { std::tuple<cppgc::Member<const State>, cppgc::Member<const c::Batch>> fields; };
    friend struct c::NodeFactory<Scan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {{access.member(state), access.member(make<Batch>(state))}}; }
public:
    Scan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::Scan(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::Scan::Trace(visitor); fields_.Trace(visitor); }
    c::PlanSchema read_schema() const override { return state()->schema(); }
    c::Batch::Ptr to_batch() const override {
        ++state()->batches();
        if (state()->fail_batch() > 0) { --state()->fail_batch(); throw std::runtime_error("to_batch failure"); }
        return state()->null_batch() ? c::Batch::Ptr{} : c::CurrentAccess::get().local(fields_.get<1>());
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const State>, cppgc::Member<const c::Batch>> fields_;

};
class Builder final : public c::ScanBuilder {
private:
    struct GCArgs { std::tuple<cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<Builder>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {{access.member(state)}}; }
public:
    Builder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::ScanBuilder(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::ScanBuilder::Trace(visitor); fields_.Trace(visitor); }
    c::Scan::Ptr build() const override {
        ++state()->builds();
        if (state()->fail_build() > 0) { --state()->fail_build(); throw std::runtime_error("scan build failure"); }
        return state()->null_scan() ? c::Scan::Ptr{} : make<Scan>(state());
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
class Table final : public c::Table, public c::SupportsRead {
private:
    struct GCArgs { std::tuple<cppgc::Member<const State>> fields; };
    friend struct c::NodeFactory<Table>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {{access.member(state)}}; }
public:
    Table(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::Table(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::Table::Trace(visitor); c::SupportsRead::Trace(visitor); fields_.Trace(visitor); }
    std::string name() const override { return "fixed_native_scan"; }
    c::PlanSchema schema() const override { return state()->schema(); }
    std::vector<c::Column::Ptr> columns() const override {
        std::vector<c::Column::Ptr> columns;
        auto access = c::CurrentAccess::get();
        for (const auto &field : state()->schema().fields)
            columns.push_back(c::Column::create(access, field.name, c::AnnotatedType(field.data_type, field.type_annotations), field.nullable));
        return columns;
    }
    std::set<c::TableCapability> capabilities() const override {
        return state()->readable() ? std::set<c::TableCapability>{c::TableCapability::BATCH_READ} : std::set<c::TableCapability>{};
    }
    e::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override {
        ++state()->builders();
        check(options.get("path") == std::optional<std::string>("fixed://object"), "source options passed to each builder");
        if (state()->fail_builder() > 0) { --state()->fail_builder(); throw std::runtime_error("builder factory failure"); }
        if (state()->null_builder()) return {};
        return make<Builder>(state());
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const State>> fields_;
};
auto relation(const State::Ptr &state) {
    auto access = c::CurrentAccess::get();
    return c::DataSourceV2Relation::create(access, make<Table>(state), {}, {},
        c::CaseInsensitiveStringMap({{"PaTh", "fixed://object"}}));
}
auto build_scan(const State::Ptr &state) {
    auto scanned = cast<c::DataSourceV2ScanRelation>(make<v::V2ScanRelationPushDown>()->apply(relation(state)));
    check(bool(scanned), "ordinary V2 relation receives a real Scan");
    return make<v::BatchScanExec>(scanned->output(), scanned->scan(), e::SparkPlan::Expressions{},
        scanned->ordering(), scanned->relation()->table(), scanned->key_grouped_partitioning());
}
void planning_and_occurrences() {
    auto state = make<State>(); auto source = relation(state);
    auto alias = make<c::Alias>(source->output()[1], "projected_value");
    auto condition = make<c::IsNotNull>(source->output()[0]);
    auto filtered = make<c::Filter>(condition, source);
    auto project = make<c::Project>(c::Project::ProjectList{alias}, filtered);
    auto lowered = make<v::V2ScanRelationPushDown>()->apply(project);
    auto final_project = cast<c::Project>(lowered);
    auto final_filter = cast<c::Filter>(final_project->child());
    auto scan_relation = cast<c::DataSourceV2ScanRelation>(final_filter->child());
    check(final_project->project_list()[0] == alias && final_filter->condition() == condition &&
        scan_relation->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "no-pushdown path preserves Project/Filter and relation ExprId");
    check(state->builders() == 1 && state->builds() == 1 && state->batches() == 0 && state->partition_calls() == 0,
        "builder creates metadata Scan without obtaining execution partitions");
    auto second = make<v::V2ScanRelationPushDown>()->apply(lowered);
    check(second == lowered && state->builders() == 1, "already built ScanRelation is idempotent");
    auto physical = make<v::DataSourceV2Strategy>()->apply(lowered);
    check(physical.size() == 1, "V2 strategy selects ordinary ScanRelation");
    auto pp_project = cast<e::ProjectExec>(physical[0]);
    auto pp_filter = cast<e::FilterExec>(pp_project->child());
    auto pp_scan = cast<v::BatchScanExec>(pp_filter->child());
    check(pp_scan && pp_project->output()[0]->expr_id() == alias->expr_id() &&
        pp_scan->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "strategy retains output identity and post-scan consumers");
    auto prepared = e::prepare_native_batch_plan(physical[0]);
    check(prepared && state->batches() == 0 && state->partition_calls() == 0,
        "ordinary preparation/explain need not materialize batch partitions");
    auto repeated = make<c::Union>(c::LogicalPlan::Children{source, source});
    const auto before = state->builders();
    const auto union_plan = make<v::V2ScanRelationPushDown>()->apply(repeated);
    const auto left = cast<c::DataSourceV2ScanRelation>(union_plan->children()[0]);
    const auto right = cast<c::DataSourceV2ScanRelation>(union_plan->children()[1]);
    check(state->builders() == before + 2 && left->scan() != right->scan(),
        "same shared relation in two occurrences gets independent mutable builders");
    check(left->output()[0]->expr_id() == source->output()[0]->expr_id() &&
        right->output()[0]->expr_id() == source->output()[0]->expr_id(),
        "scan construction preserves identities; analysis owns self-join deduplication");
}
void ordinary_lazy_values_and_copy() {
    e::PlanningHeapHost host;
    auto state_root = host.export_root([](e::PlanningOwnerAccess &) { return make<State>(); });
    auto scan_root = host.export_root([&](e::PlanningOwnerAccess &access) { return build_scan(access.borrow(state_root)); });
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto state = access.borrow(state_root); auto scan = access.borrow(scan_root);
        check(bool(cast<c::UnknownPartitioning>(scan->output_partitioning())) && scan->output_partitioning()->num_partitions() == 0 && state->batches() == 0,
            "ordinary scan output partitioning remains Unknown(0), not invented from split count");
    });
    std::vector<std::thread> threads;
    for (size_t i = 0; i < 8; ++i) threads.emplace_back([&] {
        host.invoke([&](e::PlanningOwnerAccess &access) { access.borrow(state_root)->observe_snapshot(access.borrow(scan_root)->input_partitions()); });
    });
    for (auto &thread : threads) thread.join();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto state = access.borrow(state_root); auto scan = access.borrow(scan_root);
    check(state->batches() == 1 && state->partition_calls() == 1 && scan->partitions().size() == 2 &&
        scan->partitions()[0].size() == 1 && state->preferred_calls() == 0,
        "one split per partition without eager preferred-location or reader calls");
    check(scan->input_partitions()[0]->preferred_locations() == std::vector<std::string>{"worker-0"},
        "partition host preference remains a separate provider contract");
    auto copied = cast<v::BatchScanExec>(scan->clone());
    check(copied && copied->scan() == scan->scan() && copied->output()[0]->expr_id() == scan->output()[0]->expr_id(),
        "ordinary clone retains Scan and output identity");
    check(copied->fast_equals(*scan) && copied->hash_code() == scan->hash_code(),
        "source equality/hash use the common real Batch");
    auto renamed = cast<v::BatchScanExec>(scan->map_expressions([](const c::Expression::Ptr &expression) {
        return cast<c::AttributeReference>(expression)->with_name("renamed");
    }));
    check(renamed && renamed->output()[0]->name() == "renamed" && renamed->output()[0]->expr_id() == scan->output()[0]->expr_id(),
        "copy changes names without rebinding ids or enforcing scan field names");
    rejects([&] { scan->execute(); }, "SparkPlan native RDD backend unavailable");
    rejects([&] { scan->execute_columnar(); }, "distributed native Task input backend");
    auto empty_state = make<State>(); empty_state->empty() = true;
    auto empty = build_scan(empty_state);
    check(empty->input_partitions().empty() && empty->partitions().empty(), "empty split set is retained without synthetic task");
    });
    scan_root.reset(); state_root.reset(); host.collect(); host.close();
}

void failures_and_capability_boundaries() {
    auto state = make<State>(); state->fail_batch() = 1; state->fail_partitions() = 1;
    auto scan = build_scan(state);
    rejects([&] { scan->input_partitions(); }, "to_batch failure");
    rejects([&] { scan->input_partitions(); }, "partition planning failure");
    check(scan->input_partitions().size() == 2 && state->batches() == 2 && state->partition_calls() == 2,
        "ordinary lazy values retry their own failed initializer while retaining successful parent batch");
    for (int failure = 0; failure < 3; ++failure) {
        auto bad = make<State>();
        if (failure == 0) bad->fail_builder() = 1;
        if (failure == 1) bad->fail_build() = 1;
        if (failure == 2) bad->readable() = false;
        auto logical = relation(bad);
        rejects([&] { make<v::V2ScanRelationPushDown>()->apply(logical); },
            failure == 0 ? "builder factory failure" : failure == 1 ? "scan build failure" : "SupportsRead and BATCH_READ");
        if (failure != 2) check(bool(make<v::V2ScanRelationPushDown>()->apply(logical)), "retry builds a fresh occurrence after failure");
    }
    for (bool factory : {true, false}) {
        auto null_result = make<State>();
        null_result->null_builder() = factory;
        null_result->null_scan() = !factory;
        rejects([&] { make<v::V2ScanRelationPushDown>()->apply(relation(null_result)); }, "returned null");
    }
    auto null_batch = make<State>(); null_batch->null_batch() = true;
    rejects([&] { build_scan(null_batch)->batch(); }, "returned null");
    auto null_partition = make<State>(); null_partition->null_partition() = true;
    auto invalid_parts = build_scan(null_partition);
    rejects([&] { invalid_parts->input_partitions(); }, "null InputPartition");
    null_partition->null_partition() = false;
    check(invalid_parts->input_partitions().size() == 2, "invalid partitions do not publish partial lazy state");
    auto source = relation(state);
    auto physical = build_scan(state);
    rejects([&] { make<v::BatchScanExec>(e::SparkPlan::Attributes{physical->output()[0]}, physical->scan(), e::SparkPlan::Expressions{}, c::SortOrder::Ordering{}, source->table()); }, "width differs");
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{c::Literal::true_literal()}, c::SortOrder::Ordering{}, source->table()); }, "runtime filtering");
    auto ordering = c::SortOrder::Ordering{make<c::SortOrder>(physical->output()[0], c::SortDirection::ascending())};
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{}, ordering, source->table()); }, "reported ordering");
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{}, c::SortOrder::Ordering{}, source->table(),
        e::SparkPlan::Expressions{physical->output()[0]}); }, "storage partition joins");
    check(make<v::DataSourceV2Strategy>()->apply(source).empty(), "unbuilt DataSourceV2Relation does not silently bypass scan planning");
}
}
int main() {
    try {
        cspark::test::physical::owner_run(planning_and_occurrences);
        ordinary_lazy_values_and_copy();
        cspark::test::physical::owner_run(failures_and_capability_boundaries);
        std::cout << "native V2 batch scan planning passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
