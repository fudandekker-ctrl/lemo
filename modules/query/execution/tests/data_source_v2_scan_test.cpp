#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/datasources/v2/delete_from_table_exec.hpp"
#include "lemo/execution/datasources/v2/truncate_table_exec.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/execution/datasources/v2/existing_table_write_execs.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "gtest_runner.hpp"
#include "lemo/execution/datasources/v2/push_down_utils.hpp"
#include "lemo/execution/datasources/v2/v2_expression_utils.hpp"
#include "lemo/execution/datasources/v2/write_preparation.hpp"
#include "lemo/execution/datasources/v2/distribution_and_ordering_utils.hpp"
#include "lemo/catalyst/catalog/supports_write.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/connector/write/supports_overwrite_v2.hpp"
#include "lemo/catalyst/connector/write/supports_dynamic_overwrite.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/catalog/functions/partition_transform_function.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include "lemo/catalyst/expressions/least.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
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
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include <atomic>
#include <future>
#include <iostream>
#include <thread>
#include "managed_physical_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace v = e::datasources::v2;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) == std::string::npos)
            throw std::runtime_error("expected scan error containing [" + message + "], got [" + error.what() + "]");
        return;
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
    void set_schema(c::PlanSchema schema) const { fields_.get<15>() = c::qualify_native(std::move(schema)); }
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
        if (state()->null_partition()) return {make<Partition>(state(), 0), {}};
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
class RuntimeFilteringScan final : public c::SupportsRuntimeV2Filtering {
    struct GCArgs { cppgc::Member<const State> state; };
    friend struct c::NodeFactory<RuntimeFilteringScan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) {
        return {access.member(state)};
    }
public:
    RuntimeFilteringScan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::SupportsRuntimeV2Filtering(access), state_(args.state) {}
    void Trace(cppgc::Visitor *visitor) const override {
        c::Scan::Trace(visitor);
        visitor->Trace(state_);
    }
    c::PlanSchema read_schema() const override { return state()->schema(); }
    References filter_attributes() const override { return {}; }
    c::Batch::Ptr to_batch() const override {
        ++state()->batches();
        return make<Batch>(state());
    }
    void filter(const Predicates &predicates) const override {
        check(!state()->empty(), "successful runtime filter is applied once");
        check(predicates.size() == 1 && predicates.front()->name() == "IN" &&
            predicates.front()->children().size() == 1, "empty membership translates to IN with only its field");
        state()->empty() = true;
    }
private:
    State::Ptr state() const { return c::CurrentAccess::get().local(state_); }
    cppgc::Member<const State> state_;
};
class EmptyMembershipRuntime final : public e::InSubqueryRuntime {
    struct GCArgs {};
    friend struct c::NodeFactory<EmptyMembershipRuntime>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    EmptyMembershipRuntime(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : InSubqueryRuntime(access) {}
    e::CollectedSubqueryResult::Ptr select_values(e::CollectedSubqueryResult::Ptr rows,
        const d::LogicalType &, bool) const override { return rows; }
    e::SubqueryResultBroadcast::Ptr broadcast(e::CollectedSubqueryResult::Ptr) const override { return {}; }
    e::PlanningBorrow<const c::InSet> make_in_set(c::Expression::Ptr input,
        e::CollectedSubqueryResult::Ptr values) const override {
        check(values && values->row_count() == 0, "connector translation reads a completed empty result");
        return make<c::InSet>(input, c::LiteralValueSet{});
    }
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
    return c::DataSourceRelation::create(access, make<Table>(state), {}, {},
        c::CaseInsensitiveStringMap({{"PaTh", "fixed://object"}}));
}
auto build_scan(const State::Ptr &state) {
    auto scanned = cast<c::DataSourceScanRelation>(make<v::V2ScanRelationPushDown>()->apply(relation(state)));
    check(bool(scanned), "ordinary V2 relation receives a real Scan");
    return make<v::BatchScanExec>(scanned->output(), scanned->scan(), e::SparkPlan::Expressions{},
        scanned->ordering(), scanned->relation()->table(), scanned->key_grouped_partitioning());
}
void scan_holder_description_contracts() {
    auto state = make<State>();
    const auto source = relation(state);
    const auto builder = make<Builder>(state);
    c::LogicalPlan::Attributes attributes;
    for (int i = 0; i < 27; ++i) attributes.push_back(make<c::AttributeReference>("holder_" + std::to_string(i), d::LogicalType::INTEGER));
    auto holder = make<v::ScanBuilderHolder>(attributes, source, builder);
    auto equal = make<v::ScanBuilderHolder>(attributes, source, builder);
    auto changed = attributes; changed.back() = attributes.back()->with_name("changed");
    auto different = make<v::ScanBuilderHolder>(changed, source, builder);
    check(holder->fast_equals(*equal) && holder->hash_code() == equal->hash_code() && !holder->fast_equals(*different),
        "source Product equality includes every output attribute, relation and actual builder identity");
    check(!holder->fast_equals(*make<v::ScanBuilderHolder>(attributes, source, make<Builder>(state))), "separate builders retain service identity");
    check(holder->children().empty() && holder->inner_children().empty() && holder->expressions().size() == 27 && holder->resolved() &&
        holder->as_code().find("holder_26") != std::string::npos && holder->to_json().find("holder_26") != std::string::npos &&
        holder->to_json().find("builder") != std::string::npos && holder->to_json().find("relation") != std::string::npos,
        "holder has three complete Product diagnostics, output expressions and no ordinary or inner children");
    const auto defaults = holder->pushed_down_operators();
    check(!defaults->aggregation() && !defaults->sample() && !defaults->limit() && !defaults->offset() &&
        defaults->sort_values().empty() && defaults->pushed_predicates().empty() && holder->pushed_aggregate_output_map().size() == 0, "all seven non-Product states start empty");
    const auto aggregate = make<c::connector::aggregate::Aggregation>(std::vector<c::connector::aggregate::AggregateFunc::Ptr>{}, c::connector::Expression::Children{});
    const auto predicate = make<c::connector::filter::PredicateValue>("opaque", c::connector::Expression::Children{});
    holder->set_aggregate(aggregate, attributes, c::AttributeMap<c::Expression::Ptr>({{attributes.front(), source->output().front()}}));
    const auto order = make<c::connector::SortValue>(make<c::connector::FieldReference>(std::vector<std::string>{"key"}),
        c::connector::SortDirection::Ascending, c::connector::NullOrdering::NullsFirst);
    holder->set_ordering({order});
    holder->set_limit(0); holder->set_offset(-1); holder->set_sample({0.0, 1.0, false, 42}); holder->set_predicates({predicate});
    check(holder->fast_equals(*equal) && holder->pushed_aggregate() == aggregate && holder->pushed_aggregate_output_map().size() == 1 && holder->pushed_down_operators()->sort_values().size() == 1,
        "non-Product pushdown state is shared mutability and excluded from equality");
    EXPECT_THROW(holder->set_output(c::LogicalPlan::Attributes{attributes.front(), {}}), std::invalid_argument);
    check(holder->output() == attributes, "invalid trailing output does not publish a partial output list");
    EXPECT_THROW(holder->set_predicates({predicate, {}}), std::invalid_argument);
    EXPECT_THROW(holder->set_ordering({order, {}}), std::invalid_argument);
    const auto retained = holder->pushed_down_operators();
    check(retained->pushed_predicates().size() == 1 && retained->pushed_predicates()[0] == predicate &&
        retained->sort_values().size() == 1 && retained->sort_values()[0] == order,
        "invalid trailing predicate or ordering leaves previously published state intact");
    const auto rejected_aggregate = make<c::connector::aggregate::Aggregation>(
        std::vector<c::connector::aggregate::AggregateFunc::Ptr>{}, c::connector::Expression::Children{});
    EXPECT_THROW(holder->set_aggregate(rejected_aggregate, c::LogicalPlan::Attributes{attributes.front(), {}},
        c::AttributeMap<c::Expression::Ptr>{}), std::invalid_argument);
    EXPECT_THROW(holder->set_aggregate({}, attributes, c::AttributeMap<c::Expression::Ptr>{}), std::invalid_argument);
    check(holder->pushed_aggregate() == aggregate && holder->output() == attributes &&
        holder->pushed_aggregate_output_map().size() == 1,
        "failed aggregate update preserves aggregate, output and expression map as one published state");
    const c::TreeNodeTag<std::string> tag{"holder-tag"}; holder->set_tag_value(tag, std::string("kept"));
    auto clone = cast<v::ScanBuilderHolder>(holder->clone());
    check(clone && clone->fast_equals(*holder) && clone->builder() == builder && clone->relation() == source && clone->get_tag_value(tag) == "kept" &&
        !clone->pushed_aggregate() && clone->pushed_aggregate_output_map().size() == 0 && !clone->pushed_down_operators()->sample() &&
        !clone->pushed_down_operators()->limit() && !clone->pushed_down_operators()->offset() && clone->pushed_down_operators()->pushed_predicates().empty() && clone->pushed_down_operators()->sort_values().empty(),
        "source Product clone resets seven non-Product states while preserving provider identities and tree tags");
    holder->set_output(changed);
    check(holder->output().back()->name() == "changed" && !holder->fast_equals(*equal), "source var output changes Product equality independently of aggregation");
    auto rewritten = cast<v::ScanBuilderHolder>(equal->map_expressions([](const c::Expression::Ptr &expression) { return cast<c::Attribute>(expression)->with_name("rewritten"); }));
    check(rewritten && rewritten->output().front()->name() == "rewritten" && rewritten->builder() == builder && !rewritten->pushed_aggregate(), "output expression copy retains actual builder and resets non-Product state");
    rejects([&] { make<v::ScanBuilderHolder>(c::LogicalPlan::Attributes{c::UnresolvedAttribute::quoted("x")}, source, builder); }, "requires AttributeReference");
    check(state->builders() == 0 && state->builds() == 0 && state->batches() == 0 && state->partition_calls() == 0,
        "holder descriptions and copies never ask a provider to build or execute scans");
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
    auto scan_relation = cast<c::DataSourceScanRelation>(final_filter->child());
    check(final_project->project_list()[0]->fast_equals(*alias) && final_project->project_list()[0]->expr_id() == alias->expr_id() &&
        final_filter->condition()->fast_equals(*condition) && scan_relation->output()[0]->expr_id() == source->output()[0]->expr_id(),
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
    const auto left = cast<c::DataSourceScanRelation>(union_plan->children()[0]);
    const auto right = cast<c::DataSourceScanRelation>(union_plan->children()[1]);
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
    std::vector<std::future<void>> readers;
    for (size_t i = 0; i < 8; ++i) readers.push_back(std::async(std::launch::async, [&] {
        host.invoke([&](e::PlanningOwnerAccess &access) { access.borrow(state_root)->observe_snapshot(access.borrow(scan_root)->input_partitions()); });
    }));
    for (auto &reader : readers) reader.get();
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
        rejects([&] { make<v::V2ScanRelationPushDown>()->apply(relation(null_result)); },
            factory ? "SupportsRead returned no ScanBuilder" : "ScanBuilder returned no Scan");
    }
    auto null_batch = make<State>(); null_batch->null_batch() = true;
    rejects([&] { build_scan(null_batch)->batch(); }, "returned null");
    auto null_partition = make<State>(); null_partition->null_partition() = true;
    auto invalid_parts = build_scan(null_partition);
    rejects([&] { invalid_parts->input_partitions(); }, "null InputPartition");
    null_partition->null_partition() = false;
    const auto recovered_parts = invalid_parts->input_partitions();
    check(recovered_parts.size() == 2 && invalid_parts->input_partitions() == recovered_parts &&
        null_partition->partition_calls() == 2,
        "a valid partition preceding a null one is not published; the complete retry is cached");
    auto source = relation(state);
    auto physical = build_scan(state);
    rejects([&] { make<v::BatchScanExec>(e::SparkPlan::Attributes{physical->output()[0]}, physical->scan(), e::SparkPlan::Expressions{}, c::SortOrder::Ordering{}, source->table()); }, "width differs");
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{c::Literal::true_literal()}, c::SortOrder::Ordering{}, source->table()); }, "runtime filtering");
    auto ordering = c::SortOrder::Ordering{make<c::SortOrder>(physical->output()[0], c::SortDirection::ascending())};
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{}, ordering, source->table()); }, "reported ordering");
    rejects([&] { make<v::BatchScanExec>(physical->output(), physical->scan(), e::SparkPlan::Expressions{}, c::SortOrder::Ordering{}, source->table(),
        e::SparkPlan::Expressions{physical->output()[0]}); }, "storage partition joins");
    const auto empty_reports = make<v::BatchScanExec>(physical->output(), physical->scan(),
        e::SparkPlan::Expressions{}, c::SortOrder::Ordering{}, source->table(), e::SparkPlan::Expressions{});
    const auto copy = cast<v::BatchScanExec>(empty_reports->clone());
    check(copy && copy->key_grouped_partitioning() && copy->key_grouped_partitioning()->empty() &&
        copy->ordering() && copy->ordering()->empty(),
        "explicit empty scan reports survive physical plan copying");
    check(cast<c::UnknownPartitioning>(copy->output_partitioning()) && copy->output_ordering().empty(),
        "empty scan reports confer neither partitioning nor ordering guarantees");
    check(make<v::DataSourceV2Strategy>()->apply(source).empty(), "unbuilt DataSourceRelation does not silently bypass scan planning");
}
void runtime_filter_replans_inputs() {
    auto state = make<State>();
    auto source = relation(state);
    auto scan = make<RuntimeFilteringScan>(state);
    auto physical = build_scan(state);
    auto output = physical->output();
    auto subquery = make<e::SubqueryExec>("pruning", physical);
    auto runtime = make<EmptyMembershipRuntime>();
    const auto pruning = [&](c::Expression::Ptr key, e::CollectedSubqueryResult::Ptr result) {
        return make<c::DynamicPruningExpression>(make<e::InSubqueryExec>(
            key, subquery, c::ExprId(10), runtime, true, e::SubqueryResultBroadcast::Ptr{}, result));
    };
    const auto batch_scan = [&](e::SparkPlan::Expressions filters) {
        return make<v::BatchScanExec>(output, scan, std::move(filters), std::nullopt, source->table());
    };

    auto disabled = batch_scan({make<c::DynamicPruningExpression>(c::Literal::true_literal())});
    check(disabled->input_partitions().size() == 2 && state->batches() == 1 && !state->empty(),
        "disabled pruning plans the original inputs without invoking the connector filter");
    auto unfinished = batch_scan({pruning(output.front(), {})});
    rejects([&] { unfinished->input_partitions(); }, "has not finished");
    check(!state->empty(), "unfinished membership does not mutate connector partitions");

    const auto first = pruning(output[0], {});
    const auto second = pruning(output[1], {});
    const auto original_order = batch_scan({first, second});
    const auto reversed_order = batch_scan({second, disabled->runtime_filters().front(), first});
    const auto left = cast<v::BatchScanExec>(original_order->canonicalized())->runtime_filters();
    const auto right = cast<v::BatchScanExec>(reversed_order->canonicalized())->runtime_filters();
    check(left.size() == 2 && right.size() == 2 &&
        left[0]->fast_equals(*right[0]) && left[1]->fast_equals(*right[1]),
        "canonicalization normalizes the predicate conjunction and drops disabled pruning");
    check(reversed_order->runtime_filters().front() == second,
        "canonicalization preserves the actual connector filter order");

    auto filtered = batch_scan({pruning(output.front(), e::CollectedPlanResult::empty({output.front()}))});
    check(filtered->expressions().size() == output.size() + 1, "subquery is reachable through the scan expression tree");
    auto filtered_original = filtered->batch();
    state->fail_partitions() = 1;
    rejects([&] { filtered->input_partitions(); }, "partition planning failure");
    const auto batches_before_retry = state->batches();
    check(filtered->input_partitions().empty() && filtered->batch() == filtered_original &&
        state->batches() == batches_before_retry + 1, "retry uses a freshly planned filtered batch with stable original identity");
    check(filtered->input_partitions().empty() && state->batches() == batches_before_retry + 1,
        "successful empty input snapshot is cached");
}

}

static int run_contract() {
    try {
        lemo::test::initialize_planner_conf();
        lemo::test::physical::owner_run(scan_holder_description_contracts);
        lemo::test::physical::owner_run(planning_and_occurrences);
        ordinary_lazy_values_and_copy();
        lemo::test::physical::owner_run(failures_and_capability_boundaries);
        lemo::test::physical::owner_run(runtime_filter_replans_inputs);
        std::cout << "native V2 batch scan planning passed\n"; return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(SparkDataSourceV2Scan, DataSourceScanLazyValuesAndResultIdentity) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}


TEST(SparkDataSourceV2Scan, UnsupportedPushdownKeepsExactResidualsWithoutBuildingScan) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto state = make<State>();
        const auto builder = make<Builder>(state);
        const auto source = relation(state);
        const c::Expression::Children filters{source->output()[0], source->output()[0]};
        const auto pushed = v::PushDownUtils::push_filters(builder, filters);
        ASSERT_TRUE(std::holds_alternative<v::PushDownUtils::V1Filters>(pushed.pushed));
        EXPECT_TRUE(std::get<v::PushDownUtils::V1Filters>(pushed.pushed).empty());
        EXPECT_EQ(pushed.post_scan, filters);
        EXPECT_FALSE(v::PushDownUtils::push_table_sample(builder, 0, 1, false, 7));
        EXPECT_EQ(v::PushDownUtils::push_limit(builder, 0), std::make_pair(false, false));
        EXPECT_FALSE(v::PushDownUtils::push_offset(builder, 0));
        EXPECT_EQ(v::PushDownUtils::push_top_n(builder, {}, 0), std::make_pair(false, false));
        EXPECT_THROW(v::PushDownUtils::push_filters({}, filters), std::invalid_argument);
        EXPECT_THROW(v::PushDownUtils::push_table_sample({}, 0, 1, false, 7), std::invalid_argument);
        EXPECT_THROW(v::PushDownUtils::push_limit({}, 0), std::invalid_argument);
        EXPECT_THROW(v::PushDownUtils::push_offset({}, 0), std::invalid_argument);
        EXPECT_THROW(v::PushDownUtils::push_top_n({}, {}, 0), std::invalid_argument);
        EXPECT_EQ(state->builds(), 0);
        EXPECT_EQ(state->batches(), 0);
    });
}

TEST(SparkDataSourceV2Scan, ReadSchemaRemappingKeepsSourceExprIdsAndRefusesUnknownFields) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto original = source->output();
        ASSERT_GE(original.size(), 2U);
        c::PlanSchema schema;
        for (const auto &attribute : {original[1], original[0]})
            schema.fields.push_back({attribute->name(), attribute->data_type(), attribute->nullable(),
                                     attribute->metadata(), attribute->type_annotations()});
        const auto output = v::PushDownUtils::to_output_attrs(schema, source);
        ASSERT_EQ(output.size(), 2U);
        EXPECT_EQ(output[0]->expr_id(), original[1]->expr_id());
        EXPECT_EQ(output[1]->expr_id(), original[0]->expr_id());
        EXPECT_EQ(output[0]->data_type(), original[1]->data_type());
        EXPECT_TRUE(v::PushDownUtils::to_output_attrs(c::PlanSchema{}, source).empty());
        schema.fields[1].name = "not_in_source";
        EXPECT_THROW(v::PushDownUtils::to_output_attrs(schema, source), std::out_of_range);
        EXPECT_THROW(v::PushDownUtils::to_output_attrs(schema, {}), std::invalid_argument);
        EXPECT_EQ(source->output(), original);
    });
}


namespace {
class CapabilityPushdownBuilder final : public c::ScanBuilder, public c::SupportsPushDownLimit,
        public c::SupportsPushDownTopN, public c::SupportsPushDownOffset, public c::SupportsPushDownTableSample {
    struct GCArgs {};
    friend struct c::NodeFactory<CapabilityPushdownBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    CapabilityPushdownBuilder(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::ScanBuilder(access) {}
    c::Scan::Ptr build() const override { throw std::logic_error("pushdown must not build scan"); }
    bool push_limit(int32_t limit) const override {
        last_limit = limit;
        if (fail) throw std::domain_error("fixture limit failure");
        return accepted;
    }
    bool push_top_n(const Ordering &ordering, int32_t limit) const override {
        last_limit = limit;
        check(ordering.empty(), "forward exact empty ordering");
        return accepted;
    }
    bool is_partially_pushed() const override { ++partial_reads; return partial; }
    bool push_offset(int32_t offset) const override { last_offset = offset; return accepted; }
    bool push_table_sample(double lower, double upper, bool replacement, int64_t seed) const override {
        check(lower == 0.25 && upper == 0.75 && replacement && seed == INT64_MAX,
            "sample parameters retain exact bounds, replacement and signed seed");
        return accepted;
    }
    void Trace(cppgc::Visitor *visitor) const override {
        c::ScanBuilder::Trace(visitor); c::SupportsPushDownLimit::Trace(visitor);
        c::SupportsPushDownTopN::Trace(visitor); c::SupportsPushDownOffset::Trace(visitor);
        c::SupportsPushDownTableSample::Trace(visitor);
    }
    mutable int32_t last_limit = 0, last_offset = 0;
    mutable int partial_reads = 0;
    mutable bool accepted = false, partial = false, fail = false;
};
}

TEST(SparkDataSourceV2Scan, PushdownCapabilitiesSeparateAcceptanceFromPartialStatus) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto builder = make<CapabilityPushdownBuilder>();
        for (bool accepted : {false, true}) for (bool partial : {false, true}) {
            builder->accepted = accepted;
            builder->partial = partial;
            builder->partial_reads = 0;
            const auto expected = std::make_pair(accepted, accepted && partial);
            EXPECT_EQ(v::PushDownUtils::push_limit(builder, -7), expected);
            EXPECT_EQ(builder->last_limit, -7);
            EXPECT_EQ(v::PushDownUtils::push_top_n(builder, {}, 19), expected);
            EXPECT_EQ(builder->last_limit, 19);
            EXPECT_EQ(builder->partial_reads, accepted ? 2 : 0);
            EXPECT_EQ(v::PushDownUtils::push_offset(builder, -3), accepted);
            EXPECT_EQ(builder->last_offset, -3);
            EXPECT_EQ(v::PushDownUtils::push_table_sample(builder, 0.25, 0.75, true, INT64_MAX), accepted);
        }
        builder->fail = true;
        builder->partial_reads = 0;
        EXPECT_THROW(v::PushDownUtils::push_limit(builder, 5), std::domain_error);
        EXPECT_EQ(builder->partial_reads, 0);
    });
}


namespace {
class FilterPushdownBuilder final : public c::ScanBuilder, public c::SupportsPushDownV2Filters {
    struct GCArgs {};
    friend struct c::NodeFactory<FilterPushdownBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    FilterPushdownBuilder(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::ScanBuilder(access) {}
    c::Scan::Ptr build() const override { throw std::logic_error("filter pushdown must not build scan"); }
    Predicates push_predicates(const Predicates &predicates) const override {
        ++calls;
        check(predicates.size() == 3, "only three translatable occurrences reach provider");
        if (mode == 1) return {};
        if (mode == 2) return {make<c::connector::filter::PredicateValue>("foreign", c::connector::Expression::Children{})};
        return {predicates[1], predicates[0]};
    }
    Predicates pushed_predicates() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        c::ScanBuilder::Trace(visitor); c::SupportsPushDownV2Filters::Trace(visitor);
    }
    mutable int mode = 0, calls = 0;
};
}

TEST(SparkDataSourceV2Scan, FilterPushdownRebuildsProviderResidualsBeforeUntranslatedExpressions) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto first = make<c::IsNotNull>(source->output()[0]);
        const auto second = make<c::IsNotNull>(source->output()[1]);
        const auto untranslated = make<c::Greatest>(c::Expression::Children{source->output()[0], source->output()[1]});
        const c::Expression::Children filters{first, untranslated, second, first};
        const auto builder = make<FilterPushdownBuilder>();
        const auto residual = v::PushDownUtils::push_filters(builder, filters);
        const c::Expression::Children expected{second, first, untranslated};
        EXPECT_EQ(residual.post_scan, expected);
        EXPECT_TRUE(std::holds_alternative<v::PushDownUtils::V2Filters>(residual.pushed));
        builder->mode = 1;
        const auto accepted = v::PushDownUtils::push_filters(builder, filters);
        EXPECT_EQ(accepted.post_scan, c::Expression::Children{untranslated});
        builder->mode = 2;
        EXPECT_THROW(v::PushDownUtils::push_filters(builder, filters), std::logic_error);
        EXPECT_EQ(builder->calls, 3);
        EXPECT_EQ(filters[0], first);
        EXPECT_EQ(filters[3], first);
    });
}


namespace {
class RequiredColumnBuilder final : public c::ScanBuilder, public c::SupportsPushDownRequiredColumns {
    using Fields = c::PlanningFields<cppgc::Member<const State>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<RequiredColumnBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, State::Ptr state) { return {Fields(std::make_tuple(access.member(state)))}; }
    State::Ptr state() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
public:
    RequiredColumnBuilder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::ScanBuilder(access), fields_(std::move(args.fields)) {}
    void prune_columns(const c::PlanSchema &schema) const override { ++prunes; state()->set_schema(schema); }
    c::Scan::Ptr build() const override {
        ++state()->builds();
        return state()->null_scan() ? c::Scan::Ptr{} : make<Scan>(state());
    }
    void Trace(cppgc::Visitor *visitor) const override {
        c::ScanBuilder::Trace(visitor); c::SupportsPushDownRequiredColumns::Trace(visitor); fields_.Trace(visitor);
    }
    mutable int prunes = 0;
private:
    Fields fields_;
};
}

TEST(SparkDataSourceV2Scan, RequiredColumnPruningUsesSourceOrderAndKeepsExprIdsWithoutBatchExecution) {
    const auto conf = lemo::test::initialize_planner_conf();
    for (bool nested : {false, true}) {
        conf->set_conf_string("spark.sql.optimizer.nestedSchemaPruning.enabled", nested ? "true" : "false");
        lemo::execution::PlanningHeapHost heap;
        heap.invoke([](e::PlanningOwnerAccess &) {
            const auto state = make<State>();
            const auto source = relation(state);
            const auto original = source->output();
            const auto builder = make<RequiredColumnBuilder>(state);
            const std::vector<c::NamedExpressionPtr> projects{original[1], original[1]};
            const auto pruned = v::PushDownUtils::prune_columns(builder, source, projects, {});
            ASSERT_EQ(pruned.output.size(), 1U);
            EXPECT_EQ(pruned.output[0]->expr_id(), original[1]->expr_id());
            EXPECT_EQ(state->schema().fields[0].name, original[1]->name());
            EXPECT_EQ(builder->prunes, 1);
            EXPECT_EQ(state->builds(), 1);
            const auto with_filter = v::PushDownUtils::prune_columns(builder, source, projects,
                {make<c::IsNotNull>(original[0])});
            ASSERT_EQ(with_filter.output.size(), 2U);
            EXPECT_EQ(with_filter.output[0]->expr_id(), original[0]->expr_id());
            EXPECT_EQ(with_filter.output[1]->expr_id(), original[1]->expr_id());
            const auto zero = v::PushDownUtils::prune_columns(builder, source, {}, {});
            EXPECT_TRUE(zero.output.empty());
            EXPECT_TRUE(state->schema().fields.empty());
            state->null_scan() = true;
            EXPECT_THROW(v::PushDownUtils::prune_columns(builder, source, projects, {}), std::logic_error);
            EXPECT_THROW(v::PushDownUtils::prune_columns({}, source, {}, {}), std::invalid_argument);
            EXPECT_THROW(v::PushDownUtils::prune_columns(builder, {}, {}, {}), std::invalid_argument);
            EXPECT_EQ(source->output(), original);
            EXPECT_EQ(state->batches(), 0);
            EXPECT_EQ(state->partition_calls(), 0);
        });
    }
}


TEST(SparkDataSourceV2Scan, NestedPruningKeepsRequestedChildrenAndFilterDependencies) {
    const auto conf = lemo::test::initialize_planner_conf();
    for (bool nested : {false, true}) {
        conf->set_conf_string("spark.sql.optimizer.nestedSchemaPruning.enabled", nested ? "true" : "false");
        lemo::execution::PlanningHeapHost heap;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            const auto state = make<State>();
            const auto structure = d::LogicalType::STRUCT({{"first", d::LogicalType::INTEGER},
                                                          {"second", d::LogicalType::VARCHAR}});
            state->set_schema(c::PlanSchema{{{"record", structure, true, {}, {}}}});
            const auto source = relation(state);
            const auto root = source->output()[0];
            const auto first = make<c::GetStructField>(root, 0);
            const auto second = make<c::GetStructField>(root, 1);
            const auto named = make<c::Alias>(first, "selected");
            const auto builder = make<RequiredColumnBuilder>(state);
            const auto pruned = v::PushDownUtils::prune_columns(builder, source, {named}, {});
            ASSERT_EQ(pruned.output.size(), 1U);
            const auto expected = nested ? d::LogicalType::STRUCT({{"first", d::LogicalType::INTEGER}}) : structure;
            EXPECT_EQ(pruned.output[0]->data_type(), expected);
            EXPECT_EQ(pruned.output[0]->expr_id(), root->expr_id());
            const auto filtered = v::PushDownUtils::prune_columns(builder, source, {named},
                {make<c::IsNotNull>(second)});
            ASSERT_EQ(filtered.output.size(), 1U);
            EXPECT_EQ(filtered.output[0]->data_type(), structure);
            const auto whole = v::PushDownUtils::prune_columns(builder, source, {root, named}, {});
            ASSERT_EQ(whole.output.size(), 1U);
            EXPECT_EQ(whole.output[0]->data_type(), structure);
            EXPECT_EQ(source->output()[0]->data_type(), structure);
            EXPECT_EQ(state->batches(), 0);
            EXPECT_EQ(state->partition_calls(), 0);
        });
    }
}


namespace {
class LegacyDispatchBuilder final : public c::ScanBuilder, public c::SupportsPushDownFilters,
        public v::FileScanFilterPushdown {
    struct GCArgs {};
    friend struct c::NodeFactory<LegacyDispatchBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    LegacyDispatchBuilder(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::ScanBuilder(access) {}
    c::Scan::Ptr build() const override { throw std::logic_error("dispatch must not build scan"); }
    Filters push_filters(const Filters &filters) const override { ++legacy_calls; return filters; }
    Filters pushed_filters() const override { return {}; }
    c::Expression::Children push_file_filters(const c::Expression::Children &filters) const override {
        ++file_calls; return filters;
    }
    c::SupportsPushDownV2Filters::Predicates pushed_file_filters() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        c::ScanBuilder::Trace(visitor); c::SupportsPushDownFilters::Trace(visitor);
        v::FileScanFilterPushdown::Trace(visitor);
    }
    mutable int legacy_calls = 0, file_calls = 0;
};
class FileDispatchBuilder final : public c::ScanBuilder, public v::FileScanFilterPushdown {
    struct GCArgs {};
    friend struct c::NodeFactory<FileDispatchBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    FileDispatchBuilder(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::ScanBuilder(access) {}
    c::Scan::Ptr build() const override { throw std::logic_error("dispatch must not build scan"); }
    c::Expression::Children push_file_filters(const c::Expression::Children &filters) const override {
        ++calls;
        if (fail) throw std::domain_error("fixture file filter failure");
        check(filters.size() == 3 && filters[0] == filters[2], "file provider receives original repeated expressions");
        return {filters[1], filters[0]};
    }
    c::SupportsPushDownV2Filters::Predicates pushed_file_filters() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        c::ScanBuilder::Trace(visitor); v::FileScanFilterPushdown::Trace(visitor);
    }
    mutable int calls = 0;
    mutable bool fail = false;
};
}

TEST(SparkDataSourceV2Scan, LegacyTranslationRequirementPrecedesFileDispatchAndFileResidualsRemainExact) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const c::Expression::Children filters{source->output()[0], source->output()[1], source->output()[0]};
        const auto legacy = make<LegacyDispatchBuilder>();
        EXPECT_THROW(v::PushDownUtils::push_filters(legacy, filters), c::UnsupportedScanPath);
        EXPECT_EQ(legacy->legacy_calls, 0);
        EXPECT_EQ(legacy->file_calls, 0);
        const auto file = make<FileDispatchBuilder>();
        const auto pushed = v::PushDownUtils::push_filters(file, filters);
        ASSERT_TRUE(std::holds_alternative<v::PushDownUtils::V2Filters>(pushed.pushed));
        EXPECT_TRUE(std::get<v::PushDownUtils::V2Filters>(pushed.pushed).empty());
        const c::Expression::Children residual{filters[1], filters[0]};
        EXPECT_EQ(pushed.post_scan, residual);
        file->fail = true;
        EXPECT_THROW(v::PushDownUtils::push_filters(file, filters), std::domain_error);
        EXPECT_EQ(file->calls, 2);
    });
}


TEST(SparkDataSourceV2Scan, ConnectorConversionPreservesReferenceLiteralAndSortIdentity) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto ref = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
        EXPECT_EQ(v::V2ExpressionUtils::resolve_ref(*ref, source), source->output()[0]);
        const auto refs = v::V2ExpressionUtils::resolve_refs({ref, ref}, source);
        ASSERT_EQ(refs.size(), 2U);
        EXPECT_EQ(refs[0], refs[1]);
        EXPECT_THROW(v::V2ExpressionUtils::resolve_refs({ref, {}}, source), std::invalid_argument);
        const auto literal = make<c::connector::LiteralValue>(d::Value::INTEGER(7), c::AnnotatedType(d::LogicalType::INTEGER));
        const auto converted = cast<c::Literal>(v::V2ExpressionUtils::to_catalyst(literal, source));
        ASSERT_TRUE(converted);
        EXPECT_EQ(converted->value(), d::Value::INTEGER(7));
        for (const auto direction : {c::connector::SortDirection::Ascending, c::connector::SortDirection::Descending})
            for (const auto nulls : {c::connector::NullOrdering::NullsFirst, c::connector::NullOrdering::NullsLast}) {
                const auto order = make<c::connector::SortValue>(ref, direction, nulls);
                const auto ordering = v::V2ExpressionUtils::to_catalyst_ordering({order, order}, source);
                ASSERT_EQ(ordering.size(), 2U);
                EXPECT_EQ(ordering[0]->child(), source->output()[0]);
                EXPECT_EQ(ordering[0]->direction().is_ascending(), direction == c::connector::SortDirection::Ascending);
                EXPECT_EQ(ordering[0]->null_ordering() == c::NullOrdering::nulls_first(), nulls == c::connector::NullOrdering::NullsFirst);
                EXPECT_TRUE(ordering[0]->fast_equals(*ordering[1]));
            }
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst({}, source), std::invalid_argument);
    });
}

TEST(SparkDataSourceV2Scan, ConnectorTransformFallbackStillResolvesArgumentsBeforeCatalogAbsence) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto ref = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
        const auto identity = make<c::connector::ApplyTransform>("identity", c::connector::Expression::Children{ref});
        EXPECT_EQ(v::V2ExpressionUtils::to_catalyst(identity, source), source->output()[0]);
        const auto unknown = make<c::connector::ApplyTransform>("provider_function", c::connector::Expression::Children{ref});
        EXPECT_FALSE(v::V2ExpressionUtils::to_catalyst_opt(unknown, source));
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst(unknown, source), c::AnalysisException);
        const auto missing = make<c::connector::FieldReference>(std::vector<std::string>{"missing"});
        const auto invalid = make<c::connector::ApplyTransform>("provider_function", c::connector::Expression::Children{missing});
        try {
            v::V2ExpressionUtils::to_catalyst_opt(invalid, source);
            FAIL() << "catalog absence hid an invalid transform argument";
        } catch (const c::AnalysisException &error) {
            EXPECT_EQ(error.condition, "_LEGACY_ERROR_TEMP_1137");
            EXPECT_EQ(error.sql_state, "42703");
        }
        EXPECT_THROW(v::V2ExpressionUtils::resolve_ref(*ref, {}), std::invalid_argument);
    });
}


TEST(SparkDataSourceV2Scan, BucketTransformValidatesDescriptorBeforeOptionalCatalogFallback) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto key = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
        const auto missing = make<c::connector::FieldReference>(std::vector<std::string>{"missing"});
        const auto count = make<c::connector::LiteralValue>(d::Value::INTEGER(8), c::AnnotatedType(d::LogicalType::INTEGER));
        const auto wrong = make<c::connector::LiteralValue>(d::Value::BIGINT(8), c::AnnotatedType(d::LogicalType::BIGINT));
        const auto null_count = make<c::connector::LiteralValue>(d::Value(d::LogicalType::INTEGER), c::AnnotatedType(d::LogicalType::INTEGER));
        const auto bucket = [&](c::connector::Expression::Children args) {
            return make<c::connector::ApplyTransform>("bucket", std::move(args));
        };
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(bucket({}), source), std::invalid_argument);
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(bucket({key}), source), std::invalid_argument);
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(bucket({wrong, key}), source), std::invalid_argument);
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(bucket({null_count, key}), source), std::invalid_argument);
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(bucket({count, count}), source), std::invalid_argument);
        EXPECT_FALSE(v::V2ExpressionUtils::to_catalyst_opt(bucket({count, key}), source));
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst(bucket({count, key}), source), c::AnalysisException);
        try {
            v::V2ExpressionUtils::to_catalyst_opt(bucket({count, missing}), source);
            FAIL() << "bucket catalog absence hid invalid reference";
        } catch (const c::AnalysisException &error) {
            EXPECT_EQ(error.condition, "_LEGACY_ERROR_TEMP_1137");
        }
        const auto sorted = [&](c::connector::Expression::Children args) {
            return make<c::connector::ApplyTransform>("sorted_bucket", std::move(args));
        };
        EXPECT_FALSE(v::V2ExpressionUtils::to_catalyst_opt(sorted({key, count}), source));
        EXPECT_FALSE(v::V2ExpressionUtils::to_catalyst_opt(sorted({key}), source));
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(sorted({count, count, key}), source), std::invalid_argument);
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(sorted({wrong, key}), source), std::invalid_argument);
    });
}


namespace {
class SignatureBoundFunction final : public c::BoundFunction {
    struct GCArgs {};
    friend struct c::NodeFactory<SignatureBoundFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SignatureBoundFunction(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::BoundFunction(access) {}
    std::string name() const override { return "metadata signature"; }
    std::vector<c::AnnotatedType> input_types() const override { return {}; }
    c::AnnotatedType result_type() const override { return c::AnnotatedType(d::LogicalType::INTEGER); }
    std::string canonical_name() const override { return "test.metadata.signature"; }
};
class SignatureUnboundFunction final : public c::UnboundFunction {
    using GCArgs = std::tuple<bool, bool>;
    friend struct c::NodeFactory<SignatureUnboundFunction>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool bucket, bool null_bound) { return {bucket, null_bound}; }
public:
    SignatureUnboundFunction(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::UnboundFunction(access), fields_(std::move(args)) {}
    std::string name() const override { return "metadata signature"; }
    std::string description() const override { return "call-scoped signature contract only"; }
    e::PlanningBorrow<const c::BoundFunction> bind(const c::PlanSchema &schema) const override {
        const bool bucket = fields_.get<0>();
        check(schema.fields.size() == (bucket ? 2U : 1U), "transform bind signature arity");
        for (size_t i = 0; i < schema.fields.size(); ++i)
            check(schema.fields[i].name == "_" + std::to_string(i) && schema.fields[i].data_type == d::LogicalType::INTEGER,
                  "transform signature preserves positional names and native types");
        if (bucket) check(!schema.fields[0].nullable && schema.fields[1].nullable, "bucket dummy count nonnull precedes actual nullable key");
        return fields_.get<1>() ? e::PlanningBorrow<const c::BoundFunction>{} : make<SignatureBoundFunction>();
    }
    void Trace(cppgc::Visitor *visitor) const override { c::UnboundFunction::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<bool, bool> fields_;
};
class SignatureFunctionCatalog final : public c::CatalogPlugin, public c::FunctionCatalog {
    struct GCArgs {};
    friend struct c::NodeFactory<SignatureFunctionCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SignatureFunctionCatalog(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : c::CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override {}
    std::string name() const override { return "signature"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_functions(const std::vector<std::string> &) const override { return {}; }
    e::PlanningBorrow<const c::UnboundFunction> load_function(const c::Identifier &id) const override {
        check(id.name_space().empty(), "transform lookup uses empty function namespace");
        if (mode == 1) throw c::NoSuchFunctionException(id);
        if (mode == 2) throw c::UnsupportedFunctionOperation("fixture unsupported transform");
        if (mode == 3) throw std::domain_error("fixture catalog failure");
        if (mode == 4) return {};
        return make<SignatureUnboundFunction>(id.name() == "bucket", mode == 5);
    }
    void Trace(cppgc::Visitor *visitor) const override { c::CatalogPlugin::Trace(visitor); c::FunctionCatalog::Trace(visitor); }
    mutable int mode = 0;
};
}

TEST(SparkDataSourceV2Scan, TransformCatalogBindingKeepsBucketCountOutsideNativeKeyChildren) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto key = make<c::connector::FieldReference>(std::vector<std::string>{"key"});
        const auto count = make<c::connector::LiteralValue>(d::Value::INTEGER(8), c::AnnotatedType(d::LogicalType::INTEGER));
        const auto catalog = make<SignatureFunctionCatalog>();
        const auto generic = make<c::connector::ApplyTransform>("provider_function", c::connector::Expression::Children{key});
        const auto plain = cast<c::TransformExpression>(v::V2ExpressionUtils::to_catalyst(generic, source, catalog));
        ASSERT_TRUE(plain);
        EXPECT_FALSE(plain->num_buckets_opt());
        EXPECT_EQ(plain->children()[0], source->output()[0]);
        for (const auto &name : {"bucket", "sorted_bucket"}) {
            const c::connector::Expression::Children args = std::string(name) == "bucket"
                ? c::connector::Expression::Children{count, key} : c::connector::Expression::Children{key, count};
            const auto transform = make<c::connector::ApplyTransform>(name, args);
            const auto bound = cast<c::TransformExpression>(v::V2ExpressionUtils::to_catalyst(transform, source, catalog));
            ASSERT_TRUE(bound);
            EXPECT_EQ(bound->num_buckets_opt(), std::optional<int32_t>(8));
            ASSERT_EQ(bound->children().size(), 1U);
            EXPECT_EQ(bound->children()[0], source->output()[0]);
        }
        for (int mode : {1, 2}) {
            catalog->mode = mode;
            EXPECT_FALSE(v::V2ExpressionUtils::to_catalyst_opt(generic, source, catalog));
        }
        catalog->mode = 3;
        EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(generic, source, catalog), std::domain_error);
        for (int mode : {4, 5}) {
            catalog->mode = mode;
            EXPECT_THROW(v::V2ExpressionUtils::to_catalyst_opt(generic, source, catalog), std::invalid_argument);
        }
    });
}


namespace {
// An identity token for the V1 observation interface; carries no SQL values.
class LegacyObservationFilter final : public lemo::sql::sources::Filter {
    struct GCArgs {};
    friend struct c::NodeFactory<LegacyObservationFilter>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    LegacyObservationFilter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Filter(access) {}
};
class LegacyMappingAdapter final : public v::LegacyFilterTranslation {
    struct GCArgs {};
    friend struct c::NodeFactory<LegacyMappingAdapter>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    LegacyMappingAdapter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : LegacyFilterTranslation(access) {}
    lemo::sql::sources::Filter::Ptr translate_with_mapping(c::Expression::Ptr expression, Mapping &mapping,
            bool nested) const override {
        ++translations;
        check(nested, "legacy wrapper enables nested predicate pushdown");
        if (!cast<c::IsNotNull>(expression)) return {};
        const auto token = make<LegacyObservationFilter>();
        mapping.emplace_back(token, expression);
        return token;
    }
    c::Expression::Ptr rebuild(lemo::sql::sources::Filter::Ptr filter, const Mapping &mapping) const override {
        ++rebuilds;
        if (null_rebuild) return {};
        for (const auto &entry : mapping) if (entry.first == filter) return entry.second;
        throw std::logic_error("unknown observation token");
    }
    mutable int translations = 0, rebuilds = 0;
    mutable bool null_rebuild = false;
};
}

TEST(SparkDataSourceV2Scan, LegacyFilterMappingRetainsOriginalOccurrencesAndRejectsNullRebuild) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto source = relation(make<State>());
        const auto first = make<c::IsNotNull>(source->output()[0]);
        const auto untranslated = make<c::Greatest>(c::Expression::Children{source->output()[0], source->output()[1]});
        const c::Expression::Children filters{first, untranslated, first};
        const auto builder = make<LegacyDispatchBuilder>();
        const auto adapter = make<LegacyMappingAdapter>();
        const auto result = v::PushDownUtils::push_filters(builder, filters, adapter);
        ASSERT_TRUE(std::holds_alternative<v::PushDownUtils::V1Filters>(result.pushed));
        const c::Expression::Children expected{first, first, untranslated};
        EXPECT_EQ(result.post_scan, expected);
        EXPECT_EQ(adapter->translations, 3);
        EXPECT_EQ(adapter->rebuilds, 2);
        EXPECT_EQ(builder->legacy_calls, 1);
        EXPECT_EQ(builder->file_calls, 0);
        adapter->null_rebuild = true;
        EXPECT_THROW(v::PushDownUtils::push_filters(builder, filters, adapter), std::logic_error);
        EXPECT_EQ(builder->legacy_calls, 2);
        EXPECT_EQ(builder->file_calls, 0);
    });
}


namespace {
class MetadataOnlyWrite final : public c::connector::Write {
    struct GCArgs {}; friend struct c::NodeFactory<MetadataOnlyWrite>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    MetadataOnlyWrite(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Write(access) {}
};
class MetadataOnlyWriteBuilder final : public c::connector::WriteBuilder {
    struct GCArgs { bool null_write; }; friend struct c::NodeFactory<MetadataOnlyWriteBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool null_write) { return {null_write}; }
public:
    MetadataOnlyWriteBuilder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : WriteBuilder(access), null_write_(args.null_write) {}
    c::connector::Write::Ptr build() const override { return null_write_ ? c::connector::Write::Ptr{} : make<MetadataOnlyWrite>(); }
private:
    bool null_write_;
};
class OverwritePlanningBuilder final : public c::connector::WriteBuilder,
        public c::connector::SupportsOverwriteV2, public c::connector::SupportsDynamicOverwrite {
    struct GCArgs { int expected; }; friend struct c::NodeFactory<OverwritePlanningBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &, int expected) { return {expected}; }
public:
    OverwritePlanningBuilder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : WriteBuilder(access), expected_(args.expected) {}
    c::connector::WriteBuilder::Ptr truncate() const override {
        check(expected_ == 0 || expected_ == 4, "ALWAYS_TRUE uses truncate before overwrite capability");
        return expected_ == 4 ? c::connector::WriteBuilder::Ptr{} : make<MetadataOnlyWriteBuilder>(false);
    }
    bool can_overwrite(const Predicates &predicates) const override {
        check(predicates.size() == 1 && predicates[0]->name() == "IS_NOT_NULL", "overwrite receives actual translated predicate");
        return expected_ != 3;
    }
    c::connector::WriteBuilder::Ptr overwrite(const Predicates &) const override {
        check(expected_ == 1, "predicate overwrite chosen explicitly");
        return make<MetadataOnlyWriteBuilder>(false);
    }
    c::connector::WriteBuilder::Ptr overwrite_dynamic_partitions() const override {
        check(expected_ == 2, "dynamic overwrite chosen explicitly");
        return make<MetadataOnlyWriteBuilder>(false);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        WriteBuilder::Trace(visitor); c::connector::SupportsOverwriteV2::Trace(visitor);
        c::connector::SupportsDynamicOverwrite::Trace(visitor);
    }
private:
    int expected_;
};
class MetadataWritableTable final : public c::Table, public c::SupportsWrite {
    struct GCArgs {}; friend struct c::NodeFactory<MetadataWritableTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    MetadataWritableTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "metadata-write"; }
    std::vector<c::Column::Ptr> columns() const override {
        auto access = c::CurrentAccess::get();
        return {c::Column::create(access, "key", c::AnnotatedType(d::LogicalType::INTEGER), true)};
    }
    c::PlanSchema schema() const override { return {{{"key", d::LogicalType::INTEGER, true, {}, {}}}}; }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_WRITE}; }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr info) const override {
        ++calls;
        check(info && info->schema().fields.size() == 1 && info->schema().fields[0].name == "key",
            "write builder receives actual query schema");
        if (mode >= 10) return make<OverwritePlanningBuilder>(mode - 10);
        if (mode == 1) return {};
        if (mode == 3) throw std::domain_error("fixture write builder failure");
        return make<MetadataOnlyWriteBuilder>(mode == 2);
    }
    void Trace(cppgc::Visitor *visitor) const override { c::Table::Trace(visitor); c::SupportsWrite::Trace(visitor); }
    mutable int mode = 0, calls = 0;
};
}

TEST(SparkDataSourceV2Scan, V2AppendPlanningAttachesActualWriteAndRejectsInvalidProviderResults) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto table = make<MetadataWritableTable>();
        const auto target = c::DataSourceRelation::create(access, table, {}, {},
            c::CaseInsensitiveStringMap({{"path", "fixed://output"}}));
        const auto query = make<c::LocalRelation>(target->output());
        const auto append = c::AppendData::by_position(target, query, {{"path", "fixed://output"}});
        const auto rule = make<v::WritePreparation>();
        const auto planned = cast<c::AppendData>(rule->apply(append)); ASSERT_TRUE(planned);
        EXPECT_TRUE(cast<MetadataOnlyWrite>(planned->write()));
        EXPECT_EQ(planned->query(), query);
        EXPECT_EQ(table->calls, 1);
        EXPECT_EQ(rule->apply(planned), planned);
        EXPECT_EQ(table->calls, 1);
        EXPECT_FALSE(append->write());
        const auto conflicting = c::AppendData::by_position(target, query, {{"path", "other://output"}});
        EXPECT_THROW(rule->apply(conflicting), std::logic_error);
        EXPECT_EQ(table->calls, 1);
        for (int mode : {1, 2}) {
            table->mode = mode;
            EXPECT_THROW(rule->apply(append), std::logic_error);
        }
        table->mode = 3;
        EXPECT_THROW(rule->apply(append), std::domain_error);
        table->mode = 0;
        EXPECT_TRUE(cast<c::AppendData>(rule->apply(append))->write());
        EXPECT_THROW(rule->apply({}), std::invalid_argument);
    });
}


TEST(SparkDataSourceV2Scan, V2OverwriteSelectsTruncatePredicateOrDynamicCapabilityAndRefusesUnsupported) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto table = make<MetadataWritableTable>();
        const auto target = c::DataSourceRelation::create(access, table);
        const auto query = make<c::LocalRelation>(target->output());
        const auto truth = c::Literal::true_literal();
        const auto condition = make<c::IsNotNull>(target->output()[0]);
        const auto truncate = c::OverwriteByExpression::by_position(target, query, truth);
        const auto filtered = c::OverwriteByExpression::by_position(target, query, condition);
        const auto dynamic = c::OverwritePartitionsDynamic::by_position(target, query);
        const auto rule = make<v::WritePreparation>();
        table->mode = 10;
        const auto truncated = cast<c::OverwriteByExpression>(rule->apply(truncate)); ASSERT_TRUE(truncated);
        EXPECT_TRUE(cast<MetadataOnlyWrite>(truncated->write()));
        EXPECT_EQ(truncated->query(), query);
        table->mode = 11;
        const auto overwritten = cast<c::OverwriteByExpression>(rule->apply(filtered)); ASSERT_TRUE(overwritten);
        EXPECT_TRUE(cast<MetadataOnlyWrite>(overwritten->write()));
        EXPECT_EQ(overwritten->delete_expr(), condition);
        table->mode = 12;
        const auto partitioned = cast<c::OverwritePartitionsDynamic>(rule->apply(dynamic)); ASSERT_TRUE(partitioned);
        EXPECT_TRUE(cast<MetadataOnlyWrite>(partitioned->write()));
        EXPECT_EQ(partitioned->query(), query);
        table->mode = 13;
        rejects([&] { rule->apply(filtered); }, "_LEGACY_ERROR_TEMP_2245");
        table->mode = 14;
        rejects([&] { rule->apply(truncate); }, "write builder configuration returned null");
        table->mode = 0;
        rejects([&] { rule->apply(filtered); }, "_LEGACY_ERROR_TEMP_2245");
        rejects([&] { rule->apply(dynamic); }, "_LEGACY_ERROR_TEMP_2246");
        EXPECT_FALSE(truncate->write());
        EXPECT_FALSE(filtered->write());
        EXPECT_FALSE(dynamic->write());
    });
}

namespace {
c::PlanSchema delta_table_schema() {
    return {{{"key", d::LogicalType::INTEGER, true, {}, {}}, {"meta", d::LogicalType::VARCHAR, true, {}, {}}}};
}
// Supplies only the active Session/SQLConf metadata needed by strategy construction.
// Every computation/planning entry remains an explicit tripwire.
class WritePlanningSession final : public e::QueryExecutionSession {
    using GCArgs = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>>;
    friend struct c::NodeFactory<WritePlanningSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {c::qualify_native(c::NativeSQLConfLease::create())}; }
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : binding(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope binding;
    };
public:
    WritePlanningSession(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(fields_.get<0>().get().get()); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    c::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("metadata strategy does not analyze"); }
    c::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("metadata strategy does not optimize"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("metadata strategy does not plan execution"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw std::logic_error("metadata strategy does not check execution"); }
    void analysis_error(e::PlanningBorrow<const e::QueryExecution>, c::PlanningFailure::Ptr) const override { throw std::logic_error("metadata strategy does not replay analysis failures"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>> fields_;
};
class DeltaMetadataTable final : public c::Table, public c::SupportsRowLevelOperations {
    struct GCArgs {}; friend struct c::NodeFactory<DeltaMetadataTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DeltaMetadataTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "delta-metadata"; }
    c::PlanSchema schema() const override { return delta_table_schema(); }
    std::vector<c::Column::Ptr> columns() const override {
        auto access = c::CurrentAccess::get();
        return {c::Column::create(access, "key", c::AnnotatedType(d::LogicalType::INTEGER), true),
            c::Column::create(access, "meta", c::AnnotatedType(d::LogicalType::VARCHAR), true)};
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_WRITE}; }
    c::connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(c::connector::RowLevelOperationInfo::Ptr) const override {
        throw std::logic_error("fixture operation is supplied directly, not built by this table");
    }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsRowLevelOperations::Trace(visitor); }
};
// Planning metadata only; no batch or row execution implementation.
class DeltaMetadataWrite final : public c::connector::DeltaWrite {
    struct GCArgs {}; friend struct c::NodeFactory<DeltaMetadataWrite>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DeltaMetadataWrite(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : DeltaWrite(access) {}
};
class DeltaMetadataBuilder final : public c::connector::DeltaWriteBuilder {
    struct GCArgs { bool empty; }; friend struct c::NodeFactory<DeltaMetadataBuilder>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool empty) { return {empty}; }
public:
    DeltaMetadataBuilder(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : DeltaWriteBuilder(access), empty_(args.empty) {}
    c::connector::DeltaWrite::Ptr build_delta() const override {
        return empty_ ? c::connector::DeltaWrite::Ptr{} : make<DeltaMetadataWrite>();
    }
private:
    bool empty_;
};
class DeltaMetadataOperation final : public c::connector::SupportsDelta {
    struct GCArgs { bool deleting; }; friend struct c::NodeFactory<DeltaMetadataOperation>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool deleting) { return {deleting}; }
public:
    DeltaMetadataOperation(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SupportsDelta(access), deleting_(args.deleting) {}
    Command command() const override { return deleting_ ? Command::DELETE : Command::UPDATE; }
    e::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override {
        throw std::logic_error("delta write preparation must not acquire a scan");
    }
    References row_id() const override { return {make<c::connector::FieldReference>(std::vector<std::string>{"key"})}; }
    References required_metadata_attributes() const override {
        return {make<c::connector::FieldReference>(std::vector<std::string>{"meta"})};
    }
    c::connector::DeltaWriteBuilder::Ptr new_delta_write_builder(c::connector::LogicalWriteInfo::Ptr info) const override {
        ++calls;
        const auto schema = delta_table_schema();
        check(info && !info->query_id().empty(), "actual delta write info has a query id");
        check(info->schema().fields == (deleting_ ? c::PlanSchema{} : schema).fields, "row schema follows UPDATE versus DELETE");
        check(info->row_id_schema() && info->row_id_schema()->fields == c::PlanSchema{{schema.fields[0]}}.fields,
            "row-id schema is preserved separately");
        check(info->metadata_schema() && info->metadata_schema()->fields == c::PlanSchema{{schema.fields[1]}}.fields,
            "metadata schema is preserved separately");
        if (mode == 1) return {};
        if (mode == 3) throw std::domain_error("delta provider failure");
        return make<DeltaMetadataBuilder>(mode == 2);
    }
    mutable int calls = 0, mode = 0;
private:
    bool deleting_;
};
}

namespace {
class GroupMetadataOperation final : public c::connector::RowLevelOperation {
    struct GCArgs {}; friend struct c::NodeFactory<GroupMetadataOperation>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    GroupMetadataOperation(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : RowLevelOperation(access) {}
    Command command() const override { return Command::UPDATE; }
    e::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &) const override {
        throw std::logic_error("metadata replacement must not acquire a scan");
    }
    References required_metadata_attributes() const override {
        return {make<c::connector::FieldReference>(std::vector<std::string>{"meta"})};
    }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr info) const override {
        ++calls;
        const auto schema = delta_table_schema();
        check(info && info->schema().fields == schema.fields && info->metadata_schema() &&
            info->metadata_schema()->fields == c::PlanSchema{{schema.fields[1]}}.fields && !info->row_id_schema(),
            "replacement builder receives row and metadata schemas without delta row-id schema");
        return make<MetadataOnlyWriteBuilder>(false);
    }
    mutable int calls = 0;
};
}

TEST(SparkDataSourceV2Scan, ReplacementStrategyRetainsResolvedProjectionsWriteAndDeferredQuery) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto session = make<WritePlanningSession>();
        const auto active = session->activate_query();
        const auto table = make<DeltaMetadataTable>();
        const auto original = c::DataSourceRelation::create(access, table);
        const auto operation = make<GroupMetadataOperation>();
        const auto target = c::DataSourceRelation::create(access, make<c::connector::RowLevelOperationTable>(table, operation));
        const auto op = make<c::Alias>(make<c::Literal>(d::Value::INTEGER(c::RowDeltaUtils::WRITE_OPERATION)), c::RowDeltaUtils::OPERATION_COLUMN);
        const auto query = make<c::Project>(c::Project::ProjectList{op, original->output()[0], original->output()[1], original->output()[1]},
            make<c::LocalRelation>(original->output()));
        const auto schema = delta_table_schema();
        const auto replacement = make<c::ReplaceData>(target, c::Literal::true_literal(), query, original,
            c::ReplaceDataProjections{c::ProjectingInternalRow(schema, {1, 2}),
                c::ProjectingInternalRow(c::PlanSchema{{schema.fields[1]}}, {3})}, std::optional<c::Expression::Ptr>{});
        ASSERT_TRUE(replacement->resolved());
        const auto strategy = make<v::DataSourceV2Strategy>();
        EXPECT_TRUE(strategy->apply(replacement).empty());
        const auto prepared = cast<c::ReplaceData>(make<v::WritePreparation>()->apply(replacement)); ASSERT_TRUE(prepared);
        ASSERT_TRUE(prepared->resolved());
        const auto candidates = strategy->apply(prepared); ASSERT_EQ(candidates.size(), 1u);
        const auto physical = cast<v::ReplaceDataExec>(candidates[0]); ASSERT_TRUE(physical);
        EXPECT_EQ(physical->write(), prepared->write());
        EXPECT_EQ(physical->session(), session);
        EXPECT_EQ(physical->projections(), replacement->projections());
        EXPECT_TRUE(physical->refresh_cache());
        const auto later = cast<e::PlanLater>(physical->query()); ASSERT_TRUE(later);
        EXPECT_EQ(later->plan(), query);
        EXPECT_EQ(operation->calls, 1);
        EXPECT_FALSE(replacement->write());
    });
}

TEST(SparkDataSourceV2Scan, V2DeltaPreparesResolvedUpdateAndDeleteWithSeparateProjectionSchemas) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto session = make<WritePlanningSession>();
        const auto active = session->activate_query();
        const auto strategy = make<v::DataSourceV2Strategy>();
        const auto table = make<DeltaMetadataTable>();
        const auto original = c::DataSourceRelation::create(access, table);
        const auto schema = delta_table_schema();
        const c::PlanSchema ids{{schema.fields[0]}}, metadata{{schema.fields[1]}};
        const auto rule = make<v::WritePreparation>();
        for (const bool deleting : {false, true}) {
            const auto operation = make<DeltaMetadataOperation>(deleting);
            const auto wrapped = make<c::connector::RowLevelOperationTable>(table, operation);
            const auto target = c::DataSourceRelation::create(access, wrapped);
            const auto key = original->output()[0], meta = original->output()[1];
            const auto op = make<c::Alias>(make<c::Literal>(d::Value::INTEGER(deleting ?
                c::RowDeltaUtils::DELETE_OPERATION : c::RowDeltaUtils::UPDATE_OPERATION)), c::RowDeltaUtils::OPERATION_COLUMN);
            c::Project::ProjectList output{op};
            if (!deleting) { output.push_back(key); output.push_back(meta); }
            output.push_back(key); output.push_back(meta);
            const auto query = make<c::Project>(output, make<c::LocalRelation>(original->output()));
            std::optional<c::ProjectingInternalRow> row;
            if (!deleting) row = c::ProjectingInternalRow(schema, {1, 2});
            const auto delta = make<c::WriteDelta>(target, c::Literal::true_literal(), query, original,
                c::WriteDeltaProjections{row, c::ProjectingInternalRow(ids, {deleting ? 1 : 3}),
                    c::ProjectingInternalRow(metadata, {deleting ? 2 : 4})});
            ASSERT_TRUE(delta->resolved());
            EXPECT_TRUE(strategy->apply(delta).empty());
            const auto planned = cast<c::WriteDelta>(rule->apply(delta)); ASSERT_TRUE(planned);
            EXPECT_TRUE(cast<DeltaMetadataWrite>(planned->write()));
            EXPECT_TRUE(planned->resolved());
            EXPECT_EQ(planned->query(), query);
            EXPECT_EQ(planned->projections(), delta->projections());
            const auto candidates = strategy->apply(planned); ASSERT_EQ(candidates.size(), 1u);
            const auto physical = cast<v::WriteDeltaExec>(candidates[0]); ASSERT_TRUE(physical);
            EXPECT_EQ(physical->session(), session);
            EXPECT_EQ(physical->delta_write(), planned->write());
            EXPECT_EQ(physical->projections(), planned->projections());
            EXPECT_TRUE(physical->refresh_cache());
            const auto later = cast<e::PlanLater>(physical->query()); ASSERT_TRUE(later);
            EXPECT_EQ(later->plan(), query);
            EXPECT_EQ(rule->apply(planned), planned);
            EXPECT_EQ(operation->calls, 1);
            operation->mode = 1;
            rejects([&] { rule->apply(delta); }, "SupportsWrite.newWriteBuilder returned null");
            operation->mode = 2;
            rejects([&] { rule->apply(delta); }, "DeltaWriteBuilder.build returned null");
            operation->mode = 3;
            EXPECT_THROW(rule->apply(delta), std::domain_error);
            operation->mode = 0;
            EXPECT_TRUE(cast<c::WriteDelta>(rule->apply(delta))->write());
            EXPECT_FALSE(delta->write());
        }
    });
}

namespace {
class WriteRequirementMetadata final : public c::connector::Write, public c::connector::RequiresDistributionAndOrdering {
    struct GCArgs { cppgc::Member<const c::connector::Distribution> distribution; int32_t count; int64_t size; bool strict; };
    friend struct c::NodeFactory<WriteRequirementMetadata>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::connector::Distribution::Ptr distribution,
            int32_t count, int64_t size, bool strict = true) {
        return {access.member(distribution), count, size, strict};
    }
public:
    WriteRequirementMetadata(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Write(access), distribution_(args.distribution), count_(args.count), size_(args.size), strict_(args.strict) {}
    c::connector::Distribution::Ptr required_distribution() const override { return c::CurrentAccess::get().local(distribution_); }
    int32_t required_num_partitions() const override { return count_; }
    int64_t advisory_partition_size_in_bytes() const override { return size_; }
    bool distribution_strictly_required() const override { return strict_; }
    c::connector::OrderedDistribution::Ordering required_ordering() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        Write::Trace(visitor); c::connector::RequiresDistributionAndOrdering::Trace(visitor); visitor->Trace(distribution_);
    }
private:
    cppgc::Member<const c::connector::Distribution> distribution_;
    int32_t count_;
    int64_t size_;
    bool strict_;
};
// Deliberately invalid providers exercise refusal, never successful type coercion.
class InvalidWriteResolution final : public v::DistributionAndOrderingResolution {
    struct GCArgs { bool null_rule; }; friend struct c::NodeFactory<InvalidWriteResolution>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool null_rule) { return {null_rule}; }
public:
    InvalidWriteResolution(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : DistributionAndOrderingResolution(access), null_rule_(args.null_rule) {}
    Rules type_coercion_rules(bool) const override { ++calls; return null_rule_ ? Rules{e::PlanningBorrow<const c::Rule<c::LogicalPlan>>{}} : Rules{}; }
    mutable int calls = 0;
private:
    bool null_rule_;
};
}

TEST(SparkDataSourceV2Scan, WriteDistributionRejectsConflictingOrUnspecifiedPartitionRequirements) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER);
        const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{key});
        const auto unspecified = c::connector::Distributions::unspecified(access);
        const auto clustered = c::connector::Distributions::clustered(access,
            c::connector::Expression::Children{make<c::connector::FieldReference>(std::vector<std::string>{"key"})});
        const auto assert_condition = [&](c::connector::Distribution::Ptr distribution, int32_t count,
                int64_t size, const std::string &condition) {
            try {
                v::DistributionAndOrderingUtils::prepare_query(make<WriteRequirementMetadata>(distribution, count, size), query);
                FAIL() << "expected invalid write distribution";
            } catch (const c::AnalysisException &error) {
                EXPECT_EQ(error.condition, condition);
            }
        };
        assert_condition(clustered, 2, 128, "INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_AND_SIZE");
        assert_condition(unspecified, 2, 0, "INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_WITH_UNSPECIFIED_DISTRIBUTION");
        assert_condition(unspecified, 0, 128, "INVALID_WRITE_DISTRIBUTION.PARTITION_SIZE_WITH_UNSPECIFIED_DISTRIBUTION");
        // Both positive values on unspecified distribution select the count refusal first.
        assert_condition(unspecified, 2, 128, "INVALID_WRITE_DISTRIBUTION.PARTITION_NUM_WITH_UNSPECIFIED_DISTRIBUTION");
        EXPECT_THROW(v::DistributionAndOrderingUtils::prepare_query(make<WriteRequirementMetadata>(
            c::connector::Distribution::Ptr{}, 0, 0), query), std::invalid_argument);
        EXPECT_THROW(v::DistributionAndOrderingUtils::prepare_query(c::connector::Write::Ptr{}, query), std::invalid_argument);
        EXPECT_THROW(v::DistributionAndOrderingUtils::prepare_query(make<MetadataOnlyWrite>(), c::LogicalPlan::Ptr{}), std::invalid_argument);
        EXPECT_EQ(query->output()[0], key);
    });
}

TEST(SparkDataSourceV2Scan, WriteRequirementsNeverSilentlySubstituteMissingOrInvalidTypeCoercion) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{
            make<c::AttributeReference>("key", d::LogicalType::INTEGER)});
        const auto unspecified = c::connector::Distributions::unspecified(access);
        const auto clustered = c::connector::Distributions::clustered(access,
            c::connector::Expression::Children{make<c::connector::FieldReference>(std::vector<std::string>{"key"})});
        // A Write with no requirement role retains its actual query without requesting coercion.
        EXPECT_EQ(v::DistributionAndOrderingUtils::prepare_query(make<MetadataOnlyWrite>(), query), query);
        for (const bool strict : {false, true}) {
            const auto write = make<WriteRequirementMetadata>(clustered, 2, 0, strict);
            rejects([&] { v::DistributionAndOrderingUtils::prepare_query(write, query); },
                "write distribution requires the actual type-coercion provider");
        }
        const auto write = make<WriteRequirementMetadata>(unspecified, 0, 0);
        rejects([&] { v::DistributionAndOrderingUtils::prepare_query(write, query); },
            "write distribution requires the actual type-coercion provider");
        const auto empty = make<InvalidWriteResolution>(false);
        rejects([&] { v::DistributionAndOrderingUtils::prepare_query(write, query, {}, empty); },
            "write type-coercion provider returned no source rules");
        EXPECT_EQ(empty->calls, 1);
        const auto null_rule = make<InvalidWriteResolution>(true);
        rejects([&] { v::DistributionAndOrderingUtils::prepare_query(write, query, {}, null_rule); },
            "null write type-coercion rule");
        EXPECT_EQ(null_rule->calls, 1);
        EXPECT_EQ(query->output().size(), 1u);
    });
}

TEST(SparkDataSourceV2Scan, StrategySeparatesTopLevelPruningAndRefusesNestedRuntimePredicates) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto state = make<State>();
        const auto source = relation(state);
        const auto scan = make<RuntimeFilteringScan>(state);
        const auto scan_relation = make<c::DataSourceScanRelation>(source, scan, source->output());
        const auto pruning = make<c::DynamicPruningExpression>(c::Literal::true_literal());
        const auto residual = make<c::IsNotNull>(source->output()[0]);
        const auto condition = make<c::And>(pruning, residual);
        const auto logical = make<c::Filter>(condition, scan_relation);
        const auto strategy = make<v::DataSourceV2Strategy>();
        const auto candidates = strategy->apply(logical);
        ASSERT_EQ(candidates.size(), 1u);
        auto physical = candidates[0];
        if (const auto project = cast<e::ProjectExec>(physical)) physical = project->child();
        const auto filter = cast<e::FilterExec>(physical); ASSERT_TRUE(filter);
        EXPECT_EQ(filter->condition(), residual);
        const auto planned_scan = cast<v::BatchScanExec>(filter->child()); ASSERT_TRUE(planned_scan);
        ASSERT_EQ(planned_scan->runtime_filters().size(), 1u);
        EXPECT_EQ(planned_scan->runtime_filters()[0], pruning);
        EXPECT_EQ(planned_scan->scan(), scan);
        EXPECT_EQ(planned_scan->output(), source->output());
        const auto nested = make<c::Filter>(make<c::Or>(pruning, residual), scan_relation);
        rejects([&] { strategy->apply(nested); }, "runtime filtering requires a top-level predicate");
        EXPECT_EQ(logical->condition(), condition);
        EXPECT_EQ(state->batches(), 0);
        EXPECT_EQ(state->partition_calls(), 0);
        EXPECT_FALSE(state->empty());
        EXPECT_THROW(strategy->apply(c::LogicalPlan::Ptr{}), std::invalid_argument);
        EXPECT_TRUE(strategy->apply(make<c::OneRowRelation>()).empty());
    });
}

namespace {
using ScanPlanningSource = Table;
class DeleteReadProxy : public c::Table, public c::SupportsRead {
protected:
    struct GCArgs { cppgc::Member<const ScanPlanningSource> source; };
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const ScanPlanningSource> source) { return {access.member(source)}; }
    DeleteReadProxy(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::Table(access), source_(args.source) {}
    e::PlanningBorrow<const ScanPlanningSource> source() const { return c::CurrentAccess::get().local(source_); }
public:
    std::string name() const override { return "delete-planning"; }
    c::PlanSchema schema() const override { return source()->schema(); }
    std::vector<c::Column::Ptr> columns() const override { return source()->columns(); }
    std::set<c::TableCapability> capabilities() const override { return source()->capabilities(); }
    e::PlanningBorrow<const c::ScanBuilder> new_scan_builder(const c::CaseInsensitiveStringMap &options) const override { return source()->new_scan_builder(options); }
    void Trace(cppgc::Visitor *visitor) const override { c::Table::Trace(visitor); c::SupportsRead::Trace(visitor); visitor->Trace(source_); }
private:
    cppgc::Member<const ScanPlanningSource> source_;
};
class DeletePlanningTable final : public DeleteReadProxy, public c::SupportsDeleteV2 {
    friend struct c::NodeFactory<DeletePlanningTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const ScanPlanningSource> source) { return DeleteReadProxy::prepare(access, source); }
public:
    DeletePlanningTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : DeleteReadProxy(access, std::move(args)) {}
    bool can_delete_where(const Predicates &filters) const override { ++can_calls; last_count = filters.size(); return accepts; }
    void delete_where(const Predicates &) const override { ++delete_calls; throw std::logic_error("planning must not delete"); }
    bool truncate_table() const override { ++truncate_calls; throw std::logic_error("planning must not truncate"); }
    void Trace(cppgc::Visitor *visitor) const override { DeleteReadProxy::Trace(visitor); c::SupportsDeleteV2::Trace(visitor); }
    mutable bool accepts = true;
    mutable int can_calls = 0, delete_calls = 0, truncate_calls = 0;
    mutable size_t last_count = 0;
};
class TruncatePlanningTable final : public DeleteReadProxy, public c::TruncatableTable {
    friend struct c::NodeFactory<TruncatePlanningTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const ScanPlanningSource> source) { return DeleteReadProxy::prepare(access, source); }
public:
    TruncatePlanningTable(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : DeleteReadProxy(access, std::move(args)) {}
    bool truncate_table() const override { ++calls; throw std::logic_error("planning must not truncate"); }
    void Trace(cppgc::Visitor *visitor) const override { DeleteReadProxy::Trace(visitor); c::TruncatableTable::Trace(visitor); }
    mutable int calls = 0;
};
}

TEST(SparkDataSourceV2Scan, DeleteStrategyTranslatesFiltersAndLimitsTruncateFallbackToLiteralTrue) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &access) {
        const auto session = make<WritePlanningSession>();
        const auto active = session->activate_query();
        const auto state = make<State>();
        const auto base = make<Table>(state);
        const auto table = make<DeletePlanningTable>(base);
        const auto relation = c::DataSourceRelation::create(access, table, c::PlanningBorrow<const c::CatalogPlugin>{},
            std::shared_ptr<const c::Identifier>{}, c::CaseInsensitiveStringMap(std::map<std::string, std::string>{{"path", "fixed://object"}}));
        const auto scan = make<c::DataSourceScanRelation>(relation, make<RuntimeFilteringScan>(state), relation->output());
        const auto condition = make<c::And>(make<c::IsNotNull>(scan->output()[0]), make<c::IsNotNull>(scan->output()[1]));
        const auto strategy = make<v::DataSourceV2Strategy>();
        const auto candidates = strategy->apply(make<c::DeleteFromTable>(scan, condition)); ASSERT_EQ(candidates.size(), 1u);
        const auto physical = cast<v::DeleteFromTableExec>(candidates[0]); ASSERT_TRUE(physical);
        EXPECT_EQ(physical->table(), table);
        EXPECT_EQ(physical->session(), session);
        ASSERT_EQ(physical->condition()->length(), 2);
        EXPECT_EQ(physical->condition()->apply(0)->name(), "IS_NOT_NULL");
        EXPECT_EQ(table->last_count, 2u);
        EXPECT_TRUE(physical->refresh_cache());
        table->accepts = false;
        rejects([&] { strategy->apply(make<c::DeleteFromTable>(scan, c::Literal::true_literal())); }, "Table cannot delete using the translated filters");
        EXPECT_EQ(table->can_calls, 2);
        const auto unsupported = make<c::IsNotNull>(make<c::Greatest>(c::Expression::Children{scan->output()[0], scan->output()[1]}));
        rejects([&] { strategy->apply(make<c::DeleteFromTable>(scan, unsupported)); }, "DELETE condition cannot be translated");
        rejects([&] { strategy->apply(make<c::DeleteFromTable>(scan, make<c::Exists>(make<c::OneRowRelation>()))); }, "does not support subqueries");
        EXPECT_EQ(table->can_calls, 2);
        table->accepts = true;
        const auto predicate = physical->condition()->apply(0);
        const auto filtered = make<c::DeleteFromTableWithFilters>(relation, c::DeleteFromTableWithFilters::Predicates{predicate, predicate});
        const auto filtered_candidates = strategy->apply(filtered); ASSERT_EQ(filtered_candidates.size(), 1u);
        const auto filtered_physical = cast<v::DeleteFromTableExec>(filtered_candidates[0]); ASSERT_TRUE(filtered_physical);
        ASSERT_EQ(filtered_physical->condition()->length(), 2);
        EXPECT_EQ(filtered_physical->condition()->apply(0), predicate);
        EXPECT_EQ(filtered_physical->condition()->apply(1), predicate);
        EXPECT_EQ(table->can_calls, 2);
        EXPECT_TRUE(strategy->apply(make<c::DeleteFromTable>(relation, condition)).empty());
        const auto truncate_table = make<TruncatePlanningTable>(base);
        const auto truncate_relation = c::DataSourceRelation::create(access, truncate_table, c::PlanningBorrow<const c::CatalogPlugin>{},
            std::shared_ptr<const c::Identifier>{}, c::CaseInsensitiveStringMap(std::map<std::string, std::string>{{"path", "fixed://object"}}));
        const auto truncate_scan = make<c::DataSourceScanRelation>(truncate_relation, make<RuntimeFilteringScan>(state), truncate_relation->output());
        const auto truncated = strategy->apply(make<c::DeleteFromTable>(truncate_scan, c::Literal::true_literal()));
        ASSERT_EQ(truncated.size(), 1u);
        EXPECT_TRUE(cast<v::TruncateTableExec>(truncated[0]));
        rejects([&] { strategy->apply(make<c::DeleteFromTable>(truncate_scan, make<c::Literal>(d::Value::BOOLEAN(false)))); }, "Table does not support DELETE");
        rejects([&] { strategy->apply(make<c::DeleteFromTable>(truncate_scan, make<c::And>(c::Literal::true_literal(), c::Literal::true_literal()))); }, "Table does not support DELETE");
        rejects([&] { strategy->apply(make<c::DeleteFromTableWithFilters>(truncate_relation, c::DeleteFromTableWithFilters::Predicates{predicate})); }, "Filtered DELETE requires a deletable table");
        EXPECT_EQ(table->delete_calls, 0);
        EXPECT_EQ(table->truncate_calls, 0);
        EXPECT_EQ(truncate_table->calls, 0);
        EXPECT_EQ(state->builders(), 0);
        EXPECT_EQ(state->batches(), 0);
        EXPECT_EQ(state->partition_calls(), 0);
    });
}

TEST(SparkDataSourceV2Scan, MergeRowsStrategyRetainsInstructionGroupsOutputAndCardinality) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        const auto session = make<WritePlanningSession>();
        const auto active = session->activate_query();
        const auto source = make<c::AttributeReference>("source_present", d::LogicalType::BOOLEAN, false);
        const auto target = make<c::AttributeReference>("target_present", d::LogicalType::BOOLEAN, false);
        const auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER, true);
        const auto row_id = make<c::AttributeReference>(c::MergeRows::row_id, d::LogicalType::BIGINT, false);
        const auto query = make<c::LocalRelation>(c::LogicalPlan::Attributes{source, target, key, row_id});
        const auto output = make<c::AttributeReference>("result", d::LogicalType::INTEGER, true);
        const auto truth = c::Literal::true_literal();
        const auto split = make<c::MergeRows::Split>(truth, c::Expression::Children{key},
            c::Expression::Children{make<c::Literal>(d::Value::INTEGER(7))});
        const auto keep = make<c::MergeRows::Keep>(truth, c::Expression::Children{key});
        const auto discard = make<c::MergeRows::Discard>(truth);
        const c::MergeRows::Instructions matched{split}, not_matched{keep}, by_source{discard};
        const auto strategy = make<v::DataSourceV2Strategy>();
        for (const bool cardinality : {false, true}) {
            const auto input = cardinality ? query : make<c::LocalRelation>(c::LogicalPlan::Attributes{source, target, key});
            const auto logical = make<c::MergeRows>(source, target, matched, not_matched, by_source, cardinality,
                c::LogicalPlan::Attributes{output}, input);
            ASSERT_TRUE(logical->resolved());
            const auto candidates = strategy->apply(logical); ASSERT_EQ(candidates.size(), 1u);
            const auto physical = cast<v::MergeRowsExec>(candidates[0]); ASSERT_TRUE(physical);
            EXPECT_EQ(physical->is_source_row_present(), source);
            EXPECT_EQ(physical->is_target_row_present(), target);
            EXPECT_EQ(physical->matched_instructions(), matched);
            EXPECT_EQ(physical->not_matched_instructions(), not_matched);
            EXPECT_EQ(physical->not_matched_by_source_instructions(), by_source);
            EXPECT_EQ(physical->check_cardinality(), cardinality);
            EXPECT_EQ(physical->output(), logical->output());
            const auto later = cast<e::PlanLater>(physical->child()); ASSERT_TRUE(later);
            EXPECT_EQ(later->plan(), input);
            EXPECT_EQ(physical->references().contains(*row_id), cardinality);
            EXPECT_TRUE(physical->produced_attributes().contains(*output));
            if (cardinality) EXPECT_EQ(physical->row_id_attribute(), row_id);
            EXPECT_EQ(logical->child(), input);
        }
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
