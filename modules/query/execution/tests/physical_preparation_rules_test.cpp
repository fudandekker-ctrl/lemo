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
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/adaptive/aqe_utils.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace a = e::aggregate; namespace d = duckdb;
using PP = e::SparkPlan::Ptr;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Input final : public e::LeafExecNode {
    using StoredAttributes = c::FieldCodec<Attributes>::Stored;
    using StoredOrdering = c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttributes, cppgc::Member<const c::Partitioning>, StoredOrdering> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) {
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), access.member(partitioning), c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "PreparationInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "fixture is leaf"); return make<Input>(output(), output_partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "fixture has no expression fields"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input = static_cast<const Input &>(other);
        return output() == input.output() && output_partitioning() == input.output_partitioning() && output_ordering() == input.output_ordering();
    }
    size_t parameter_hash() const override { return output().size(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture cannot compute"); }
private:
    c::PlanningFields<StoredAttributes, cppgc::Member<const c::Partitioning>, StoredOrdering> fields_;
};
auto attr(const char *name) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto order(c::Expression::Ptr value, c::SortDirection direction = c::SortDirection::ascending(),
    c::NullOrdering nulls = c::NullOrdering::nulls_first()) { return make<c::SortOrder>(value, direction, nulls); }
auto source(e::SparkPlan::Attributes attributes, c::PartitioningPtr distribution = make<c::SinglePartition>(), c::SortOrder::Ordering ordering = {}) {
    auto result = make<Input>(attributes, distribution, ordering);
    result->set_logical_link(make<c::LocalRelation>(attributes)); return result;
}
void positional_output_types() {
    auto access = c::CurrentAccess::get();
    const auto list = d::LogicalType::LIST(d::LogicalType::VARCHAR);
    const auto field = make<c::AttributeReference>("items", list, false);
    const auto key = attr("key");
    const auto plan = source({key, field});
    const auto metadata = c::MetadataBuilder().put("source", int64_t(5)).build();
    const auto occurrence = make<c::AttributeReference>("copied", list, true, metadata,
        c::ExprId::new_expr_id(), std::vector<std::string>{"consumer"});
    const e::SparkPlan::Attributes output{key, occurrence};
    ASSERT_TRUE(plan->can_supply_output(output));
    const auto projects = e::ProjectExec::positional_projection(access, plan->output(), output);
    ASSERT_EQ(projects.size(), 2U);
    EXPECT_TRUE(projects.front() == key);
    const auto alias = cast<c::Alias>(projects.back());
    ASSERT_TRUE(alias && alias->to_attribute()->fast_equals(*occurrence));
    const auto reference = cast<c::Attribute>(alias->child());
    ASSERT_TRUE(reference && reference->expr_id() == field->expr_id());
    EXPECT_FALSE(plan->can_supply_output({key}));
    EXPECT_FALSE(plan->can_supply_output({occurrence, key}));
    const auto collated = field->with_data_type(d::LogicalType::LIST(d::LogicalType::VARCHAR_COLLATION("nocase")));
    const auto annotated = field->with_type_annotations(c::TypeAnnotations::collection(list, false));
    for (const auto &changed : {collated, annotated}) {
        const e::SparkPlan::Attributes different{key, changed};
        EXPECT_FALSE(plan->can_supply_output(different));
        EXPECT_THROW(e::ProjectExec::positional_projection(access, plan->output(), different), std::invalid_argument);
        const auto projection = make<e::ProjectExec>(e::ProjectExec::NamedList{key, changed}, plan);
        EXPECT_TRUE(make<e::RemoveRedundantProjects>()->apply(projection) == projection);
    }
    const auto decimal = make<c::AttributeReference>("amount", d::LogicalType::DECIMAL(12, 2));
    const auto changed = decimal->with_data_type(d::LogicalType::DECIMAL(12, 3));
    const auto scaled = make<e::ProjectExec>(e::ProjectExec::NamedList{changed}, source({decimal}));
    EXPECT_TRUE(make<e::RemoveRedundantProjects>()->apply(scaled) == scaled);
}
void projects() {
    auto k = attr("k"), v = attr("v"); auto child = source({k, v});
    auto identity = make<e::ProjectExec>(e::ProjectExec::NamedList{k, v}, child);
    check(make<e::RemoveRedundantProjects>()->apply(identity) == child, "remove root identity projection");
    check(child->get_tag_value(e::SparkPlan::LOGICAL_PLAN_TAG).has_value(), "removed project restores child's own logical tag");
    check(make<e::RemoveRedundantProjects>(false)->apply(identity) == identity, "disabled rule preserves exact input");
    auto reversed = make<e::ProjectExec>(e::ProjectExec::NamedList{v, k}, child);
    check(make<e::RemoveRedundantProjects>()->apply(reversed) == reversed, "root output order required");
    auto outer = make<e::ProjectExec>(e::ProjectExec::NamedList{k}, reversed);
    const auto reduced = cast<e::ProjectExec>(make<e::RemoveRedundantProjects>()->apply(outer));
    check(reduced && reduced->child() == child, "retained project relaxes child column order");
    auto filter = make<e::FilterExec>(make<c::IsNotNull>(k), reversed);
    auto filtered_outer = make<e::ProjectExec>(e::ProjectExec::NamedList{k}, filter);
    auto filtered = cast<e::ProjectExec>(make<e::RemoveRedundantProjects>()->apply(filtered_outer));
    check(filtered->child()->children()[0] == child, "Filter propagates relaxed column ordering");
    auto narrowed = make<e::ProjectExec>(e::ProjectExec::NamedList{k->with_nullability(false), v}, child);
    check(make<e::RemoveRedundantProjects>()->apply(narrowed) == narrowed, "nullable child cannot replace nonnullable output");
    auto duplicate = make<e::ProjectExec>(e::ProjectExec::NamedList{k, k}, child);
    check(make<e::RemoveRedundantProjects>()->apply(duplicate) == duplicate, "duplicate output is not a set comparison");
    auto linked = make<e::ProjectExec>(e::ProjectExec::NamedList{k, v}, child);
    linked->set_logical_link(make<c::Project>(c::Project::ProjectList{k, v}, child->logical_link()));
    check(make<e::RemoveRedundantProjects>()->apply(linked) == linked, "distinct logical link retains Project for AQE mapping");
    auto equal_link = make<e::ProjectExec>(e::ProjectExec::NamedList{k, v}, child);
    equal_link->set_logical_link(child->logical_link()->clone());
    check(make<e::RemoveRedundantProjects>()->apply(equal_link) == child, "logical link uses structural equality, not pointer identity");
    auto foreign_id = k->expr_id(); foreign_id.process_id[0] ^= 1;
    auto collision = make<e::ProjectExec>(e::ProjectExec::NamedList{k->with_expr_id(foreign_id), v}, child);
    check(make<e::RemoveRedundantProjects>()->apply(collision) == collision, "cross-instance numeric id collision retains projection");
    auto unlinked = make<Input>(e::SparkPlan::Attributes{k, v}, make<c::SinglePartition>());
    bool rejected = false;
    try { make<e::RemoveRedundantProjects>()->apply(make<e::ProjectExec>(e::ProjectExec::NamedList{k, v}, unlinked)); }
    catch (const std::logic_error &) { rejected = true; }
    check(rejected, "missing child logical link is not silently ignored");
}
void sorts() {
    auto k = attr("k"), v = attr("v"); auto ascending = order(k);
    auto child = source({k, v}, make<c::SinglePartition>(), {ascending, order(v)});
    auto local = make<e::SortExec>(c::SortOrder::Ordering{ascending}, false, child);
    auto global = make<e::SortExec>(c::SortOrder::Ordering{ascending}, true, child);
    check(make<e::RemoveRedundantSorts>()->apply(local) == child && make<e::RemoveRedundantSorts>()->apply(global) == child, "prefix order and single partition satisfy local/global sort");
    check(make<e::RemoveRedundantSorts>(false)->apply(local) == local, "disabled sort optimization");
    auto hash = source({k}, make<c::HashPartitioning>(c::Expression::Children{k}, 3), {ascending});
    auto global_hash = make<e::SortExec>(c::SortOrder::Ordering{ascending}, true, hash);
    check(make<e::RemoveRedundantSorts>()->apply(global_hash) == global_hash, "ordered hash partitions do not satisfy global range distribution");
    auto descending = make<e::SortExec>(c::SortOrder::Ordering{order(k, c::SortDirection::descending())}, false, child);
    check(make<e::RemoveRedundantSorts>()->apply(descending) == descending, "different direction retained");
    auto nulls_last = make<e::SortExec>(c::SortOrder::Ordering{order(k, c::SortDirection::ascending(), c::NullOrdering::nulls_last())}, false, child);
    check(make<e::RemoveRedundantSorts>()->apply(nulls_last) == nulls_last, "different NULL ordering retained");
}
void aggregates() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    auto k = attr("k"), v = attr("v"); auto ordered = source({k, v}, make<c::SinglePartition>(), {order(k)});
    auto unordered = source({k, v}); auto function = lemo::bind_native_count_star(connection);
    auto partial = make<c::AggregateExpression>(function, c::AggregateMode::Partial, false);
    auto final = make<c::AggregateExpression>(function, c::AggregateMode::Final, false, std::nullopt, partial->result_id());
    auto make_aggregate = [&](PP child, e::PlanningBorrow<const c::AggregateExpression> expression, bool keys = true) {
        a::AggregateExecRequest request; request.child = child;
        if (keys) request.grouping_expressions = {k};
        request.aggregate_expressions = {expression}; request.aggregate_attributes = {expression->result_attribute()};
        request.result_expressions = {expression->result_attribute()};
        if (keys) request.result_expressions.insert(request.result_expressions.begin(), k);
        return make<a::HashAggregateExec>(request.required_child_distribution_expressions, false, std::nullopt,
            request.grouping_expressions, request.aggregate_expressions, request.aggregate_attributes, 0,
            request.result_expressions, child, lemo::qualify_native_hash_aggregate(connection, request));
    };
    auto hash = make_aggregate(ordered, partial);
    check(make<e::ReplaceHashWithSortAgg>()->apply(hash) == hash, "hash replacement defaults off as SQLConf");
    const auto converted = cast<a::SortAggregateExec>(make<e::ReplaceHashWithSortAgg>(true)->apply(hash));
    check(converted && converted->child() == ordered && converted->aggregate_expressions()[0]->mode() == c::AggregateMode::Partial,
        "ordered child replaces one partial hash, retaining mode");
    auto no_order = make_aggregate(unordered, partial); check(make<e::ReplaceHashWithSortAgg>(true)->apply(no_order) == no_order, "no sort inserted to enable optional replacement");
    auto no_key = make_aggregate(ordered, partial, false); check(make<e::ReplaceHashWithSortAgg>(true)->apply(no_key) == no_key, "global aggregation not replaced");
    auto parent = make_aggregate(hash, final); auto logical = make<c::Aggregate>(c::Expression::Children{k}, c::Aggregate::AggregateList{k}, ordered->logical_link());
    hash->set_logical_link(logical); parent->set_logical_link(logical->clone());
    const auto fused = cast<a::SortAggregateExec>(make<e::ReplaceHashWithSortAgg>(true)->apply(parent));
    check(fused && fused->child() == ordered && fused->aggregate_expressions()[0]->mode() == c::AggregateMode::Complete &&
        fused->aggregate_expressions()[0]->result_id() == final->result_id() && fused->output()[1]->expr_id() == parent->output()[1]->expr_id(),
        "sameResult partial/final pair fuses, preserving result identities");
    const auto predicate = make<c::IsNull>(k);
    const auto filtered_partial = make<c::AggregateExpression>(function,
        c::AggregateMode::Partial, false, predicate, partial->result_id());
    auto filtered_hash = make_aggregate(ordered, filtered_partial);
    auto filtered_parent = make_aggregate(filtered_hash, final);
    filtered_hash->set_logical_link(logical); filtered_parent->set_logical_link(logical->clone());
    const auto filtered_fused = cast<a::SortAggregateExec>(
        make<e::ReplaceHashWithSortAgg>(true)->apply(filtered_parent));
    check(filtered_fused && !final->filter() && filtered_fused->child() == ordered &&
        filtered_fused->aggregate_expressions()[0]->mode() == c::AggregateMode::Complete &&
        filtered_fused->aggregate_expressions()[0]->filter() == filtered_partial->filter() &&
        filtered_fused->aggregate_expressions()[0]->aggregate_function() == final->aggregate_function() &&
        filtered_fused->aggregate_expressions()[0]->result_id() == final->result_id() &&
        filtered_fused->aggregate_attributes()[0]->expr_id() == filtered_parent->aggregate_attributes()[0]->expr_id() &&
        filtered_fused->output()[1]->expr_id() == filtered_parent->output()[1]->expr_id(),
        "Complete restores actual Partial FILTER without restoring a Final merge FILTER or changing final identities");
    using AggregateList = a::HashAggregateExec::AggregateList;
    const auto many = [&](PP child, AggregateList expressions) {
        a::AggregateExecRequest request; request.child = child; request.grouping_expressions = {k};
        request.aggregate_expressions = std::move(expressions); request.result_expressions = {k};
        for (const auto &expression : request.aggregate_expressions) {
            request.aggregate_attributes.push_back(expression->result_attribute());
            request.result_expressions.push_back(expression->result_attribute());
        }
        return make<a::HashAggregateExec>(request.required_child_distribution_expressions, false, std::nullopt,
            request.grouping_expressions, request.aggregate_expressions, request.aggregate_attributes, 0,
            request.result_expressions, child, lemo::qualify_native_hash_aggregate(connection, request));
    };
    const auto no_complete = [&](AggregateList updates, AggregateList merges) {
        auto producer = many(ordered, std::move(updates));
        auto consumer = many(producer, std::move(merges));
        producer->set_logical_link(logical); consumer->set_logical_link(logical->clone());
        const auto rewritten = make<e::ReplaceHashWithSortAgg>(true)->apply(consumer);
        bool saw_partial = false, saw_final = false, saw_complete = false;
        rewritten->foreach_up([&](const PP &node) {
            AggregateList expressions;
            if (const auto hash_node = cast<a::HashAggregateExec>(node))
                expressions = hash_node->aggregate_expressions();
            if (const auto sort_node = cast<a::SortAggregateExec>(node))
                expressions = sort_node->aggregate_expressions();
            for (const auto &expression : expressions) {
                saw_partial |= expression->mode() == c::AggregateMode::Partial;
                saw_final |= expression->mode() == c::AggregateMode::Final;
                saw_complete |= expression->mode() == c::AggregateMode::Complete;
            }
        });
        check(saw_partial && saw_final && !saw_complete,
            "unmatched producer/consumer identities retain phase boundaries while allowing individual replacement");
    };
    const auto foreign_id = make<c::AggregateExpression>(function, c::AggregateMode::Final, false);
    no_complete({filtered_partial}, {foreign_id});
    const auto other_function = lemo::bind_native_count(connection, v);
    no_complete({filtered_partial}, {make<c::AggregateExpression>(other_function,
        c::AggregateMode::Final, false, std::nullopt, final->result_id())});
    no_complete({filtered_partial}, {make<c::AggregateExpression>(function,
        c::AggregateMode::Final, true, std::nullopt, final->result_id())});
    no_complete({filtered_partial, filtered_partial}, {final, foreign_id});
    no_complete({filtered_partial, filtered_partial}, {final});
    no_complete({filtered_partial}, {final, foreign_id});
    auto wrong_link_parent = make_aggregate(hash, final); wrong_link_parent->set_logical_link(make<c::LocalRelation>(c::LogicalPlan::Attributes{v}));
    check(bool(cast<a::HashAggregateExec>(make<e::ReplaceHashWithSortAgg>(true)->apply(wrong_link_parent))),
        "adjacent aggregates with distinct logical origins do not fuse");
    auto reversed = make<e::ProjectExec>(e::ProjectExec::NamedList{v, k}, ordered);
    for (auto mode : {c::AggregateMode::Partial, c::AggregateMode::PartialMerge, c::AggregateMode::Final, c::AggregateMode::Complete}) {
        auto expression = make<c::AggregateExpression>(function, mode, false);
        auto h = make_aggregate(reversed, expression); auto s = h->to_sort_aggregate();
        const bool keep = mode == c::AggregateMode::Final || mode == c::AggregateMode::PartialMerge;
        auto h_after = make<e::RemoveRedundantProjects>()->apply(h), s_after = make<e::RemoveRedundantProjects>()->apply(s);
        check((h_after->children()[0] == reversed) == keep && (s_after->children()[0] == reversed) == keep,
            "both BaseAggregateExec template families preserve mode-specific column order");
    }
}
// Keep shuffle defaults separate from AQE initial partition configuration.
void shuffle_partition_configuration() {
    using Conf = lemo::sql::internal::SQLConf;
    auto conf = Conf::create_native_safe(); Conf::ExistingScope scope(conf);
    check(conf->default_num_shuffle_partitions() == 200 && !conf->coalesce_partitions_initial_partition_num(),
        "unconfigured SQLConf uses the Spark default with no AQE override");
    for (const auto *key : {"spark.sql.shuffle.partitions", "spark.sql.adaptive.coalescePartitions.initialPartitionNum"}) {
        EXPECT_THROW(conf->set_conf_string(key, "0"), std::exception);
    }
    conf->set_conf_string("spark.sql.shuffle.partitions", "17");
    check(conf->num_shuffle_partitions() == 17, "AQE inherits the configured partition count");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.initialPartitionNum", "31");
    check(conf->num_shuffle_partitions() == 31 && conf->default_num_shuffle_partitions() == 17, "AQE initial/default counts remain separate");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", "false");
    check(conf->num_shuffle_partitions() == 17, "coalescing off retains configured default shuffle count");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled", "true");
    conf->set_conf_string("spark.sql.adaptive.enabled", "false");
    check(conf->num_shuffle_partitions() == 17, "AQE off retains configured default shuffle count");
}

}

TEST(SparkPhysicalPreparationRules, PositionalOutputTypes) {
    lemo::test::physical::owner_run([] { positional_output_types(); });
}

TEST(SparkPhysicalPreparationRules, Projects) {
    lemo::test::physical::owner_run([] {
        projects();
    });
}

TEST(SparkPhysicalPreparationRules, Sorts) {
    lemo::test::physical::owner_run([] {
        sorts();
    });
}

TEST(SparkPhysicalPreparationRules, Aggregates) {
    lemo::test::physical::owner_run([] {
        aggregates();
    });
}

TEST(SparkPhysicalPreparationRules, ShufflePartitionConfiguration) {
    lemo::test::physical::owner_run([] {
        shuffle_partition_configuration();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
