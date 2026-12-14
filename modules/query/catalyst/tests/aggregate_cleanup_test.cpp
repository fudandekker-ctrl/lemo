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
#include "lemo/catalyst/optimizer/eliminate_distinct.hpp"
#include "lemo/catalyst/optimizer/remove_literal_from_group_expressions.hpp"
#include "lemo/catalyst/optimizer/remove_repetition_from_group_expressions.hpp"
#include "lemo/catalyst/optimizer/foldable_propagation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, message);
}
auto attribute(std::string name) { return make<AttributeReference>(std::move(name), d::LogicalType::INTEGER, true); }
auto literal(int n) { return make<Literal>(d::Value::INTEGER(n)); }
bool same_output(const Plan &left, const Plan &right) {
    const auto a = left->output(), b = right->output();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
class Hint final : public AggregateHint {
    struct GCArgs {};friend struct NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:Hint(PlanningOwnerAccess &access,GCArgs &&) noexcept : AggregateHint(access) {}
};
class AggregateBatch final : public RuleExecutor<LogicalPlan> {
    struct GCArgs {};friend struct NodeFactory<AggregateBatch>;static GCArgs prepare(PlanningOwnerAccess &) {return {};}
public:AggregateBatch(PlanningOwnerAccess &access,GCArgs &&) noexcept : RuleExecutor(access) {}
protected:
    std::vector<Batch> batches() const override {
        return {{"Aggregate", fixed_point(100), {make<RemoveLiteralFromGroupExpressions>(), make<RemoveRepetitionFromGroupExpressions>()}}};
    }
    std::string name() const override { return "AggregateCleanupSourceBatchFixture"; }
    RuleExecutorSettings settings() const override { RuleExecutorSettings s; s.testing = true; return s; }
};
class VolatileFixture final : public UnaryExpression {
private:
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;};friend struct NodeFactory<VolatileFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Expr child) {return {capture_origin(),prepare_children(access,Children{child})};}
public:VolatileFixture(PlanningOwnerAccess &access,GCArgs &&args) noexcept : UnaryExpression(access,std::move(args.origin),std::move(args.children)) {}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "VolatileGroupKeyFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make<VolatileFixture>(children.at(0)); }
};
// Opaque metadata wrapper preserves a misleading display name while exposing
// no duplicate-insensitivity proof. It has no evaluator or native provider.
class UnknownDefinition final : public NativeAggregateDefinition {
private:
    struct GCArgs {std::tuple<cppgc::Member<const NativeAggregateDefinition>> fields;};friend struct NodeFactory<UnknownDefinition>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const NativeAggregateDefinition> native) {return {{access.member(native)}};}
    PlanningBorrow<const NativeAggregateDefinition> native() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    UnknownDefinition(PlanningOwnerAccess &access,GCArgs &&args) noexcept : NativeAggregateDefinition(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {NativeAggregateDefinition::Trace(v);fields_.Trace(v);}
    const std::vector<AnnotatedType> &argument_types() const override { return native()->argument_types(); }
    const AnnotatedType &result_type() const override { return native()->result_type(); }
    const d::LogicalType &state_type() const override { return native()->state_type(); }
    const std::string &name() const override { return native()->name(); }
    bool deterministic() const override { return native()->deterministic(); }
    bool throwable() const override { return true; }
    bool order_dependent() const override { return native()->order_dependent(); }
    bool equals(const NativeAggregateDefinition &other) const override { return this == &other; }
    size_t hash_code() const override { return native()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const NativeAggregateDefinition>> fields_;
};
auto aggregate_call(const PlanningBorrow<const AggregateFunction> &function, AggregateMode mode = AggregateMode::Complete,
    std::optional<Expr> filter = {}) {
    return make<AggregateExpression>(function, mode, true, std::move(filter));
}
auto aggregate_plan(Plan child, Expression::Children groups, const PlanningBorrow<const AggregateExpression> &call,
    PlanningBorrow<const AggregateHint> hint = {}) {
    return make<Aggregate>(std::move(groups), Aggregate::AggregateList{make<Alias>(call, "value")}, std::move(child), std::move(hint));
}
PlanningBorrow<const AggregateExpression> selected_call(const Plan &plan) {
    const auto aggregate = cast<const Aggregate>(plan); check(bool(aggregate), "expected Aggregate");
    const auto output = cast<const Alias>(aggregate->aggregate_expressions().at(0)); check(bool(output), "expected aggregate Alias");
    auto call = cast<const AggregateExpression>(output->child()); check(bool(call), "expected AggregateExpression"); return call;
}
void distinct_native_facts(d::Connection &connection) {
    auto rule=make<EliminateDistinct>();
    auto a = attribute("a"); auto input = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto maximum = lemo::bind_native_max(connection, a);
    auto first = lemo::bind_native_first(connection, a, false);
    auto first_nonnull = lemo::bind_native_first(connection, a, true);
    auto sum = lemo::bind_native_sum(connection, a);
    auto count = lemo::bind_native_count(connection, a);
    check(maximum->duplicate_agnostic() && first->duplicate_agnostic() && first_nonnull->duplicate_agnostic(), "native max/first facts prove duplicate insensitivity");
    check(!sum->duplicate_agnostic() && !count->duplicate_agnostic(), "native sum/count remain duplicate sensitive");
    for (const auto &function : std::vector<PlanningBorrow<const NativeAggregateFunction>>{maximum, first, first_nonnull}) {
        for (auto mode : {AggregateMode::Partial, AggregateMode::PartialMerge, AggregateMode::Final, AggregateMode::Complete}) {
            Expr filter = make<IsNotNull>(a);
            auto call = aggregate_call(function, mode, filter); auto hint = make<Hint>();
            auto original = aggregate_plan(input, {}, call, hint);
            auto result = cast<const Aggregate>(rule->apply(original)); auto lowered = selected_call(result);
            check(!lowered->is_distinct() && lowered->aggregate_function() == function && lowered->mode() == mode &&
                lowered->filter() == call->filter() && lowered->result_id() == call->result_id(), "DISTINCT clearing retains function/mode/filter/result identity");
            check(same_output(result, original) && result->hint() == hint && result->child() == input, "aggregate output/hint/child retained");
            check(call->is_distinct(), "original DISTINCT call immutable");
        }
    }
    for (const auto &function : std::vector<PlanningBorrow<const NativeAggregateFunction>>{sum, count}) {
        auto original = aggregate_plan(input, {}, aggregate_call(function));
        check(rule->apply(original) == original, "duplicate-sensitive aggregate without unique child stays DISTINCT");
    }
    auto opaque = make<NativeAggregateFunction>(Expression::Children{a}, make<UnknownDefinition>(maximum->definition()));
    auto unknown = aggregate_plan(input, {}, aggregate_call(opaque));
    check(opaque->pretty_name() == maximum->pretty_name() && !EliminateDistinct::is_duplicate_agnostic(*opaque) && rule->apply(unknown) == unknown,
        "display name cannot stand in for duplicate-insensitivity proof");
    auto bigint = make<AttributeReference>("big", d::LogicalType::BIGINT, true);
    auto stale = cast<const NativeAggregateFunction>(maximum->with_new_children({bigint}));
    check(stale && !stale->resolved() && !stale->duplicate_agnostic(), "stale native binding cannot publish semantic proof");
    auto inner = aggregate_plan(input, {}, aggregate_call(maximum));
    auto parent = make<Project>(Project::ProjectList{inner->output().at(0)}, inner);
    auto rewritten = cast<const Project>(rule->apply(parent));
    check(!selected_call(rewritten->child())->is_distinct() && same_output(rewritten, parent), "non-root Aggregate is rewritten with parent identity retained");
    auto scalar = make<ScalarSubquery>(inner);
    auto host = make<Project>(Project::ProjectList{make<Alias>(scalar, "held")}, make<OneRowRelation>());
    check(rule->apply(host) == host && selected_call(scalar->plan())->is_distinct(), "ordinary rule leaves held subqueries to explicit recursion");
    PlanningBorrow<const NativeAggregateFunction> exported;
    {
        d::DuckDB producer(nullptr); d::Connection producer_connection(producer);
        exported = lemo::bind_native_max(producer_connection, a);
    }
    auto restored = lemo::restore_native_aggregate_function(connection, *exported);
    check(exported->duplicate_agnostic() && restored && restored->Function().GetDistinctDependent() == d::AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT,
        "frozen native duplicate fact survives independent producer destruction and restore");
}
void distinct_child_keys(d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b");
    const auto input = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto distinct_on_a = [&] { return make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input); };
    for (bool use_count : {false, true}) {
        auto function = use_count ? lemo::bind_native_count(connection, a) : lemo::bind_native_sum(connection, a);
        auto child = distinct_on_a();
        auto original = aggregate_plan(child, {}, aggregate_call(function));
        check(!selected_call(make<EliminateDistinct>()->apply(original))->is_distinct(), "child unique key contained in arguments removes COUNT/SUM DISTINCT");
        auto compound = make<Aggregate>(Expression::Children{a, b}, Aggregate::AggregateList{a, b}, input);
        auto not_subset = aggregate_plan(compound, {}, aggregate_call(function));
        check(make<EliminateDistinct>()->apply(not_subset) == not_subset, "composite child key is not a proof for only one aggregate argument");
        DistinctKeyOptions off; off.propagate_distinct_keys_enabled = false;
        auto disabled = aggregate_plan(distinct_on_a(), {}, aggregate_call(function));
        check(make<EliminateDistinct>(off)->apply(disabled) == disabled, "propagation disabled on fresh child retains DISTINCT");
    }
    auto count = lemo::bind_native_count(connection, a);
    auto loses_key = make<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{make<Alias>(count->to_aggregate_expression(), "n")}, input);
    auto unknown = aggregate_plan(loses_key, {}, aggregate_call(lemo::bind_native_sum(connection, loses_key->output().at(0))));
    check(make<EliminateDistinct>()->apply(unknown) == unknown, "child grouping key missing from output yields no uniqueness proof");
}
void grouping_cleanup(d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b"); auto input = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto call = lemo::bind_native_sum(connection, b)->to_aggregate_expression(); auto output = make<Alias>(call, "s"); auto hint = make<Hint>();
    auto original = make<Aggregate>(Expression::Children{a, literal(7), literal(9)}, Aggregate::AggregateList{output}, input, hint);
    auto result = cast<const Aggregate>(make<RemoveLiteralFromGroupExpressions>()->apply(original));
    check(result->grouping_expressions() == Expression::Children{a} && result->aggregate_expressions() == original->aggregate_expressions() &&
        same_output(result, original) && result->child() == input && result->hint() == hint, "foldable grouping keys removed without disturbing aggregate contracts");
    auto all_literals = make<Aggregate>(Expression::Children{literal(7), make<Literal>(d::Value("x"))}, Aggregate::AggregateList{output}, input, hint);
    auto zero = cast<const Aggregate>(make<RemoveLiteralFromGroupExpressions>()->apply(all_literals));
    auto group = cast<const Literal>(zero->grouping_expressions().at(0));
    check(zero->grouping_expressions().size() == 1 && group && group->data_type() == d::LogicalType::INTEGER && group->value().GetValue<int32_t>() == 0,
        "all-foldable grouping retains source INTEGER zero key for empty-input semantics");
    auto global = make<Aggregate>(Expression::Children{}, Aggregate::AggregateList{output}, input);
    check(make<RemoveLiteralFromGroupExpressions>()->apply(global) == global, "global aggregate remains global");
    auto volatile_key = make<VolatileFixture>(a);
    auto repetitions = make<Aggregate>(Expression::Children{a, a->with_name("same_id"), volatile_key, volatile_key}, Aggregate::AggregateList{output}, input, hint);
    auto unique = cast<const Aggregate>(make<RemoveRepetitionFromGroupExpressions>()->apply(repetitions));
    check(unique->grouping_expressions() == Expression::Children{a, volatile_key, volatile_key} && unique->hint() == hint && same_output(unique, repetitions),
        "semantic deterministic repetition removed while nondeterministic occurrences remain distinct");
    auto combined = make<Aggregate>(Expression::Children{a, literal(7), a->with_name("same_id"), volatile_key, volatile_key}, Aggregate::AggregateList{output}, input, hint);
    auto optimized = cast<const Aggregate>(make<AggregateBatch>()->execute(combined));
    check(optimized->grouping_expressions() == Expression::Children{a, volatile_key, volatile_key}, "source Aggregate fixed-point batch composes literal and repetition cleanup");
    auto aliased_literal = make<Alias>(literal(1), "constant");
    auto projected = make<Project>(Project::ProjectList{a, b, aliased_literal}, input);
    auto alias_groups = make<Aggregate>(Expression::Children{a, aliased_literal->to_attribute()}, Aggregate::AggregateList{output}, projected);
    auto propagated = make<FoldablePropagation>()->apply(alias_groups);
    auto alias_result = cast<const Aggregate>(make<AggregateBatch>()->execute(propagated));
    check(alias_result->grouping_expressions() == Expression::Children{a}, "source aliased-literal scenario consumes real FoldablePropagation before grouping cleanup");
    auto scalar = make<ScalarSubquery>(all_literals);
    auto host = make<Project>(Project::ProjectList{make<Alias>(scalar, "held")}, make<OneRowRelation>());
    check(make<RemoveLiteralFromGroupExpressions>()->apply(host) == host && make<RemoveRepetitionFromGroupExpressions>()->apply(host) == host,
        "group cleanup ordinary traversal does not enter held subquery plans");
    rejects([&] { make<EliminateDistinct>()->apply({}); }, "null DISTINCT rule input rejected");
    rejects([&] { make<RemoveLiteralFromGroupExpressions>()->apply({}); }, "null literal cleanup input rejected");
    rejects([&] { make<RemoveRepetitionFromGroupExpressions>()->apply({}); }, "null repetition cleanup input rejected");
}
void empty_input_oracle(d::Connection &connection) {
    auto value = [&](const std::string &sql) {
        auto result = connection.Query(sql); if (result->HasError()) throw std::runtime_error(result->GetError());
        auto chunk = result->Fetch(); check(chunk && chunk->size() == 1, "empty-input oracle returns one row"); return chunk->GetValue(0, 0).GetValue<int64_t>();
    };
    check(value("SELECT count(*) FROM (SELECT sum(a) FROM (SELECT 1::INTEGER a WHERE false) t GROUP BY 0::INTEGER) q") == 0 &&
        value("SELECT count(*) FROM (SELECT sum(a) FROM (SELECT 1::INTEGER a WHERE false) t) q") == 1,
        "native oracle confirms retaining grouped empty-input semantics differs from global aggregate");
}
}

TEST(CatalystAggregateCleanup, DistinctNativeFacts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        distinct_native_facts(connection);
    });
}

TEST(CatalystAggregateCleanup, DistinctChildKeys) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        distinct_child_keys(connection);
    });
}

TEST(CatalystAggregateCleanup, GroupingCleanup) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        grouping_cleanup(connection);
    });
}

TEST(CatalystAggregateCleanup, EmptyInputOracle) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        empty_input_oracle(connection);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
