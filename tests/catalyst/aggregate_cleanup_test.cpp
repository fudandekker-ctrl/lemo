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
#include "cspark/catalyst/optimizer/eliminate_distinct.hpp"
#include "cspark/catalyst/optimizer/remove_literal_from_group_expressions.hpp"
#include "cspark/catalyst/optimizer/remove_repetition_from_group_expressions.hpp"
#include "cspark/catalyst/optimizer/foldable_propagation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d = duckdb;
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
    check(rejected, message);
}
auto attribute(std::string name) { return std::make_shared<AttributeReference>(std::move(name), d::LogicalType::INTEGER, true); }
auto literal(int n) { return std::make_shared<Literal>(d::Value::INTEGER(n)); }
bool same_output(const Plan &left, const Plan &right) {
    const auto a = left->output(), b = right->output();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
class Hint final : public AggregateHint {};
class AggregateBatch final : public RuleExecutor<LogicalPlan> {
protected:
    std::vector<Batch> batches() const override {
        return {{"Aggregate", fixed_point(100), {std::make_shared<RemoveLiteralFromGroupExpressions>(), std::make_shared<RemoveRepetitionFromGroupExpressions>()}}};
    }
    std::string name() const override { return "AggregateCleanupSourceBatchFixture"; }
    RuleExecutorSettings settings() const override { RuleExecutorSettings s; s.testing = true; return s; }
};
class VolatileFixture final : public UnaryExpression {
public:
    explicit VolatileFixture(Expr child) : UnaryExpression(std::move(child)) {}
    d::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool deterministic() const override { return false; }
    bool foldable() const override { return false; }
    std::string node_name() const override { return "VolatileGroupKeyFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<VolatileFixture>(children.at(0)); }
};
// Opaque metadata wrapper preserves a misleading display name while exposing
// no duplicate-insensitivity proof. It has no evaluator or native provider.
class UnknownDefinition final : public NativeAggregateDefinition {
public:
    explicit UnknownDefinition(std::shared_ptr<const NativeAggregateDefinition> native) : native_(std::move(native)) {}
    const std::vector<AnnotatedType> &argument_types() const override { return native_->argument_types(); }
    const AnnotatedType &result_type() const override { return native_->result_type(); }
    const d::LogicalType &state_type() const override { return native_->state_type(); }
    const std::string &name() const override { return native_->name(); }
    bool deterministic() const override { return native_->deterministic(); }
    bool throwable() const override { return true; }
    bool order_dependent() const override { return native_->order_dependent(); }
    bool equals(const NativeAggregateDefinition &other) const override { return this == &other; }
    size_t hash_code() const override { return native_->hash_code(); }
private:
    const std::shared_ptr<const NativeAggregateDefinition> native_;
};
auto aggregate_call(const std::shared_ptr<const AggregateFunction> &function, AggregateMode mode = AggregateMode::Complete,
    std::optional<Expr> filter = {}) {
    return std::make_shared<AggregateExpression>(function, mode, true, std::move(filter));
}
auto aggregate_plan(Plan child, Expression::Children groups, const std::shared_ptr<const AggregateExpression> &call,
    std::shared_ptr<const AggregateHint> hint = {}) {
    return std::make_shared<Aggregate>(std::move(groups), Aggregate::AggregateList{std::make_shared<Alias>(call, "value")}, std::move(child), std::move(hint));
}
std::shared_ptr<const AggregateExpression> selected_call(const Plan &plan) {
    const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(plan); check(bool(aggregate), "expected Aggregate");
    const auto output = std::dynamic_pointer_cast<const Alias>(aggregate->aggregate_expressions().front()); check(bool(output), "expected aggregate Alias");
    auto call = std::dynamic_pointer_cast<const AggregateExpression>(output->child()); check(bool(call), "expected AggregateExpression"); return call;
}
void distinct_native_facts(d::Connection &connection) {
    EliminateDistinct rule;
    auto a = attribute("a"); auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto maximum = cspark::bind_native_max(connection, a);
    auto first = cspark::bind_native_first(connection, a, false);
    auto first_nonnull = cspark::bind_native_first(connection, a, true);
    auto sum = cspark::bind_native_sum(connection, a);
    auto count = cspark::bind_native_count(connection, a);
    check(maximum->duplicate_agnostic() && first->duplicate_agnostic() && first_nonnull->duplicate_agnostic(), "native max/first facts prove duplicate insensitivity");
    check(!sum->duplicate_agnostic() && !count->duplicate_agnostic(), "native sum/count remain duplicate sensitive");
    for (const auto &function : std::vector<std::shared_ptr<const NativeAggregateFunction>>{maximum, first, first_nonnull}) {
        for (auto mode : {AggregateMode::Partial, AggregateMode::PartialMerge, AggregateMode::Final, AggregateMode::Complete}) {
            Expr filter = std::make_shared<IsNotNull>(a);
            auto call = aggregate_call(function, mode, filter); auto hint = std::make_shared<Hint>();
            auto original = aggregate_plan(input, {}, call, hint);
            auto result = std::dynamic_pointer_cast<const Aggregate>(rule.apply(original)); auto lowered = selected_call(result);
            check(!lowered->is_distinct() && lowered->aggregate_function() == function && lowered->mode() == mode &&
                lowered->filter() == call->filter() && lowered->result_id() == call->result_id(), "DISTINCT clearing retains function/mode/filter/result identity");
            check(same_output(result, original) && result->hint() == hint && result->child() == input, "aggregate output/hint/child retained");
            check(call->is_distinct(), "original DISTINCT call immutable");
        }
    }
    for (const auto &function : std::vector<std::shared_ptr<const NativeAggregateFunction>>{sum, count}) {
        auto original = aggregate_plan(input, {}, aggregate_call(function));
        check(rule.apply(original) == original, "duplicate-sensitive aggregate without unique child stays DISTINCT");
    }
    auto opaque = std::make_shared<NativeAggregateFunction>(Expression::Children{a}, std::make_shared<UnknownDefinition>(maximum->definition()));
    auto unknown = aggregate_plan(input, {}, aggregate_call(opaque));
    check(opaque->pretty_name() == maximum->pretty_name() && !EliminateDistinct::is_duplicate_agnostic(*opaque) && rule.apply(unknown) == unknown,
        "display name cannot stand in for duplicate-insensitivity proof");
    auto bigint = std::make_shared<AttributeReference>("big", d::LogicalType::BIGINT, true);
    auto stale = std::dynamic_pointer_cast<const NativeAggregateFunction>(maximum->with_new_children({bigint}));
    check(stale && !stale->resolved() && !stale->duplicate_agnostic(), "stale native binding cannot publish semantic proof");
    auto inner = aggregate_plan(input, {}, aggregate_call(maximum));
    auto parent = std::make_shared<Project>(Project::ProjectList{inner->output()[0]}, inner);
    auto rewritten = std::dynamic_pointer_cast<const Project>(rule.apply(parent));
    check(!selected_call(rewritten->child())->is_distinct() && same_output(rewritten, parent), "non-root Aggregate is rewritten with parent identity retained");
    auto scalar = std::make_shared<ScalarSubquery>(inner);
    auto host = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar, "held")}, std::make_shared<OneRowRelation>());
    check(rule.apply(host) == host && selected_call(scalar->plan())->is_distinct(), "ordinary rule leaves held subqueries to explicit recursion");
    std::shared_ptr<const NativeAggregateFunction> exported;
    {
        d::DuckDB producer(nullptr); d::Connection producer_connection(producer);
        exported = cspark::bind_native_max(producer_connection, a);
    }
    auto restored = cspark::restore_native_aggregate_function(connection, *exported);
    check(exported->duplicate_agnostic() && restored->Function().GetDistinctDependent() == d::AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT,
        "frozen native duplicate fact survives independent producer destruction and restore");
}
void distinct_child_keys(d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b");
    const auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto distinct_on_a = [&] { return std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input); };
    for (bool use_count : {false, true}) {
        auto function = use_count ? cspark::bind_native_count(connection, a) : cspark::bind_native_sum(connection, a);
        auto child = distinct_on_a();
        auto original = aggregate_plan(child, {}, aggregate_call(function));
        check(!selected_call(EliminateDistinct().apply(original))->is_distinct(), "child unique key contained in arguments removes COUNT/SUM DISTINCT");
        auto compound = std::make_shared<Aggregate>(Expression::Children{a, b}, Aggregate::AggregateList{a, b}, input);
        auto not_subset = aggregate_plan(compound, {}, aggregate_call(function));
        check(EliminateDistinct().apply(not_subset) == not_subset, "composite child key is not a proof for only one aggregate argument");
        DistinctKeyOptions off; off.propagate_distinct_keys_enabled = false;
        auto disabled = aggregate_plan(distinct_on_a(), {}, aggregate_call(function));
        check(EliminateDistinct(off).apply(disabled) == disabled, "propagation disabled on fresh child retains DISTINCT");
    }
    auto count = cspark::bind_native_count(connection, a);
    auto loses_key = std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{std::make_shared<Alias>(count->to_aggregate_expression(), "n")}, input);
    auto unknown = aggregate_plan(loses_key, {}, aggregate_call(cspark::bind_native_sum(connection, loses_key->output()[0])));
    check(EliminateDistinct().apply(unknown) == unknown, "child grouping key missing from output yields no uniqueness proof");
}
void grouping_cleanup(d::Connection &connection) {
    auto a = attribute("a"), b = attribute("b"); auto input = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto call = cspark::bind_native_sum(connection, b)->to_aggregate_expression(); auto output = std::make_shared<Alias>(call, "s"); auto hint = std::make_shared<Hint>();
    auto original = std::make_shared<Aggregate>(Expression::Children{a, literal(7), literal(9)}, Aggregate::AggregateList{output}, input, hint);
    auto result = std::dynamic_pointer_cast<const Aggregate>(RemoveLiteralFromGroupExpressions().apply(original));
    check(result->grouping_expressions() == Expression::Children{a} && result->aggregate_expressions() == original->aggregate_expressions() &&
        same_output(result, original) && result->child() == input && result->hint() == hint, "foldable grouping keys removed without disturbing aggregate contracts");
    auto all_literals = std::make_shared<Aggregate>(Expression::Children{literal(7), std::make_shared<Literal>(d::Value("x"))}, Aggregate::AggregateList{output}, input, hint);
    auto zero = std::dynamic_pointer_cast<const Aggregate>(RemoveLiteralFromGroupExpressions().apply(all_literals));
    auto group = std::dynamic_pointer_cast<const Literal>(zero->grouping_expressions().at(0));
    check(zero->grouping_expressions().size() == 1 && group && group->data_type() == d::LogicalType::INTEGER && group->value().GetValue<int32_t>() == 0,
        "all-foldable grouping retains source INTEGER zero key for empty-input semantics");
    auto global = std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{output}, input);
    check(RemoveLiteralFromGroupExpressions().apply(global) == global, "global aggregate remains global");
    auto volatile_key = std::make_shared<VolatileFixture>(a);
    auto repetitions = std::make_shared<Aggregate>(Expression::Children{a, a->with_name("same_id"), volatile_key, volatile_key}, Aggregate::AggregateList{output}, input, hint);
    auto unique = std::dynamic_pointer_cast<const Aggregate>(RemoveRepetitionFromGroupExpressions().apply(repetitions));
    check(unique->grouping_expressions() == Expression::Children{a, volatile_key, volatile_key} && unique->hint() == hint && same_output(unique, repetitions),
        "semantic deterministic repetition removed while nondeterministic occurrences remain distinct");
    auto combined = std::make_shared<Aggregate>(Expression::Children{a, literal(7), a->with_name("same_id"), volatile_key, volatile_key}, Aggregate::AggregateList{output}, input, hint);
    auto optimized = std::dynamic_pointer_cast<const Aggregate>(AggregateBatch().execute(combined));
    check(optimized->grouping_expressions() == Expression::Children{a, volatile_key, volatile_key}, "source Aggregate fixed-point batch composes literal and repetition cleanup");
    auto aliased_literal = std::make_shared<Alias>(literal(1), "constant");
    auto projected = std::make_shared<Project>(Project::ProjectList{a, b, aliased_literal}, input);
    auto alias_groups = std::make_shared<Aggregate>(Expression::Children{a, aliased_literal->to_attribute()}, Aggregate::AggregateList{output}, projected);
    auto propagated = FoldablePropagation().apply(alias_groups);
    auto alias_result = std::dynamic_pointer_cast<const Aggregate>(AggregateBatch().execute(propagated));
    check(alias_result->grouping_expressions() == Expression::Children{a}, "source aliased-literal scenario consumes real FoldablePropagation before grouping cleanup");
    auto scalar = std::make_shared<ScalarSubquery>(all_literals);
    auto host = std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(scalar, "held")}, std::make_shared<OneRowRelation>());
    check(RemoveLiteralFromGroupExpressions().apply(host) == host && RemoveRepetitionFromGroupExpressions().apply(host) == host,
        "group cleanup ordinary traversal does not enter held subquery plans");
    rejects([&] { EliminateDistinct().apply({}); }, "null DISTINCT rule input rejected");
    rejects([&] { RemoveLiteralFromGroupExpressions().apply({}); }, "null literal cleanup input rejected");
    rejects([&] { RemoveRepetitionFromGroupExpressions().apply({}); }, "null repetition cleanup input rejected");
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
int main() {
    try {
        d::DuckDB database(nullptr); d::Connection connection(database);
        distinct_native_facts(connection); distinct_child_keys(connection); grouping_cleanup(connection); empty_input_oracle(connection);
        std::cout << "Aggregate cleanup contracts passed with fixed native semantic facts\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
