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
#include "lemo/catalyst/optimizer/rewrite_non_correlated_exists.hpp"
#include "lemo/catalyst/optimizer/pull_out_grouping_expressions.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/expr_utils.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto integer(int value) { return make<Literal>(duckdb::Value::INTEGER(value)); }
auto alias(Expression::Ptr e, std::string name = "result") { return make<Alias>(std::move(e), std::move(name)); }
auto attr(std::string name = "a") { return make<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER); }
auto row() { return make<OneRowRelation>(); }
auto host(Expression::Ptr e) { return make<Project>(Project::ProjectList{alias(std::move(e))}, row()); }
Expression::Ptr selected(const Plan &p) {
    auto project = planning_cast<const Project>(p); check(bool(project), "outer Project");
    auto named = planning_cast<const Alias>(project->project_list()[0]); check(bool(named), "outer alias");return named->child();
}
void exists_structure(duckdb::Connection &connection) {
    auto rewrite=make<RewriteNonCorrelatedExists>();
    auto a = attr(); auto input = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto hint = std::make_shared<HintInfo>();
    const auto id = ExprId::new_expr_id();
    auto exists = make<Exists>(input, Expression::Children{}, id, Expression::Children{}, hint);
    const HintInfo original_hint=*hint;
    check(exists->hint() && exists->hint()!=hint && *exists->hint()==original_hint,"subquery owns a complete independent native hint payload");
    hint->strategy=BROADCAST;
    check(*exists->hint()==original_hint,"caller hint mutation cannot change the original subquery");
    auto query = host(exists); query->set_analyzed();
    auto output = rewrite->apply(query);
    auto predicate = planning_cast<const IsNotNull>(selected(output));
    check(bool(predicate), "analyzed plan still receives ordinary optimizer rewrite");
    auto scalar = planning_cast<const ScalarSubquery>(predicate->child());
    check(scalar && scalar->expr_id() == id && scalar->hint() == exists->hint() && scalar->hint() != hint && *scalar->hint() == original_hint && scalar->children().empty() &&
        !scalar->may_have_count_bug() && !scalar->need_single_join(), "source scalar constructor keeps only explicit ExprId/hint and uses other defaults");
    auto global = planning_cast<const GlobalLimit>(scalar->plan());
    check(bool(global), "EXISTS uses global limit");
    auto local = planning_cast<const LocalLimit>(global->child());
    check(local && global->limit_expr()->fast_equals(*integer(1)) && local->limit_expr()->fast_equals(*integer(1)), "source Limit composes both local and global limit one");
    auto projected = planning_cast<const Project>(local->child());
    check(projected && projected->child() == input && projected->project_list().size() == 1, "fresh one-column projection retains original input plan");
    auto column = planning_cast<const Alias>(projected->project_list()[0]);
    check(column && column->name() == "col" && column->child()->fast_equals(*integer(1)) &&
        !predicate->nullable() && predicate->data_type() == duckdb::LogicalType::BOOLEAN, "projection value and non-null Boolean predicate");
    check(rewrite->apply(output) == output, "EXISTS rewrite is idempotent");
    auto correlated = host(make<Exists>(input, Expression::Children{a}));
    check(rewrite->apply(correlated) == correlated, "outer attributes prevent rewrite");
    auto joined = host(make<Exists>(input, Expression::Children{}, ExprId::new_expr_id(), Expression::Children{Literal::true_literal()}));
    check(rewrite->apply(joined) == joined, "joinCond-only children prevent rewrite despite empty outer attrs");
    auto negative = selected(rewrite->apply(host(make<Not>(exists))));
    check(planning_cast<const Not>(negative) && planning_cast<const IsNotNull>(negative->children()[0]), "NOT EXISTS retains outer negation");
    auto nested = host(make<Exists>(host(exists)));
    auto outer_scalar = planning_cast<const ScalarSubquery>(planning_cast<const IsNotNull>(selected(rewrite->apply(nested)))->child());
    auto outer_limit = planning_cast<const GlobalLimit>(outer_scalar->plan());
    auto outer_local = planning_cast<const LocalLimit>(outer_limit->child());
    auto outer_projection = planning_cast<const Project>(outer_local->child());
    check(planning_cast<const Exists>(selected(outer_projection->child())) != nullptr, "ordinary expression traversal does not implicitly enter held subquery plans");
    // Independent DuckDB semantic oracle, not execution of the new C++ LP.
    for (const std::string input_sql : {"SELECT 1 AS a WHERE FALSE", "VALUES (1)", "VALUES (1),(2),(3)"}) {
        const auto sql = "SELECT EXISTS(SELECT * FROM (" + input_sql + ") source), "
            "(SELECT 1 FROM (" + input_sql + ") source LIMIT 1) IS NOT NULL";
        auto result = connection.Query(sql);
        check(!result->HasError(), "native EXISTS rewrite oracle binds and executes");
        auto chunk = result->Fetch();
        check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0) == chunk->GetValue(1, 0),
            "empty/single/multiple row native EXISTS rewrite oracle");
    }
}
class AggregateHintFixture final : public AggregateHint {
    struct GCArgs { PlanningFields<> fields; }; friend struct NodeFactory<AggregateHintFixture>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {PlanningFields<>(std::tuple<>{})}; }
public:
    AggregateHintFixture(PlanningOwnerAccess &access,GCArgs &&args) noexcept : AggregateHint(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { AggregateHint::Trace(v);fields_.Trace(v); }
private: PlanningFields<> fields_;
};
void grouping_structure(const lemo::NativePlanningConnection &lease) {
    auto &connection=*lease.get();
    auto pull=make<PullOutGroupingExpressions>();
    auto a = attr(), b = attr("b");
    auto input = make<LocalRelation>(LogicalPlan::Attributes{a, b});
    auto key = make<IsNull>(a), duplicate = make<IsNull>(a);
    auto other = make<IsNull>(b);
    auto maximum = lemo::bind_native_max(connection, key)->to_aggregate_expression();
    auto first = alias(make<Not>(duplicate), "not_null"), second = alias(maximum, "maximum");
    auto hint = make<AggregateHintFixture>();
    auto aggregate = make<Aggregate>(Expression::Children{key, duplicate, other, integer(7)},
        Aggregate::AggregateList{first, second}, input, hint);
    check(aggregate->resolved(), "native aggregate descriptor resolves grouping fixture");
    auto result = planning_cast<const Aggregate>(pull->apply(aggregate));
    check(result && result->resolved() && !result->hint(), "source rebuild uses Aggregate default hint");
    auto projected = planning_cast<const Project>(result->child());
    check(projected && projected->child() == input && projected->project_list().size() == 4, "retain every original child output, append two ordered canonical aliases");
    auto key_alias = planning_cast<const Alias>(projected->project_list()[2]);
    auto other_alias = planning_cast<const Alias>(projected->project_list()[3]);
    check(key_alias && other_alias && key_alias->name() == "_groupingexpression" && key_alias->child() == key && other_alias->child() == other,
        "canonical duplicates reuse first expression and first-occurrence order");
    auto key_attr = planning_cast<const Attribute>(result->grouping_expressions().at(0));
    check(key_attr && result->grouping_expressions().at(1)->fast_equals(*key_attr) && result->grouping_expressions().at(3)->fast_equals(*integer(7)), "duplicate grouping positions share alias, foldable key remains");
    auto output = planning_cast<const Alias>(result->aggregate_expressions().at(0));
    auto not_expr = planning_cast<const Not>(output->child());
    check(output->expr_id() == first->expr_id() && not_expr && not_expr->child()->fast_equals(*key_attr), "replace complete canonical expression recursively without changing output identity");
    check(planning_cast<const Alias>(result->aggregate_expressions().at(1))->child() == maximum &&
        maximum->aggregate_function()->children()[0] == key, "AggregateExpression is a recursion barrier including its original arguments");
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq({a, b}));
    using Captures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,AttributePtr,AttributePtr>;
    auto grouping_check=closure<ExprUtils::GroupingTypeCheck>(Captures{qualify_native(lease),a,b},
        [](PlanningOwnerAccess &,const Captures &captures,const duckdb::LogicalType &type) {
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(captures).get().get(),AttributeSeq({std::get<1>(captures),std::get<2>(captures)}));
            return compiler.check_grouping_type(type);
        });
    ExprUtils::assert_valid_aggregation(*result,grouping_check);
    auto propagated = make<NullPropagation>()->apply(result);
    auto simplified = make<BooleanSimplification>()->apply(propagated);
    check(simplified->resolved() && planning_cast<const Aggregate>(simplified), "SPARK-34581-shaped output remains resolved after actual null and Boolean simplification");
    check(pull->apply(result) == result && aggregate->hint() == hint && aggregate->child() == input, "extraction is idempotent and does not mutate original snapshots");
    auto leaf_only = make<Aggregate>(Expression::Children{a, integer(1)}, Aggregate::AggregateList{a}, input);
    check(pull->apply(leaf_only) == leaf_only, "leaf/foldable grouping needs no projection");
    auto pending = make<Aggregate>(Expression::Children{key}, Aggregate::AggregateList{UnresolvedAttribute::quoted("missing")}, input);
    check(pull->apply(pending) == pending, "unresolved Aggregate waits unchanged");
    // Native evaluation of extracted projection and rewritten selection, separate
    // from unavailable whole-Aggregate Task lowering.
    auto native_key = compiler.compile(key_alias->child());
    duckdb::DataChunk input_chunk; input_chunk.Initialize(*connection.context, {duckdb::LogicalType::INTEGER, duckdb::LogicalType::INTEGER});
    input_chunk.data[0].Append(duckdb::Value(duckdb::LogicalType::INTEGER));
    input_chunk.data[0].Append(duckdb::Value::INTEGER(4));
    input_chunk.data[1].Append(duckdb::Value::INTEGER(8));
    input_chunk.data[1].Append(duckdb::Value::INTEGER(9));
    input_chunk.CheckCardinality(2);
    duckdb::Vector grouped(duckdb::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] { duckdb::ExpressionExecutor executor(*connection.context, *native_key); executor.ExecuteExpression(input_chunk, grouped); });
    lemo::CatalystExpressionCompiler output_compiler(connection, AttributeSeq({key_attr}));
    check(grouped.size() == 2 && grouped.GetValue(0).GetValue<bool>() && !grouped.GetValue(1).GetValue<bool>(), "DuckDB computes extracted NULL-test key");
    auto native_output = output_compiler.compile(output->child());
    duckdb::DataChunk group_chunk; group_chunk.Initialize(*connection.context, {duckdb::LogicalType::BOOLEAN}); group_chunk.data[0].Append(grouped.GetValue(0));
    group_chunk.data[0].Append(grouped.GetValue(1)); group_chunk.CheckCardinality(2);
    duckdb::Vector selected_values(duckdb::LogicalType::BOOLEAN);
    connection.context->RunFunctionInTransaction([&] { duckdb::ExpressionExecutor executor(*connection.context, *native_output); executor.ExecuteExpression(group_chunk, selected_values); });
    check(selected_values.size() == 2 && !selected_values.GetValue(0).GetValue<bool>() && selected_values.GetValue(1).GetValue<bool>(), "DuckDB computes original NULL and non-NULL projection/selection values");

}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB database(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        scenario(lease);
    });
}
} // namespace

TEST(FinishAnalysisRules, ExistsStructure) {
    with_fixture([](auto &lease) { exists_structure(*lease.get()); });
}

TEST(FinishAnalysisRules, GroupingStructure) {
    with_fixture([](auto &lease) { grouping_structure(lease); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
