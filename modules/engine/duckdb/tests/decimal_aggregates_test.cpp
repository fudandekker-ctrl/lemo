#include "gtest_runner.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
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
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/decimal_aggregates.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_decimal_aggregates.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c = lemo::catalyst; namespace e = lemo::execution; namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
auto execute_grouped(d::Connection &con,const e::PlanningBorrow<const c::Aggregate> &plan,const std::string &input_sql) {
    const auto extracted=c::PhysicalAggregation::unapply(plan);
    d::unique_ptr<d::LogicalOperator> input;
    auto statements=con.ExtractStatements(input_sql);
    con.context->RunFunctionInTransaction([&]{ d::Planner planner(*con.context); planner.CreatePlan(std::move(statements.at(0))); input=std::move(planner.plan); });
    const auto bindings=input->GetColumnBindings();
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(plan->child()->output()));
    const auto columns=[&](d::unique_ptr<d::Expression> expression,const auto &layout) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){
            node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),layout.at(ref.Index()));
        }); return expression;
    };
    d::vector<d::unique_ptr<d::Expression>> calls;
    c::LogicalPlan::Attributes output_attributes;
    for(const auto &group:extracted->grouping_expressions) output_attributes.push_back(group->to_attribute());
    for(const auto &aggregate:extracted->aggregate_expressions) {
        auto function=planning_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        check(bool(function),"group fixture requires real native aggregate definitions");
        d::unique_ptr<d::Expression> call=lemo::restore_native_aggregate_function(con,*function);
        call->Cast<d::BoundAggregateExpression>().GetAggregateTypeMutable() =
            aggregate->is_distinct() ? d::AggregateType::DISTINCT : d::AggregateType::NON_DISTINCT;
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(call,[&](auto &ref,auto &node){
            node=compiler.compile(function->children()[ref.Index()]);
        });
        if (aggregate->filter()) call->Cast<d::BoundAggregateExpression>().GetFilterMutable()=compiler.compile(*aggregate->filter());
        calls.push_back(columns(std::move(call),bindings)); output_attributes.push_back(aggregate->result_attribute());
    }
    auto grouped=d::make_uniq<d::LogicalAggregate>(d::TableIndex(210),d::TableIndex(211),std::move(calls));
    for(const auto &group:extracted->grouping_expressions) grouped->groups.push_back(columns(compiler.compile(group),bindings));
    grouped->children.push_back(std::move(input)); const auto result_bindings=grouped->GetColumnBindings();
    lemo::CatalystExpressionCompiler results(con,c::AttributeSeq(output_attributes));
    d::vector<d::unique_ptr<d::Expression>> projections;
    for(const auto &output:extracted->result_expressions) projections.push_back(columns(results.compile(output),result_bindings));
    auto root=d::make_uniq<d::LogicalProjection>(d::TableIndex(212),std::move(projections)); root->children.push_back(std::move(grouped));
    root->ResolveOperatorTypes(); auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete();
    if(result->HasError()) result->ThrowError(); return result;
}

void same_rows(d::QueryResult &left, d::QueryResult &right) {
    check(left.GetTypes() == right.GetTypes() && left.RowCount() == right.RowCount(), "decimal SUM type/cardinality changed");
    std::vector<bool> used(right.RowCount(), false);
    for (d::idx_t row = 0; row < left.RowCount(); ++row) {
        bool matched = false;
        for (d::idx_t other = 0; other < right.RowCount() && !matched; ++other) {
            if (used[other]) continue;
            bool equal = true;
            for (d::idx_t col = 0; col < left.ColumnCount(); ++col)
                equal &= d::Value::NotDistinctFrom(left.Collection().GetValue(col, row), right.Collection().GetValue(col, other));
            if (equal) { used[other] = true; matched = true; }
        }
        check(matched, "decimal SUM complete row bag changed");
    }
}
void ordinary_sums() {
    d::DuckDB database(nullptr);
    const auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *owner.get();
    const auto backend = planning_node<lemo::NativeDecimalAggregateBackend>(owner);
    const auto rule = planning_node<c::DecimalAggregates>(backend);
    for (int precision : {2, 4, 5, 8}) for (int scale : {0, 1, precision}) for (bool grouped : {false, true}) {
        const auto type = d::LogicalType::DECIMAL(precision, scale);
        const auto group = planning_node<c::AttributeReference>("g", d::LogicalType::INTEGER, false);
        const auto amount = planning_node<c::AttributeReference>("v", type, true);
        const auto leaf = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{group, amount});
        const auto sum = lemo::bind_native_sum(connection, amount);
        check(lemo::native_decimal_sum_qualified(connection, *sum), "fixed decimal SUM kernel was not qualified");
        const auto call = sum->to_aggregate_expression();
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList results;
        if (grouped) { groups.push_back(group); results.push_back(group); }
        results.push_back(planning_node<c::Alias>(call, "total"));
        const auto original = planning_node<c::Aggregate>(groups, results, leaf);
        check(planning_node<c::DecimalAggregates>()->apply(original)->fast_equals(*original),
            "without a native backend decimal SUM must remain a legal original plan");
        const auto optimized = planning_cast<const c::Aggregate>(rule->apply(original));
        if (!(optimized && !optimized->fast_equals(*original) && optimized->same_output(*original)))
            throw std::runtime_error("ordinary decimal SUM must rewrite with its original output contract: " +
                type.ToString() + " grouped=" + std::to_string(grouped) +
                " output=" + call->data_type().ToString() + " nullable=" + std::to_string(call->nullable()) +
                " resolved=" + std::to_string(call->resolved()) +
                " provider=" + std::to_string(unsigned(backend->qualify(*call, false))) +
                " sum_pattern=" + std::to_string(original->tree_pattern_bits().contains_pattern(c::TreePattern::SUM)) +
                " unchanged=" + std::to_string(optimized && optimized->fast_equals(*original)) +
                " same_output=" + std::to_string(optimized && optimized->same_output(*original)));
        const auto output = planning_cast<const c::Alias>(optimized->aggregate_expressions().back())->child();
        const auto decimal = planning_cast<const c::MakeDecimal>(output);
        check(decimal && decimal->precision() == 38 && decimal->scale() == scale && !decimal->null_on_overflow(),
            "native decimal SUM must retain checked Decimal(38, scale) finalization");
        const auto reduced = planning_cast<const c::AggregateExpression>(decimal->child());
        const auto reduced_function = planning_cast<const c::NativeAggregateFunction>(reduced->aggregate_function());
        auto bound = lemo::restore_native_aggregate_function(connection, *reduced_function);
        const auto physical = precision <= 4 ? d::LogicalType::SMALLINT : d::LogicalType::INTEGER;
        check(bound->GetChildren()[0]->GetReturnType() == physical,
            "reduced SUM must keep the original Decimal physical input width");
        // Confirm restoration also handles the exported state, whose computation
        // identity contains the derived cast rather than a generic SUM(BIGINT).
        (void)lemo::restore_native_aggregate_function(connection, *reduced_function, true);
        const auto identity = lemo::native_aggregate_definition_identity(connection, *reduced_function);
        check(!identity.empty(), "reduced SUM requires a native state definition identity");
        const auto literal = [&](int value) {
            return (precision <= 4 ? d::Value::DECIMAL(int16_t(value), precision, scale) :
                d::Value::DECIMAL(int32_t(value), precision, scale)).ToSQLString();
        };
        int maximum = 1;
        for (int digit = 0; digit < precision; ++digit) maximum *= 10;
        --maximum;
        const auto seed = "SELECT g, CAST(v AS " + type.ToString() + ") AS v FROM (VALUES (1," + literal(maximum) + "),(1," +
            literal(-maximum) + "),(1," + literal(-2) + "),(1,NULL),(2," + literal(-3) + "),(2," + literal(3) + ")) t(g,v)";
        for (int shape : {0, 1, 2}) {
            const auto input = shape == 0 ? seed : shape == 1 ? seed + " WHERE false" :
                "SELECT g, NULL::" + type.ToString() + " AS v FROM (" + seed + ") t";
            const auto oracle_sql = "SELECT " + std::string(grouped ? "g, " : "") + "SUM(v) FROM (" + input + ") t" +
                (grouped ? " GROUP BY g" : "");
            auto oracle = connection.Query(oracle_sql); oracle->Complete(); if (oracle->HasError()) oracle->ThrowError();
            auto before = execute_grouped(connection, original, input), after = execute_grouped(connection, optimized, input);
            same_rows(*before, *oracle); same_rows(*after, *oracle);
        }
        // Native aggregate errors are independent of frontend ANSI mode.
        const auto conf = lemo::sql::internal::SQLConf::get();
        const auto prior = conf->ansi_enabled();
        const auto other_conf = conf->copy({{"spark.sql.ansi.enabled", prior ? "false" : "true"}});
        lemo::sql::internal::SQLConf::with_existing_conf(other_conf, [&] {
            check(lemo::sql::internal::SQLConf::get()->ansi_enabled() != prior, "alternate ANSI configuration is active");
            const auto other_mode = planning_cast<const c::Aggregate>(rule->apply(original));
            const auto other_decimal = planning_cast<const c::MakeDecimal>(planning_cast<const c::Alias>(other_mode->aggregate_expressions().back())->child());
            check(other_decimal && !other_decimal->null_on_overflow(), "frontend ANSI mode must not suppress native SUM overflow");
        });
        check(lemo::sql::internal::SQLConf::get() == conf && conf->ansi_enabled() == prior,
            "alternate ANSI configuration does not mutate or replace the caller configuration");
    }
    const auto wide = planning_node<c::AttributeReference>("wide", d::LogicalType::DECIMAL(9, 1), true);
    const auto wide_sum = lemo::bind_native_sum(connection, wide)->to_aggregate_expression();
    check(backend->qualify(*wide_sum, false) == c::DecimalAggregateKind::None, "precision outside the Spark rule bound must remain native");
    const auto small = planning_node<c::AttributeReference>("small", d::LogicalType::DECIMAL(2, 1), true);
    const auto sum = lemo::bind_native_sum(connection, small);
    check(backend->qualify(*sum->to_aggregate_expression(true), false) == c::DecimalAggregateKind::None, "DISTINCT is outside this increment");
    check(backend->qualify(*sum->to_aggregate_expression(), true) == c::DecimalAggregateKind::None, "Window is outside this increment");
    for (const auto mode : {c::AggregateMode::Partial, c::AggregateMode::PartialMerge, c::AggregateMode::Final}) {
        const auto partial = planning_node<c::AggregateExpression>(sum, mode, false);
        check(backend->qualify(*partial, false) == c::DecimalAggregateKind::None, "state phases must not change aggregate family");
    }
    const auto filter = planning_node<c::Literal>(d::Value::BOOLEAN(true));
    check(backend->qualify(*sum->to_aggregate_expression(false, filter), false) == c::DecimalAggregateKind::Sum, "Complete decimal SUM must qualify a Boolean FILTER");
    const auto invalid_filter = planning_node<c::Literal>(d::Value::INTEGER(1));
    check(backend->qualify(*sum->to_aggregate_expression(false, invalid_filter), false) == c::DecimalAggregateKind::None,
        "a non-Boolean FILTER must not receive an optimization qualification");
    const auto spec = planning_node<c::WindowSpecDefinition>(c::Expression::Children{}, c::SortOrder::Ordering{},
        planning_node<c::SpecifiedWindowFrame>(c::RowFrame, planning_node<c::UnboundedPreceding>(), planning_node<c::UnboundedFollowing>()));
    const auto window = planning_node<c::WindowExpression>(sum->to_aggregate_expression(), spec);
    const auto leaf = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{small});
    const auto plan = planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(window, "total")}, leaf);
    check(rule->apply(plan)->fast_equals(*plan), "Window boundary must prevent an ordinary SUM rewrite inside the window function");
    // Same signed boundary as the pinned DecimalSumOperation::Finalize test.
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    for (const auto &number : {std::string("99999999999999999999999999999999999999"),
            std::string("-99999999999999999999999999999999999999")}) {
        const auto value = d::Value(number).DefaultCastAs(d::LogicalType::HUGEINT);
        const auto input = planning_node<c::Literal>(value);
        const auto expression = lemo::bind_native_make_decimal(connection, planning_node<c::MakeDecimal>(input, 38, 2, false));
        const auto result = compiler.evaluate_constant(expression);
        check(result.type() == d::LogicalType::DECIMAL(38, 2) &&
            result.GetValueUnsafe<d::hugeint_t>() == value.GetValue<d::hugeint_t>(),
            "native decimal SUM finalization must preserve the largest in-range raw integers");
    }
    for (const auto &number : {std::string("100000000000000000000000000000000000000"),
            std::string("-100000000000000000000000000000000000000")}) {
        const auto input = planning_node<c::Literal>(d::Value(number).DefaultCastAs(d::LogicalType::HUGEINT));
        const auto expression = lemo::bind_native_make_decimal(connection, planning_node<c::MakeDecimal>(input, 38, 2, false));
        bool overflow = false;
        try { (void)compiler.evaluate_constant(expression); }
        catch (const std::exception &error) { overflow = d::ErrorData(error).Type() == d::ExceptionType::OUT_OF_RANGE; }
        check(overflow, "native decimal SUM finalization must preserve OUT_OF_RANGE at both signed boundaries");
    }
}
void filtered_sums() {
    d::DuckDB database(nullptr);
    const auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *owner.get();
    const auto backend = planning_node<lemo::NativeDecimalAggregateBackend>(owner);
    const auto rule = planning_node<c::DecimalAggregates>(backend);
    for (int precision : {4, 8}) for (int scale : {0, precision}) for (bool grouped : {false, true}) {
        const auto type = d::LogicalType::DECIMAL(precision, scale);
        const auto group = planning_node<c::AttributeReference>("g", d::LogicalType::INTEGER, false);
        const auto amount = planning_node<c::AttributeReference>("v", type, true);
        const auto keep = planning_node<c::AttributeReference>("keep", d::LogicalType::BOOLEAN, true);
        const auto leaf = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{group, amount, keep});
        const auto sum = lemo::bind_native_sum(connection, amount);
        const auto present = planning_node<c::IsNotNull>(amount);
        const std::vector<std::pair<c::Expression::Ptr, std::string>> predicates{
            {planning_node<c::Literal>(d::Value::BOOLEAN(true)), "true"},
            {planning_node<c::Literal>(d::Value::BOOLEAN(false)), "false"},
            {planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN)), "NULL::BOOLEAN"},
            {keep, "keep"}, {present, "v IS NOT NULL"},
            {planning_node<c::And>(keep, present), "keep AND v IS NOT NULL"}};
        const auto literal = [&](int value) {
            return (precision <= 4 ? d::Value::DECIMAL(int16_t(value), precision, scale) :
                d::Value::DECIMAL(int32_t(value), precision, scale)).ToSQLString();
        };
        const auto seed = "SELECT g, CAST(v AS " + type.ToString() + ") AS v, keep FROM (VALUES (1," + literal(3) +
            ",true),(1," + literal(7) + ",false),(1,NULL,true),(1," + literal(-2) + ",true),(1," + literal(19) +
            ",NULL),(2," + literal(9) + ",false),(2,NULL,true),(3," + literal(1) + ",NULL),(3," + literal(2) + ",false)) t(g,v,keep)";
        for (const auto &predicate : predicates) {
            const auto call = sum->to_aggregate_expression(false, predicate.first);
            check(backend->qualify(*call, false) == c::DecimalAggregateKind::Sum, "eligible filtered SUM must qualify");
            c::LogicalPlan::Expressions groups;
            c::Aggregate::AggregateList results;
            if (grouped) { groups.push_back(group); results.push_back(group); }
            results.push_back(planning_node<c::Alias>(call, "total"));
            const auto original = planning_node<c::Aggregate>(groups, results, leaf);
            const auto optimized = planning_cast<const c::Aggregate>(rule->apply(original));
            check(optimized && !optimized->fast_equals(*original) && optimized->same_output(*original),
                "filtered decimal SUM must rewrite with the complete original output contract");
            const auto decimal = planning_cast<const c::MakeDecimal>(planning_cast<const c::Alias>(optimized->aggregate_expressions().back())->child());
            const auto reduced = decimal ? planning_cast<const c::AggregateExpression>(decimal->child()) : c::PlanningBorrow<const c::AggregateExpression>{};
            check(reduced && !decimal->null_on_overflow() && reduced->filter() == call->filter() &&
                reduced->result_id() == call->result_id() && reduced->mode() == call->mode() && !reduced->is_distinct(),
                "filtered SUM must retain its exact predicate, result id, mode and checked finalization");
            check(planning_node<c::DecimalAggregates>()->apply(original)->fast_equals(*original),
                "filtered SUM without a backend must preserve the legal original aggregate");
            // Spark copies FILTER unchanged. The fixed DuckDB FILTER selects
            // only true rows; NULL/false select none, and groups still exist.
            // SQL with the complete original DECIMAL SUM is an independent oracle.
            for (int shape : {0, 1, 2}) {
                const auto input = shape == 0 ? seed : shape == 1 ? seed + " WHERE false" :
                    "SELECT g, NULL::" + type.ToString() + " AS v, keep FROM (" + seed + ") t";
                const auto oracle_sql = "SELECT " + std::string(grouped ? "g, " : "") + "SUM(v) FILTER (WHERE " +
                    predicate.second + ") FROM (" + input + ") t" + (grouped ? " GROUP BY g" : "");
                auto oracle = connection.Query(oracle_sql); oracle->Complete(); oracle->ThrowIfError();
                auto before = execute_grouped(connection, original, input);
                auto after = execute_grouped(connection, optimized, input);
                same_rows(*before, *oracle); same_rows(*after, *oracle);
            }
            check(backend->qualify(*call, true) == c::DecimalAggregateKind::None, "filtered windows remain outside the qualification");
            check(backend->qualify(*sum->to_aggregate_expression(true, predicate.first), false) == c::DecimalAggregateKind::None,
                "a FILTER must not enable DISTINCT");
            for (const auto mode : {c::AggregateMode::Partial, c::AggregateMode::PartialMerge, c::AggregateMode::Final}) {
                const auto phase = planning_node<c::AggregateExpression>(sum, mode, false, predicate.first);
                check(backend->qualify(*phase, false) == c::DecimalAggregateKind::None,
                    "a FILTER must not enable rewrites in state phases");
            }
        }
    }
}
void filtered_failures() {
    d::DuckDB database(nullptr);
    const auto owner = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *owner.get();
    const auto backend = planning_node<lemo::NativeDecimalAggregateBackend>(owner);
    const auto rule = planning_node<c::DecimalAggregates>(backend);
    for (int precision : {4, 8}) for (bool grouped : {false, true}) {
        const auto type = d::LogicalType::DECIMAL(precision, 1);
        const auto group = planning_node<c::AttributeReference>("g", d::LogicalType::INTEGER, false);
        const auto amount = planning_node<c::AttributeReference>("v", type, true);
        const auto text = planning_node<c::AttributeReference>("predicate_text", d::LogicalType::VARCHAR, false);
        const auto leaf = planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{group, amount, text});
        const auto predicate = lemo::CatalystExpressionCompiler(connection, c::AttributeSeq(leaf->output())).bind_cast(
            planning_node<c::Cast>(text, d::LogicalType::BOOLEAN));
        const auto call = lemo::bind_native_sum(connection, amount)->to_aggregate_expression(false, predicate);
        c::LogicalPlan::Expressions groups;
        c::Aggregate::AggregateList results;
        if (grouped) { groups.push_back(group); results.push_back(group); }
        results.push_back(planning_node<c::Alias>(call, "total"));
        const auto original = planning_node<c::Aggregate>(groups, results, leaf);
        const auto optimized = planning_cast<const c::Aggregate>(rule->apply(original));
        check(optimized && !optimized->fast_equals(*original), "fallible Boolean FILTER must retain the qualified rewrite");
        const auto input = "SELECT 1::INTEGER AS g, 1::" + type.ToString() + " AS v, 'bad'::VARCHAR AS predicate_text";
        // DuckDB's strict VARCHAR -> BOOLEAN cast must retain its conversion
        // failure in FILTER. This tests the original SQL independently too.
        const auto conversion_error = [&](const auto &query) {
            bool observed = false;
            try {
                auto result = query(); result->Complete();
                observed = result->HasError() && result->GetErrorType() == d::ExceptionType::CONVERSION;
            } catch (const std::exception &error) { observed = d::ErrorData(error).Type() == d::ExceptionType::CONVERSION; }
            check(observed, "decimal SUM optimization must preserve the original FILTER conversion error");
        };
        conversion_error([&] { return connection.Query("SELECT " + std::string(grouped ? "g, " : "") +
            "SUM(v) FILTER (WHERE CAST(predicate_text AS BOOLEAN)) FROM (" + input + ") t" + (grouped ? " GROUP BY g" : "")); });
        conversion_error([&] { return execute_grouped(connection, original, input); });
        conversion_error([&] { return execute_grouped(connection, optimized, input); });
    }
}
} // namespace

TEST(CatalystDecimalAggregates, OrdinarySums) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        ordinary_sums();
    });
}

TEST(CatalystDecimalAggregates, FilteredSums) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        filtered_sums();
    });
}

TEST(CatalystDecimalAggregates, FilteredFailures) {
    e::PlanningHeapHost heap;
    heap.invoke([](e::PlanningOwnerAccess &) {
        filtered_failures();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
