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
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
template<class Range> Expression::Children snapshot(const Range &range) { return {range.begin(), range.end()}; }
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *message) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("expected failure: ") + message);
}
void conditional_contracts() {
    auto null = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto value = planning_node<Literal>(duckdb::Value::INTEGER(42));
    auto input = planning_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto node = planning_node<Coalesce>(Expression::Children{null, value, input});
    const ConditionalExpression &conditional = *node;
    check(conditional.always_evaluated_inputs() == Expression::Children{null}, "only first input is guaranteed to execute");
    check(conditional.branch_groups() == std::vector<Expression::Children>{snapshot(node->children())}, "multi-input branch group retains ordered children");
    check(!node->nullable() && !node->foldable() && node->resolved(), "nonnull possible branch and all-children foldability rule");
    check(node->data_type() == duckdb::LogicalType::INTEGER && !node->null_intolerant(), "already-coerced result type and null tolerance");
    check(node->tree_pattern_bits().contains_pattern(TreePattern::COALESCE), "source coalesce pattern");
    auto first_nonnull = planning_node<Coalesce>(Expression::Children{value, input});
    check(!first_nonnull->foldable(), "final foldability does not skip an unreachable non-foldable child");
    auto replaced = planning_cast<const Coalesce>(conditional.with_new_always_evaluated_inputs({input}));
    check(replaced && snapshot(replaced->children()) == Expression::Children{input, value, input}, "only always-evaluated prefix replaced");
    auto singleton = planning_node<Coalesce>(Expression::Children{null});
    check(singleton->branch_groups().empty() && singleton->always_evaluated_inputs() == Expression::Children{null}, "single child is not duplicated as a branch group");
    check(singleton->nullable() && singleton->foldable(), "single typed NULL metadata");
    auto all_nullable = planning_node<Coalesce>(Expression::Children{null, input});
    check(all_nullable->nullable(), "all nullable inputs may produce NULL");
    auto empty = planning_node<Coalesce>(Expression::Children{});
    check(empty->nullable() && empty->foldable(), "empty-node forall metadata follows source before validation");
    rejects([&] { empty->check_input_data_types(); }, "WRONG_NUM_ARGS");
    rejects([&] { empty->data_type(); }, "NO_INPUTS");
    auto mismatch = planning_node<Coalesce>(Expression::Children{value, Literal::true_literal()});
    auto error = mismatch->check_input_data_types();
    check(error.kind == TypeCheckResult::Kind::DataTypeMismatch && error.message == "DATA_DIFF_TYPES" && !mismatch->resolved(), "mixed types await native coercion rather than guessing a C++ common type");
    rejects([&] { mismatch->data_type(); }, "MISMATCHED_TYPES");
    auto clone = node->clone();
    check(clone != node && clone->fast_equals(*node) && clone->data_type() == node->data_type(), "copy rebuilds lazy metadata with the same tree contract");
    check(!node->fast_equals(*planning_node<Coalesce>(Expression::Children{value, null, input})), "child order is semantic");
}
void if_case_contracts() {
    auto t = Literal::true_literal();
    auto f = Literal::false_literal();
    auto one = planning_node<Literal>(duckdb::Value::INTEGER(1));
    auto two = planning_node<Literal>(duckdb::Value::INTEGER(2));
    auto null = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    auto condition = planning_node<AttributeReference>("condition", duckdb::LogicalType::BOOLEAN);
    auto value = planning_node<AttributeReference>("value", duckdb::LogicalType::INTEGER);
    auto conditional = planning_node<If>(condition, one, two);
    check(snapshot(conditional->children()) == Expression::Children{condition, one, two} && conditional->first() == condition,
        "If preserves source ternary ordering and shape accessors");
    check(conditional->resolved() && conditional->data_type() == duckdb::LogicalType::INTEGER && !conditional->nullable() && !conditional->foldable(),
        "If merges value types only; condition nullable does not affect result nullable");
    check(conditional->always_evaluated_inputs() == Expression::Children{condition} &&
        conditional->branch_groups() == std::vector<Expression::Children>{{one, two}}, "If execution groups");
    check(planning_node<If>(t, one, null)->nullable(), "If nullable includes either value");
    check(!planning_node<If>(t, one, value)->foldable(), "If does not hide unreachable non-foldable child");
    auto replaced = planning_cast<const If>(conditional->with_new_always_evaluated_inputs({f, t}));
    check(replaced->predicate() == f && replaced->true_value() == one && replaced->false_value() == two,
        "If uses replacement head and preserves values");
    auto mapped = planning_cast<const If>(conditional->map_children([&](const auto &child) { return child == one ? two : child; }));
    check(mapped->true_value() == two && mapped->predicate() == condition, "composed TernaryLike maps Expression family");
    rejects([&] { conditional->with_new_children({t, one}); }, "Incorrect number");
    auto bad_if = planning_node<If>(one, t, two);
    check(bad_if->check_input_data_types().message == "UNEXPECTED_INPUT_TYPE" &&
        bad_if->check_input_data_types().parameters.at("paramIndex") == "first", "If checks condition before value mismatch");
    check(planning_node<If>(t, one, f)->check_input_data_types().message == "DATA_DIFF_TYPES", "If value mismatch");
    check(conditional->tree_pattern_bits().contains_pattern(TreePattern::IF), "If tree pattern");
    auto case_when = planning_node<CaseWhen>(CaseWhen::Branches{{condition, one}, {t, two}, {f, null}}, null);
    check(!case_when->nullable() && !case_when->foldable() && case_when->resolved(), "first TRUE excludes later nullable branches and ELSE");
    check(planning_node<CaseWhen>(CaseWhen::Branches{{condition, null}, {t, one}}, two)->nullable(), "nullable prefix before TRUE retained");
    check(planning_node<CaseWhen>(CaseWhen::Branches{{t, null}, {t, one}})->nullable(), "first TRUE stops nullable proof");
    check(planning_node<CaseWhen>(CaseWhen::Branches{{condition, one}})->nullable(), "missing ELSE may yield NULL");
    check(!planning_node<CaseWhen>(CaseWhen::Branches{{condition, one}}, two)->nullable(), "nonnull full values");
    check(case_when->always_evaluated_inputs() == Expression::Children{condition} && case_when->branch_groups() ==
        std::vector<Expression::Children>{{condition, t, f}, {one, two, null, null}}, "CaseWhen separates condition and value groups");
    auto singleton = planning_node<CaseWhen>(CaseWhen::Branches{{condition, one}});
    check(singleton->branch_groups() == std::vector<Expression::Children>{{}, {}}, "one condition/no ELSE produces two empty groups");
    auto case_replaced = planning_cast<const CaseWhen>(case_when->with_new_always_evaluated_inputs({f}));
    check(case_replaced->branches().at(0).first == f && case_replaced->else_value() == null && case_replaced->children().size() == 7,
        "CaseWhen replaces first condition preserving pair layout and ELSE");
    auto even = CaseWhen::create_from_parser({condition, one, t, two});
    auto odd = CaseWhen::create_from_parser({condition, one, null});
    check(even->branches().size() == 2 && !even->else_value() && odd->branches().size() == 1 && odd->else_value() == null,
        "source flat-input factory handles pair and optional ELSE");
    check(CaseWhen::create_from_parser({two})->data_type() == duckdb::LogicalType::INTEGER, "ELSE-only metadata");
    auto empty = planning_node<CaseWhen>(CaseWhen::Branches{});
    rejects([&] { empty->data_type(); }, "NO_INPUTS");
    auto bad_case = planning_node<CaseWhen>(CaseWhen::Branches{{one, t}}, two);
    check(bad_case->check_input_data_types().message == "DATA_DIFF_TYPES", "CaseWhen checks values before invalid condition");
    auto bad_condition = planning_node<CaseWhen>(CaseWhen::Branches{{t, one}, {one, two}}, null);
    check(bad_condition->check_input_data_types().message == "UNEXPECTED_INPUT_TYPE" &&
        bad_condition->check_input_data_types().parameters.at("paramIndex") == "second", "CaseWhen condition ordinal");
    auto renamed = condition->with_name("other_display_name");
    check(planning_node<CaseWhen>(CaseWhen::Branches{{condition, one}}, two)->semantic_equals(
        *planning_node<CaseWhen>(CaseWhen::Branches{{renamed, one}}, two)), "CaseWhen semantic equality follows full ExprId");
    check(!even->fast_equals(*planning_node<CaseWhen>(CaseWhen::Branches{{t, two}, {condition, one}})), "CaseWhen branch order semantic");
    check(case_when->clone()->fast_equals(*case_when) && case_when->tree_pattern_bits().contains_pattern(TreePattern::CASE_WHEN), "CaseWhen clone and pattern");
    check(conditional->sql().find("IF(") != std::string::npos && case_when->sql().find(" ELSE ") != std::string::npos,
        "source SQL diagnostics");
}

}

TEST(CatalystConditional, ConditionalContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { conditional_contracts(); });
    host.close();
}

TEST(CatalystConditional, IfCaseContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { if_case_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
