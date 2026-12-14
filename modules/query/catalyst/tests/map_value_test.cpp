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
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void input_contracts() {
    auto integer = planning_node<Literal>(duckdb::Value::INTEGER(1));
    auto boolean = Literal::true_literal();
    auto any = NativeInputType::any();
    auto exact = NativeInputType::exact(duckdb::LogicalType::INTEGER);
    check(any.accepts_type(duckdb::LogicalType::VARCHAR) && exact.accepts_type(duckdb::LogicalType::INTEGER) && !exact.accepts_type(duckdb::LogicalType::BIGINT), "native any/exact descriptors do not invent an implicit promotion");
    auto first = ExpectsInputTypes::check_input_data_types({boolean, boolean}, {exact, exact});
    check(first.message == "UNEXPECTED_INPUT_TYPE" && first.parameters.at("paramIndex") == "first", "first type mismatch wins");
    auto second = ExpectsInputTypes::check_input_data_types({integer, boolean}, {any, exact});
    check(second.parameters.at("paramIndex") == "second" && second.parameters.at("requiredType") == "INTEGER" && second.parameters.at("inputType") == "BOOLEAN", "paired native type diagnostic");
    check(ExpectsInputTypes::check_input_data_types({integer, boolean}, {exact}).is_success() &&
        ExpectsInputTypes::check_input_data_types({integer}, {exact, exact}).is_success(), "source zip checks matched prefix rather than owning arity");
    auto fourth = ExpectsInputTypes::check_input_data_types({integer, integer, integer, boolean}, {exact, exact, exact, exact});
    check(fourth.parameters.at("paramIndex") == "4th", "source ordinal diagnostic after third");
}
void map_contracts() {
    auto type = duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR, duckdb::LogicalType::INTEGER);
    auto map = planning_node<AttributeReference>("m", type, false);
    auto key = planning_node<AttributeReference>("k", duckdb::LogicalType::VARCHAR, false);
    auto node = planning_node<GetMapValue>(map, key);
    check(node->child() == map && node->key() == key && node->left() == map && node->right() == key, "source binary map/key ordering");
    check(node->resolved() && node->nullable() && node->null_intolerant() && !node->foldable(), "missing map key may be NULL even with nonnull inputs");
    check(node->key_type() == duckdb::LogicalType::VARCHAR && node->data_type() == duckdb::LogicalType::INTEGER, "native map key/value types");
    check(dynamic_cast<const BinaryExpression *>(node.operator->()) && dynamic_cast<const ImplicitCastInputTypes *>(node.operator->()) && dynamic_cast<const ExtractValue *>(node.operator->()), "source shape and input/extraction trait identities share one Expression");
    check(node->input_types().size() == 2 && !node->input_types().at(0).native_type() && node->input_types().at(1).native_type().value().EqualsIncludingCollation(key->data_type()), "input requirements target only map key type");
    check(node->tree_pattern_bits().contains_pattern(TreePattern::EXTRACT_VALUE), "map extraction source pattern");
    auto changed = planning_cast<const GetMapValue>(node->with_new_children({map->with_nullability(true), key}));
    check(changed && changed->nullable() && changed->child()->nullable() && !node->child()->nullable(), "immutable map child replacement");
    check(node->clone()->fast_equals(*node) && node->clone()->hash_code() == node->hash_code(), "map clone and structural hash");
    check(planning_node<GetMapValue>(map->with_name("other"), key->with_name("renamed"))->semantic_equals(*node), "map canonicalization keeps full input identities");
    auto wrong = planning_node<GetMapValue>(map, Literal::true_literal());
    check(!wrong->resolved() && wrong->check_input_data_types().message == "UNEXPECTED_INPUT_TYPE" && wrong->check_input_data_types().parameters.at("paramIndex") == "second", "uncoerced key remains unresolved");
    auto unresolved = planning_node<GetMapValue>(map, planning_node<UnresolvedAttribute>(std::vector<std::string>{"unknown"}));
    check(!unresolved->resolved() && unresolved->nullable() && unresolved->data_type() == duckdb::LogicalType::INTEGER, "unresolved key does not prevent independent output descriptor access");
    auto literal_map = planning_node<Literal>(duckdb::Value(type));
    auto literal_key = planning_node<Literal>(duckdb::Value("a"));
    auto folded = planning_node<GetMapValue>(literal_map, literal_key);
    check(folded->foldable() && folded->nullable(), "foldability propagated without evaluating map contents");
    auto extracted = planning_cast<const GetMapValue>(ExtractValue::apply(map, literal_key, [](const auto &a, const auto &b) { return a == b; }));
    check(extracted && extracted->child() == map && extracted->key() == literal_key, "ExtractValue factory preserves map key literal");
    check(node->sql().find('[') != std::string::npos, "map SQL diagnostic");
}
}

TEST(CatalystMapValue, InputContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { input_contracts(); });
    host.close();
}

TEST(CatalystMapValue, MapContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { map_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
