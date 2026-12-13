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
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action, const char *text) {
    try { action(); } catch (const std::exception &error) { if (std::string(error.what()).find(text) != std::string::npos) return; throw; }
    throw std::runtime_error(std::string("expected failure: ") + text);
}
void field_contracts() {
    auto type = duckdb::LogicalType::STRUCT({{"first", duckdb::LogicalType::INTEGER}, {"second", duckdb::LogicalType::VARCHAR}});
    auto input = planning_node<AttributeReference>("input", type, false);
    auto field = planning_node<GetStructField>(input, 1, "DiSpLaY");
    check(field->data_type() == duckdb::LogicalType::VARCHAR && field->child_schema().EqualsIncludingCollation(type), "native schema and positional type");
    check(field->nullable() && field->null_intolerant() && !field->foldable(), "missing native field NOT NULL proof stays conservative");
    check(dynamic_cast<const UnaryExpression *>(field.operator->()) && dynamic_cast<const ExtractValue *>(field.operator->()), "one expression tree preserves unary shape and extraction trait identity");
    check(field->tree_pattern_bits().contains_pattern(TreePattern::EXTRACT_VALUE) && field->references().contains(*input), "extract pattern and child reference");
    check(field->extract_field_name() == "DiSpLaY" && field->sql().find(".`DiSpLaY`") != std::string::npos, "explicit field display name is preserved");
    auto no_name = planning_node<GetStructField>(input, 1);
    check(no_name->extract_field_name() == "second", "default diagnostic name from native schema");
    auto renamed = planning_node<GetStructField>(input->with_name("another"), 1, "different");
    check(!renamed->fast_equals(*field) && renamed->semantic_equals(*field) && renamed->semantic_hash() == field->semantic_hash(), "canonical form drops display name and canonicalizes child identity");
    check(!planning_node<GetStructField>(input, 0)->semantic_equals(*field), "ordinal remains semantically significant");
    auto canonical = planning_cast<const GetStructField>(field->canonicalized());
    check(canonical && !canonical->name() && canonical->ordinal() == 1, "source canonical field name omission");
    auto changed_type = duckdb::LogicalType::STRUCT({{"newfirst", duckdb::LogicalType::INTEGER}, {"newsecond", duckdb::LogicalType::BIGINT}});
    auto changed = planning_cast<const GetStructField>(no_name->with_new_children({input->with_data_type(changed_type)}));
    check(changed->data_type() == duckdb::LogicalType::BIGINT && changed->extract_field_name() == "newsecond" && field->data_type() == duckdb::LogicalType::VARCHAR, "rewriting child rebuilds lazy schema rather than retaining stale field type/name");
    auto cloned = planning_cast<const GetStructField>(field->clone());
    check(cloned && cloned != field && cloned->fast_equals(*field) && cloned->data_type() == field->data_type(), "clone retains ordinal/name and rebuilds schema cache");
    rejects([&] { planning_node<GetStructField>(input, -1)->data_type(); }, "ordinal outside");
    rejects([&] { planning_node<GetStructField>(input, 2)->data_type(); }, "ordinal outside");
    rejects([&] { planning_node<GetStructField>(planning_node<AttributeReference>("bad", duckdb::LogicalType::INTEGER), 0)->data_type(); }, "STRUCT/TUPLE");
    auto unresolved = planning_node<GetStructField>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"unknown"}), 3);
    check(!unresolved->resolved() && unresolved->arg_string(10).find("_3") != std::string::npos, "unresolved diagnostic avoids reading child schema");
    check(planning_node<GetStructField>(input, 0, "a`b")->sql().find("`a``b`") != std::string::npos, "diagnostic field SQL escapes backticks");
}
void array_field_contracts() {
    auto element = duckdb::LogicalType::STRUCT({{"n", duckdb::LogicalType::INTEGER}, {"s", duckdb::LogicalType::VARCHAR}});
    auto input = planning_node<AttributeReference>("items", duckdb::LogicalType::LIST(element), false);
    StructField field{"dIsPlAy", duckdb::LogicalType::VARCHAR, true, MetadataBuilder().put("comment", std::string("field annotation")).build()};
    auto extract = planning_node<GetArrayStructFields>(input, field, 1, 2, true);
    check(extract->data_type() == duckdb::LogicalType::LIST(duckdb::LogicalType::VARCHAR) && !extract->nullable() && extract->contains_null(), "array result nullable differs from element nullable");
    check(extract->field() == field && extract->field().metadata.get<std::string>("comment") == "field annotation" && extract->num_fields() == 2, "source field descriptor and width retained");
    check(dynamic_cast<const UnaryExpression *>(extract.operator->()) && dynamic_cast<const ExtractValue *>(extract.operator->()) && extract->null_intolerant(), "array extraction shape and trait");
    check(extract->tree_pattern_bits().contains_pattern(TreePattern::EXTRACT_VALUE) && extract->references().contains(*input) && !extract->foldable(), "array extraction inherited properties");
    auto changed = planning_cast<const GetArrayStructFields>(extract->with_new_children({input->with_nullability(true)}));
    check(changed->nullable() && changed->field() == field && changed->ordinal() == 1 && changed->contains_null(), "child replacement preserves complete source descriptor");
    auto clone = extract->clone();
    check(clone != extract && clone->fast_equals(*extract) && clone->hash_code() == extract->hash_code(), "array extraction clone and hash");
    auto not_nullable_elements = planning_node<GetArrayStructFields>(input, field, 1, 2, false);
    check(!not_nullable_elements->fast_equals(*extract) && !not_nullable_elements->contains_null(), "containsNull is a separate structural planning fact");
    auto other_metadata = field;
    other_metadata.metadata = Metadata{};
    check(!planning_node<GetArrayStructFields>(input, other_metadata, 1, 2, true)->fast_equals(*extract), "field metadata participates in structural identity");
    auto other_name = field;
    other_name.name = "other";
    check(!planning_node<GetArrayStructFields>(input, other_name, 1, 2, true)->semantic_equals(*extract), "array extraction keeps source field descriptor in canonical form");
    check(extract->sql().find(".`dIsPlAy`") != std::string::npos, "array extraction SQL field diagnostic");
}

}

TEST(CatalystStructField, FieldContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { field_contracts(); });
    host.close();
}

TEST(CatalystStructField, ArrayFieldContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { array_field_contracts(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
