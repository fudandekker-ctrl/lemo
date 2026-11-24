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
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
#include <type_traits>

namespace {
using namespace cspark::catalyst;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void flags_and_identity() {
    auto null = std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN));
    auto other_null = std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    check(null->nullable() && null->foldable() && null->resolved() && null->deterministic() && !null->throwable(), "literal flags");
    check(null->references().empty() && null->children().empty(), "literal has no input references");
    check(null->tree_pattern_bits().contains_all_patterns({TreePattern::LITERAL, TreePattern::NULL_LITERAL}) &&
        !null->tree_pattern_bits().contains_pattern(TreePattern::TRUE_OR_FALSE_LITERAL), "typed Boolean NULL is a null pattern, not true/false");
    check(!null->semantic_equals(*other_null), "typed NULLs with distinct types cannot collapse");
    auto one = std::make_shared<Literal>(duckdb::Value::INTEGER(1));
    auto big_one = std::make_shared<Literal>(duckdb::Value::BIGINT(1));
    check(!one->fast_equals(*big_one), "numerically equal constants retain distinct native types");
    for (const auto &boolean : {Literal::true_literal(), Literal::false_literal()}) {
        check(!boolean->nullable() && boolean->tree_pattern_bits().contains_all_patterns({TreePattern::LITERAL, TreePattern::TRUE_OR_FALSE_LITERAL}), "Boolean literal bits");
    }
    check(Literal::true_literal() == Literal::true_literal() && !Literal::true_literal()->fast_equals(*Literal::false_literal()), "Boolean singleton identities");
    auto nan = std::make_shared<Literal>(duckdb::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));
    auto nan_again = std::make_shared<Literal>(duckdb::Value::DOUBLE(std::numeric_limits<double>::signaling_NaN()));
    check(nan->semantic_equals(*nan_again) && nan->hash_code() == nan_again->hash_code(), "native NaN equality/hash contract");
    auto zero = std::make_shared<Literal>(duckdb::Value::DOUBLE(0.0));
    auto minus_zero = std::make_shared<Literal>(duckdb::Value::DOUBLE(-0.0));
    check(zero->semantic_equals(*minus_zero) && zero->hash_code() == minus_zero->hash_code(), "native signed-zero equality/hash contract");
    ExpressionSet deduplicated({nan, nan_again, zero, minus_zero, one, big_one, null, other_null});
    check(deduplicated.size() == 6, "canonical containers retain types while deduplicating equal native values");
    auto predicate = std::make_shared<IsNotNull>(null);
    check(predicate->foldable() && !predicate->nullable(), "constant property composes without evaluating a predicate in planner");
    auto copy = one->clone();
    check(copy != one && copy->fast_equals(*one) && one->canonicalized()->fast_equals(*one), "literal tree clone/canonicalization");
    auto invalid = duckdb::Value::DECIMAL(int16_t(100), 2, 0);
    check(!invalid.IsValid(), "native fixture exceeds decimal width");
    bool rejected = false;
    try { std::make_shared<Literal>(invalid); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "native value domain validation is not skipped");
}
void prepared_literal_real_entry() {
    // Fixed DuckDB 2.0.0 explicitly guarantees this native move; annotations
    // creation and validation still happen in the fallible preparation phase.
    static_assert(std::is_nothrow_move_constructible_v<duckdb::Value>);
    static_assert(!std::is_nothrow_constructible_v<Literal, duckdb::Value>);
    Origin origin;
    origin.line = 41;
    origin.object_name = std::u16string(1024, u'l');
    auto literal = CurrentOrigin::with_origin(origin, [&] {
        return std::make_shared<Literal>(duckdb::Value(std::string(2048, 'v')));
    });
    origin.object_name = u"changed after construction";
    check(literal->origin().line == 41 && literal->origin().object_name == std::u16string(1024, u'l') &&
        literal->value().GetValue<std::string>() == std::string(2048, 'v'),
        "Literal real constructor captures owned Origin and retains its moved native payload");
    const TreeNodeTag<std::string> tag{"prepared-literal-clone"};
    literal->set_tag_value(tag, std::string("kept"));
    const auto copy = literal->clone();
    check(copy != literal && copy->fast_equals(*literal) && copy->origin().object_name == literal->origin().object_name &&
        copy->get_tag_value(tag) == "kept" && literal->canonicalized() == literal->canonicalized(),
        "Literal clone/canonical real consumers preserve prepared values, Origin, tags and cached identity");
    auto invalid = duckdb::Value::DECIMAL(int16_t(100), 2, 0);
    auto wrong_annotations = TypeAnnotations::collection(duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER), true);
    std::string single_failure, double_failure;
    try { std::make_shared<Literal>(invalid); }
    catch (const std::invalid_argument &error) { single_failure = error.what(); }
    try { std::make_shared<Literal>(invalid, wrong_annotations); }
    catch (const std::invalid_argument &error) { double_failure = error.what(); }
    check(single_failure == "Literal requires a valid DuckDB Value" && double_failure == "annotations differ from native type",
        "Literal preparation preserves single/native validation and double/annotation-first error precedence");
    auto after = std::make_shared<Literal>(duckdb::Value::INTEGER(17));
    check(after->value().GetValue<int32_t>() == 17 && Literal::true_literal() == Literal::true_literal() &&
        Literal::false_literal() == Literal::false_literal(),
        "failed preparation leaves later construction and static Boolean identities unchanged");
}

void native_bound_values() {
    // The engine produces all SQL values. This is a DuckDB fixture, not the
    // unported Catalyst-to-Task compilation or PG production query path.
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    auto result = connection.Query("SELECT true, 7::SMALLINT, 8::INTEGER, 9::BIGINT, 1.25::DOUBLE, 1.20::DECIMAL(8,2), "
        "'a''b', 'x'::BLOB, DATE '2020-01-02', TIMESTAMP '2020-01-02 03:04:05', [1,NULL,3], "
        "{'a': 1, 'b': NULL::VARCHAR}, MAP {'x': 2}, NULL::INTEGER, NULL::INTEGER[]");
    check(!result->HasError() && result->RowCount() == 1, "native constant fixtures must bind and execute");
    auto chunk = result->Fetch();
    check(chunk && chunk->size() == 1, "native result chunk must contain the fixture row");
    for (duckdb::idx_t column = 0; column < result->ColumnCount(); ++column) {
        auto value = chunk->GetValue(column, 0);
        auto literal = std::make_shared<Literal>(value);
        auto equal = std::make_shared<Literal>(value.Copy());
        check(literal->data_type() == value.type() && literal->nullable() == value.IsNull(), "native type and NULL state retained");
        check(literal->semantic_equals(*equal) && literal->hash_code() == equal->hash_code(), "equal copied native nested/scalar values hash equally");
        check(literal->sql() == value.ToSQLString() && literal->json_fields().size() == 2, "diagnostics delegate native formatting and retain type field");
        check(literal->clone()->fast_equals(*literal), "native value survives tree reconstruction");
        check(literal->references().empty() && literal->foldable(), "all engine-owned constants are foldable leaves");
    }
    auto variants = connection.Query("SELECT 1::TINYINT::VARIANT, 1::INTEGER::VARIANT, [1::TINYINT::VARIANT], [1::INTEGER::VARIANT]");
    check(!variants->HasError(), "native VARIANT fixtures");
    auto variant_chunk = variants->Fetch();
    check(variant_chunk && variant_chunk->size() == 1, "native VARIANT fixture row");
    for (duckdb::idx_t column : {duckdb::idx_t(0), duckdb::idx_t(2)}) {
        auto left_value = variant_chunk->GetValue(column, 0), right_value = variant_chunk->GetValue(column + 1, 0);
        check(duckdb::Value::NotDistinctFrom(left_value, right_value), "fixture is SQL-equal despite distinct VARIANT payload representation");
        auto left = std::make_shared<Literal>(left_value), right = std::make_shared<Literal>(right_value);
        check(!left->semantic_equals(*right) && ExpressionSet({left, right}).size() == 2,
            "constant expression identity must distinguish scalar and nested VARIANT payload types");
    }
    auto text = std::make_shared<Literal>(chunk->GetValue(6, 0));
    check(text->sql() == "'a''b'", "native string SQL escaping");
}
}
int main() {
    try { flags_and_identity(); prepared_literal_real_entry(); native_bound_values(); std::cout << "Literal/native value descriptor contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
