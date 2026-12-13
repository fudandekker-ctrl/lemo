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
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
#include <type_traits>

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
void flags_and_identity() {
    auto null = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN));
    auto other_null = planning_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    check(null->nullable() && null->foldable() && null->resolved() && null->deterministic() && !null->throwable(), "literal flags");
    check(null->references().empty() && null->children().empty(), "literal has no input references");
    check(null->tree_pattern_bits().contains_all_patterns({TreePattern::LITERAL, TreePattern::NULL_LITERAL}) &&
        !null->tree_pattern_bits().contains_pattern(TreePattern::TRUE_OR_FALSE_LITERAL), "typed Boolean NULL is a null pattern, not true/false");
    check(!null->semantic_equals(*other_null), "typed NULLs with distinct types cannot collapse");
    auto one = planning_node<Literal>(duckdb::Value::INTEGER(1));
    auto big_one = planning_node<Literal>(duckdb::Value::BIGINT(1));
    check(!one->fast_equals(*big_one), "numerically equal constants retain distinct native types");
    for (const auto &boolean : {Literal::true_literal(), Literal::false_literal()}) {
        check(!boolean->nullable() && boolean->tree_pattern_bits().contains_all_patterns({TreePattern::LITERAL, TreePattern::TRUE_OR_FALSE_LITERAL}), "Boolean literal bits");
    }
    check(Literal::true_literal() == Literal::true_literal() && !Literal::true_literal()->fast_equals(*Literal::false_literal()), "Boolean singleton identities");
    auto nan = planning_node<Literal>(duckdb::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));
    auto nan_again = planning_node<Literal>(duckdb::Value::DOUBLE(std::numeric_limits<double>::signaling_NaN()));
    check(nan->semantic_equals(*nan_again) && nan->hash_code() == nan_again->hash_code(), "native NaN equality/hash contract");
    auto zero = planning_node<Literal>(duckdb::Value::DOUBLE(0.0));
    auto minus_zero = planning_node<Literal>(duckdb::Value::DOUBLE(-0.0));
    check(zero->semantic_equals(*minus_zero) && zero->hash_code() == minus_zero->hash_code(), "native signed-zero equality/hash contract");
    ExpressionSet deduplicated({nan, nan_again, zero, minus_zero, one, big_one, null, other_null});
    check(deduplicated.size() == 6, "canonical containers retain types while deduplicating equal native values");
    auto predicate = planning_node<IsNotNull>(null);
    check(predicate->foldable() && !predicate->nullable(), "constant property composes without evaluating a predicate in planner");
    auto copy = one->clone();
    check(copy != one && copy->fast_equals(*one) && one->canonicalized()->fast_equals(*one), "literal tree clone/canonicalization");
    auto invalid = duckdb::Value::DECIMAL(int16_t(100), 2, 0);
    check(!invalid.IsValid(), "native fixture exceeds decimal width");
    bool rejected = false;
    try { planning_node<Literal>(invalid); } catch (const std::invalid_argument &) { rejected = true; }
    check(rejected, "native value domain validation is not skipped");
}
void prepared_literal_real_entry() {
    // Fixed DuckDB 2.0.0 explicitly guarantees this native move; annotations
    // creation and validation still happen in the fallible preparation phase.
    static_assert(std::is_nothrow_move_constructible_v<duckdb::Value>);
    static_assert(!std::is_nothrow_constructible_v<Literal, duckdb::Value>);
    static_assert(!std::is_constructible_v<Literal, duckdb::Value>, "Literal construction requires the checked factory");
    Origin origin;
    origin.line = 41;
    origin.object_name = std::u16string(1024, u'l');
    auto literal = CurrentOrigin::with_origin(origin, [&] {
        return planning_node<Literal>(duckdb::Value(std::string(2048, 'v')));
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
    try { planning_node<Literal>(invalid); }
    catch (const std::invalid_argument &error) { single_failure = error.what(); }
    try { planning_node<Literal>(invalid, wrong_annotations); }
    catch (const std::invalid_argument &error) { double_failure = error.what(); }
    check(single_failure == "Literal requires a valid DuckDB Value" && double_failure == "annotations differ from native type",
        "Literal preparation preserves single/native validation and double/annotation-first error precedence");
    auto after = planning_node<Literal>(duckdb::Value::INTEGER(17));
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
        auto literal = planning_node<Literal>(value);
        auto equal = planning_node<Literal>(value.Copy());
        check(literal->data_type() == value.type() && literal->nullable() == value.IsNull(), "native type and NULL state retained");
        check(literal->semantic_equals(*equal) && literal->hash_code() == equal->hash_code(), "equal copied native nested/scalar values hash equally");
        check(literal->sql() == value.ToSQLString() && literal->json_fields().size() == 2, "diagnostics delegate native formatting and retain type field");
        check(literal->clone()->fast_equals(*literal), "native value survives tree reconstruction");
        check(literal->references().empty() && literal->foldable(), "all engine-owned constants are foldable leaves");
    }
    auto struct_value = chunk->GetValue(11, 0);
    auto fields = TypeAnnotations::native_empty(struct_value.type())->fields();
    fields[0].metadata = MetadataBuilder().put("comment", std::string("literal metadata")).build();
    auto annotations = TypeAnnotations::struct_type(struct_value.type(), std::move(fields));
    auto annotated = planning_node<Literal>(struct_value, annotations);
    auto annotated_copy = lemo::test::planning_cast<const Literal>(annotated->clone());
    check(same_type_annotations(annotated->type_annotations(), annotations) && annotated_copy &&
        same_type_annotations(annotated_copy->type_annotations(), annotated->type_annotations()) &&
        annotated->type_annotations()->fields()[0].metadata.get<std::string>("comment") == "literal metadata",
        "owned annotation snapshots and real clones preserve metadata values independently of caller control-block identity");
    auto variants = connection.Query("SELECT 1::TINYINT::VARIANT, 1::INTEGER::VARIANT, [1::TINYINT::VARIANT], [1::INTEGER::VARIANT]");
    check(!variants->HasError(), "native VARIANT fixtures");
    auto variant_chunk = variants->Fetch();
    check(variant_chunk && variant_chunk->size() == 1, "native VARIANT fixture row");
    for (duckdb::idx_t column : {duckdb::idx_t(0), duckdb::idx_t(2)}) {
        auto left_value = variant_chunk->GetValue(column, 0), right_value = variant_chunk->GetValue(column + 1, 0);
        check(duckdb::Value::NotDistinctFrom(left_value, right_value), "fixture is SQL-equal despite distinct VARIANT payload representation");
        auto left = planning_node<Literal>(left_value), right = planning_node<Literal>(right_value);
        check(!left->semantic_equals(*right) && ExpressionSet({left, right}).size() == 2,
            "constant expression identity must distinguish scalar and nested VARIANT payload types");
    }
    auto text = planning_node<Literal>(chunk->GetValue(6, 0));
    check(text->sql() == "'a''b'", "native string SQL escaping");
}
void native_owned_normalization() {
    auto source = duckdb::LogicalType::STRUCT({{"items", duckdb::LogicalType::LIST(
        duckdb::LogicalType::VARCHAR_COLLATION("nocase"))}}).WithAlias("native-owned");
    auto owned = NativeQualification<duckdb::LogicalType>::prepare(source);
    const auto &source_child = duckdb::StructType::GetChildType(source, 0);
    const auto &owned_child = duckdb::StructType::GetChildType(owned, 0);
    check(source == owned && &source.GetTypeInfo() != &owned.GetTypeInfo() &&
        &source_child.GetTypeInfo() != &owned_child.GetTypeInfo() &&
        &duckdb::ListType::GetChildType(source_child).GetTypeInfo() !=
            &duckdb::ListType::GetChildType(owned_child).GetTypeInfo(),
        "native type normalization rebuilds every nested parameter payload and preserves alias/collation");
    auto value = duckdb::Value::STRUCT(source, {duckdb::Value::LIST(
        duckdb::LogicalType::VARCHAR_COLLATION("nocase"), {duckdb::Value(std::string(2048, 'x'))})});
    auto snapshot = NativeQualification<duckdb::Value>::prepare(value);
    check(duckdb::Value::NotDistinctFrom(value, snapshot) && value.type() == snapshot.type() &&
        &duckdb::StructValue::GetChildren(value) != &duckdb::StructValue::GetChildren(snapshot) &&
        &value.type().GetTypeInfo() != &snapshot.type().GetTypeInfo(),
        "native Value normalization owns a fresh nested value payload and native type");
    auto type_value = duckdb::Value::TYPE(source);
    auto owned_type_value = NativeQualification<duckdb::Value>::prepare(type_value);
    check(duckdb::TypeValue::GetType(type_value) == duckdb::TypeValue::GetType(owned_type_value),
        "TYPE normalization preserves its real serialized type domain");
    const auto type_bytes = duckdb::StringValue::Get(type_value);
    auto nested_types = duckdb::Value::LIST(type_value.type(), {type_value}).WithType(
        duckdb::LogicalType::LIST(type_value.type()).WithAlias("type-list"));
    auto owned_nested_types = NativeQualification<duckdb::Value>::prepare(nested_types);
    const auto &owned_type_leaf = duckdb::ListValue::GetChildren(owned_nested_types).at(0);
    check(owned_nested_types.type() == nested_types.type() &&
        duckdb::StringValue::Get(owned_type_leaf) == type_bytes &&
        duckdb::StringValue::Get(owned_type_leaf).data() != duckdb::StringValue::Get(type_value).data(),
        "nested TYPE leaves keep their exact serialized bytes with fresh owned storage and enclosing alias");
    auto map = duckdb::Value::MAP(duckdb::LogicalType::INTEGER, duckdb::LogicalType::VARCHAR,
        {duckdb::Value::INTEGER(1)}, {duckdb::Value("one")});
    map = map.WithType(map.type().WithAlias("owned-map"));
    auto array = duckdb::Value::ARRAY(duckdb::LogicalType::INTEGER, {duckdb::Value::INTEGER(2)});
    array = array.WithType(array.type().WithAlias("owned-array"));
    for (const auto &nested : {map, array}) {
        auto copied = NativeQualification<duckdb::Value>::prepare(nested);
        check(copied.type() == nested.type() && duckdb::Value::NotDistinctFrom(copied, nested) &&
            copied.type().GetAlias() == nested.type().GetAlias(),
            "native reconstruction restores exact ARRAY/MAP aliases without casting their values");
    }
    auto annotations = TypeAnnotations::native_empty(source);
    auto control = std::make_shared<TypeAnnotationsPtr>(annotations);
    std::weak_ptr<TypeAnnotationsPtr> external = control;
    TypeAnnotationsPtr alias(control, annotations.get());
    auto owned_annotations = NativeQualification<TypeAnnotationsPtr>::prepare(alias);
    alias.reset(); control.reset();
    check(external.expired() && same_type_annotations(annotations, owned_annotations) &&
        &annotations->data_type().GetTypeInfo() != &owned_annotations->data_type().GetTypeInfo(),
        "annotation normalization severs external alias control blocks and nested type ownership");
    struct ForeignInfo final : duckdb::LogicalTypeInfo {
        ForeignInfo() : LogicalTypeInfo(duckdb::LogicalTypeInfoType::GENERIC_TYPE_INFO) {}
    };
    bool unknown_rejected = false, pointer_rejected = false;
    try { NativeQualification<duckdb::LogicalType>::prepare(duckdb::LogicalType(
        duckdb::LogicalTypeId::INTEGER, duckdb::make_uniq<ForeignInfo>())); }
    catch (const std::invalid_argument &) { unknown_rejected = true; }
    try { NativeQualification<duckdb::LogicalType>::prepare(duckdb::LogicalType(duckdb::LogicalTypeId::POINTER)); }
    catch (const std::invalid_argument &) { pointer_rejected = true; }
    check(unknown_rejected && pointer_rejected, "normalization rejects unknown payload subclasses and pointer types");
}
void rooted_literal_survives_collection() {
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const Literal> retained;
    size_t identity = 0;
    const TreeNodeTag<std::string> tag{"rooted-literal"};
    host.invoke([&](PlanningOwnerAccess &access) {
        auto literal = planning_node<Literal>(duckdb::Value(std::string(2048, 'r')));
        literal->set_tag_value(tag, std::string("retained"));
        check(literal->canonicalized() == literal, "real Literal canonicalization retains its original identity");
        identity = access.identity_hash(literal);
        retained = access.export_root(literal);
    });
    host.collect();
    host.invoke([&](PlanningOwnerAccess &access) {
        auto literal = access.borrow(retained);
        check(access.identity_hash(literal) == identity && literal->canonicalized() == literal &&
            literal->value().GetValue<std::string>() == std::string(2048, 'r') &&
            literal->get_tag_value(tag) == "retained",
            "actual exported Literal Root retains value, tags and same identity across atomic collection and a new frame");
    });
    bool close_refused = false;
    try { host.close(); }
    catch (const std::logic_error &error) { close_refused = std::string(error.what()).find("external roots") != std::string::npos; }
    check(close_refused, "host rejects closing while the actual external Literal Root remains");
    retained.reset();
    host.collect();
    check(!retained, "the last external Literal Root is released");
    host.close(); // Real teardown verifies that typed live objects reached zero.
}
}

TEST(Literal, FlagsAndIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        flags_and_identity();
    });
    host.close();
}

TEST(Literal, PreparedLiteralRealEntry) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        prepared_literal_real_entry();
    });
    host.close();
}

TEST(Literal, NativeBoundValues) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        native_bound_values();
    });
    host.close();
}

TEST(Literal, NativeOwnedNormalization) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        native_owned_normalization();
    });
    host.close();
}

TEST(Literal, RootedLiteralSurvivesCollection) {
    rooted_literal_survives_collection();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
