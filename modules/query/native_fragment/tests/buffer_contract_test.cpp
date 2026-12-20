#include "gtest_runner.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb.hpp>
#include <algorithm>
#include <duckdb/common/allocator.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>

namespace {
namespace d = duckdb;
d::LogicalType struct_type() {
    return d::LogicalType::STRUCT({{"k", d::LogicalType::BIGINT}, {"payload", d::LogicalType::DOUBLE}});
}
d::unique_ptr<d::DataChunk> struct_batch(int64_t base) {
    auto input = d::make_uniq<d::DataChunk>();
    input->Initialize(d::Allocator::DefaultAllocator(), {struct_type()});
    input->SetChildCardinality(3);
    d::FlatVector::ValidityMutable(input->data[0]).SetAllValid(3);
    auto &children = d::StructVector::GetEntries(input->data[0]);
    for (d::idx_t row = 0; row < 3; ++row) {
        children[0].SetValue(row, d::Value::BIGINT(base + int64_t(row)));
        children[1].SetValue(row, d::Value::DOUBLE(double(base) + double(row) / 2));
    }
    return input;
}

TEST(NativeBoundaryBuffers, ReusedWrappersRetainBorrowedStructLeaves) {
    const auto type = struct_type();
    lemo::NativeBoundaryEncoder encoder;
    lemo::NativeBoundaryDecoder decoder({type}, {0}, {lemo::native_boundary_metadata({type})});
    d::DataChunk retained_wire, retained_decoded, decoder_output;
    {
        auto input = struct_batch(11);
        const auto original = d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(input->data[0])[0]);
        const auto payload = d::FlatVector::GetData<double>(d::StructVector::GetEntries(input->data[0])[1]);
        auto &wire = encoder.encode(*input);
        retained_wire.InitializeEmpty(wire.GetTypes()); retained_wire.Reference(wire);
        decoder.decode_into(wire, decoder_output);
        retained_decoded.InitializeEmpty(decoder_output.GetTypes()); retained_decoded.Reference(decoder_output);
        EXPECT_EQ(d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(retained_wire.data[0])[0]), original);
        EXPECT_EQ(d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(retained_decoded.data[0])[0]), original);
        EXPECT_EQ(d::FlatVector::GetData<double>(d::StructVector::GetEntries(retained_wire.data[0])[1]), payload);
        EXPECT_EQ(d::FlatVector::GetData<double>(d::StructVector::GetEntries(retained_decoded.data[0])[1]), payload);
    }
    {
        auto input = struct_batch(101);
        auto &wire = encoder.encode(*input);
        decoder.decode_into(wire, decoder_output);
        EXPECT_EQ(d::StructVector::GetEntries(decoder_output.data[0])[0].GetValue(0).GetValue<int64_t>(), 101);
        EXPECT_EQ(d::StructVector::GetEntries(retained_wire.data[0])[0].GetValue(0).GetValue<int64_t>(), 11);
        EXPECT_EQ(d::StructVector::GetEntries(retained_decoded.data[0])[0].GetValue(2).GetValue<int64_t>(), 13);
    }
    // The original chunks and the second producer buffer are gone; retained
    // native references still own their first batch without a row/value copy.
    EXPECT_EQ(retained_decoded.size(), 3U);
    EXPECT_EQ(d::StructVector::GetEntries(retained_decoded.data[0])[1].GetValue(2).GetValue<double>(), 12.0);
}

TEST(NativeBoundaryBuffers, ParentNullMaskPreservesSourceLeavesAndPrivateVerification) {
    const auto type = d::LogicalType::STRUCT({{"k", d::LogicalType::BIGINT}, {"payload", d::LogicalType::BIGINT}});
    auto input = d::make_uniq<d::DataChunk>();
    input->Initialize(d::Allocator::DefaultAllocator(), {type});
    input->SetChildCardinality(3);
    for (d::idx_t row = 0; row < 3; ++row) {
        auto &fields = d::StructVector::GetEntries(input->data[0]);
        fields[0].SetValue(row, d::Value::BIGINT(11 + row));
        fields[1].SetValue(row, d::Value::BIGINT(22 + row));
    }
    auto &children = d::StructVector::GetEntries(input->data[0]);
    d::FlatVector::ValidityMutable(input->data[0]).SetInvalid(0);
    d::FlatVector::ValidityMutable(input->data[0]).SetInvalid(1);
    auto wire = lemo::encode_native_boundary(*input);
    d::Vector hashes(d::LogicalType::HASH);
    d::VectorOperations::Hash(wire->data[0], hashes, 3); hashes.Flatten();
    const auto values = d::FlatVector::GetData<d::hash_t>(hashes);
    EXPECT_EQ(values[0], values[1]);
    EXPECT_EQ(children[0].GetValue(0).GetValue<int64_t>(), 11);
    EXPECT_EQ(children[0].GetValue(1).GetValue<int64_t>(), 12);
    EXPECT_EQ(children[1].GetValue(1).GetValue<int64_t>(), 23);
    EXPECT_THROW(lemo::decode_native_boundary(*wire, {type}), std::invalid_argument);
    lemo::NativeBoundaryDecoder unverified({type}, {0}, {});
    EXPECT_THROW(unverified.decode(*wire), std::invalid_argument);
    lemo::NativeBoundaryDecoder verified({type}, {0}, {lemo::native_boundary_metadata({type})});
    const auto decoded = verified.decode(*wire);
    EXPECT_TRUE(decoded->GetValue(0, 0).IsNull());
    EXPECT_TRUE(decoded->GetValue(0, 1).IsNull());
    EXPECT_FALSE(decoded->GetValue(0, 2).IsNull());
    EXPECT_EQ(d::StructVector::GetEntries(decoded->data[0])[0].GetValue(2).GetValue<int64_t>(), 13);
    d::DataChunk empty; empty.Initialize(d::Allocator::DefaultAllocator(), {type}); empty.SetChildCardinality(0);
    const auto empty_wire = lemo::encode_native_boundary(empty);
    EXPECT_EQ(verified.decode(*empty_wire)->size(), 0U);
}

TEST(NativeBoundaryBuffers, WidthAndTypeFailuresDoNotInvalidateRetainedBuffersOrDescriptors) {
    d::DataChunk first; first.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
    first.SetChildCardinality(1); first.SetValue(0, 0, d::Value::BIGINT(7));
    lemo::NativeBoundaryEncoder encoder;
    auto &wire = encoder.encode(first);
    d::DataChunk retained; retained.InitializeEmpty(wire.GetTypes()); retained.Reference(wire);
    d::DataChunk wide; wide.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT, d::LogicalType::BIGINT});
    wide.SetChildCardinality(1);
    d::DataChunk wrong; wrong.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
    wrong.SetChildCardinality(1); wrong.SetValue(0, 0, d::Value::INTEGER(5));
    EXPECT_THROW(encoder.encode(wide), std::invalid_argument);
    EXPECT_THROW(encoder.encode(wrong), std::invalid_argument);
    EXPECT_EQ(retained.GetValue(0, 0).GetValue<int64_t>(), 7);
    lemo::NativeBoundaryDecoder decoder({d::LogicalType::BIGINT}, {0},
        {lemo::native_boundary_metadata({d::LogicalType::BIGINT})});
    EXPECT_THROW(decoder.decode(wide), std::invalid_argument);
    EXPECT_THROW(decoder.decode(wrong), std::invalid_argument);
    d::DataChunk second; second.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
    second.SetChildCardinality(1); second.SetValue(0, 0, d::Value::BIGINT(99));
    const auto decoded = decoder.decode(encoder.encode(second));
    EXPECT_EQ(decoded->GetValue(0, 0).GetValue<int64_t>(), 99);
    EXPECT_EQ(retained.GetValue(0, 0).GetValue<int64_t>(), 7);
}

template <class Action>
void expect_rejection(Action action, const std::string &reason) {
    try {
        action();
        FAIL() << "expected rejection: " << reason;
    } catch (const std::invalid_argument &error) {
        EXPECT_NE(std::string(error.what()).find(reason), std::string::npos) << error.what();
    }
}

TEST(NativeBoundaryBuffers, DictionaryBatchesPreserveNestedValuesAndRetainedOutput) {
    using Rows = std::vector<std::vector<std::string>>;
    lemo::NativeBoundaryEncoder encoder;
    std::vector<d::unique_ptr<d::DataChunk>> batches;
    const auto read_rows = [](d::DataChunk &chunk) {
        Rows rows;
        for (d::idx_t row = 0; row < chunk.size(); ++row) {
            auto &values = rows.emplace_back();
            for (d::idx_t col = 0; col < chunk.ColumnCount(); ++col) {
                const auto value = chunk.GetValue(col, row);
                values.push_back(value.IsNull() ? "<NULL>" : value.ToString());
            }
        }
        return rows;
    };
    std::vector<Rows> expected;
    std::vector<d::LogicalType> types;
    {
        d::DuckDB database(nullptr);
        d::Connection owner(database);
        auto result=owner.Query("SELECT CASE WHEN i%7=0 THEN NULL ELSE i::HUGEINT*9007199254740993 END x, "
            "struct_pack(k := i::BIGINT, nested := CASE WHEN i%3=0 THEN NULL ELSE struct_pack(v := i::BIGINT) END) y, "
            "CASE WHEN i%5=0 THEN NULL ELSE i::UHUGEINT*9007199254740993 END u, "
            "340282366920938463463374607431768211455::UHUGEINT c "
            "FROM range(5000) t(i)");
        ASSERT_FALSE(result->HasError()) << result->GetError();
        while (auto chunk = result->Fetch()) {
            if (!chunk->size()) break;
            d::SelectionVector selected(chunk->size());
            const auto count = (chunk->size() + 1) / 2;
            for (d::idx_t row = 0; row < count; ++row)
                selected.set_index(row, chunk->size() - 1 - row * 2);
            chunk->Slice(selected, count);
            expected.push_back(read_rows(*chunk));
            if (types.empty()) {
                for (const auto &column : chunk->data) types.push_back(column.GetType());
            }
            auto &wrapped = encoder.encode(*chunk);
            auto retained = d::make_uniq<d::DataChunk>();
            retained->InitializeEmpty(wrapped.GetTypes());
            retained->Reference(wrapped);
            batches.push_back(std::move(retained));
        }
        ASSERT_FALSE(result->HasError()) << result->GetError();
    }
    ASSERT_GT(batches.size(), 1U) << "I/O test did not cross native batches";
    std::vector<uint64_t> columns;
    for (size_t column = 0; column < types.size(); ++column) columns.push_back(column);
    lemo::NativeBoundaryDecoder decoder(types, columns, {lemo::native_boundary_metadata(types)});
    std::reverse(columns.begin(), columns.end());
    auto projected = decoder.project(columns);
    d::DataChunk decoded, first;
    for (size_t batch = 0; batch < batches.size(); ++batch) {
        SCOPED_TRACE(batch);
        decoder.decode_into(*batches[batch], decoded);
        if (batch == 0) {
            first.InitializeEmpty(decoded.GetTypes());
            first.Reference(decoded);
        }
        ASSERT_EQ(read_rows(decoded), expected[batch]);
        d::DataChunk reordered;
        d::vector<d::LogicalType> reordered_types;
        for (auto column : columns) reordered_types.push_back(batches[batch]->data[column].GetType());
        reordered.InitializeEmpty(reordered_types);
        reordered.SetChildCardinality(batches[batch]->size());
        for (size_t column = 0; column < columns.size(); ++column)
            reordered.data[column].Reference(batches[batch]->data[columns[column]]);
        auto reverse = projected.decode(reordered);
        ASSERT_EQ(reverse->size(), decoded.size());
        for (d::idx_t row = 0; row < reverse->size(); ++row) {
            for (size_t column = 0; column < columns.size(); ++column) {
                ASSERT_TRUE(d::Value::NotDistinctFrom(reverse->GetValue(column, row),
                                                     decoded.GetValue(columns[column], row)));
            }
        }
    }
    expect_rejection([&] { decoder.project({uint64_t(types.size())}); }, "projected column outside layout");
    EXPECT_EQ(read_rows(first), expected.front()) << "reused decoder overwrote a retained batch";
}

TEST(NativeBoundaryBuffers, WideStructBorrowsEveryUnmaskedLeaf) {
    d::child_list_t<d::LogicalType> fields;
    for (size_t column = 0; column < 32; ++column)
        fields.emplace_back("v" + std::to_string(column), d::LogicalType::BIGINT);
    const auto type = d::LogicalType::STRUCT(fields);
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {type});
    input.SetChildCardinality(2048);
    auto &children = d::StructVector::GetEntries(input.data[0]);
    for (size_t column = 0; column < children.size(); ++column) {
        auto values = d::FlatVector::GetDataMutable<int64_t>(children[column]);
        for (size_t row = 0; row < input.size(); ++row) values[row] = int64_t(column * 2048 + row);
    }
    auto wire = lemo::encode_native_boundary(input);
    lemo::NativeBoundaryDecoder decoder({type}, {0}, {lemo::native_boundary_metadata({type})});
    auto decoded = decoder.decode(*wire);
    for (size_t column = 0; column < children.size(); ++column) {
        const auto original = d::FlatVector::GetData<int64_t>(children[column]);
        const auto encoded = d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(wire->data[0])[column]);
        const auto restored = d::FlatVector::GetData<int64_t>(d::StructVector::GetEntries(decoded->data[0])[column]);
        EXPECT_EQ(original, encoded);
        EXPECT_EQ(original, restored);
        EXPECT_EQ(restored[2047], int64_t(column * 2048 + 2047)) << "borrowed STRUCT leaf changed its payload";
    }
}

TEST(NativeBoundaryBuffers, AllNullStructsHashEquallyDespiteHiddenChildren) {
    auto type = d::LogicalType::STRUCT({{"k", d::LogicalType::BIGINT}});
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {type});
    input.SetChildCardinality(2);
    auto &child = d::StructVector::GetEntries(input.data[0])[0];
    child.SetValue(0, d::Value::BIGINT(11)); child.SetValue(1, d::Value::BIGINT(99));
    d::FlatVector::ValidityMutable(input.data[0]).SetAllInvalid(2);
    auto wire = lemo::encode_native_boundary(input);
    d::Vector hashes(d::LogicalType::HASH);
    d::VectorOperations::Hash(wire->data[0], hashes, 2); hashes.Flatten();
    const auto data = d::FlatVector::GetData<d::hash_t>(hashes);
    ASSERT_EQ(data[0], data[1]) << "NULL STRUCT hidden children changed routing";
    ASSERT_TRUE(child.GetValue(0) == d::Value::BIGINT(11) && child.GetValue(1) == d::Value::BIGINT(99)) << "STRUCT I/O mutated borrowed children";
    expect_rejection([&] { (void)lemo::decode_native_boundary(*wire, {type}); }, "verified file metadata");
    d::DataChunk empty; empty.Initialize(d::Allocator::DefaultAllocator(), {type});
    empty.SetChildCardinality(0);
    auto empty_wire = lemo::encode_native_boundary(empty);
    lemo::NativeBoundaryDecoder decoder({type}, {0}, {lemo::native_boundary_metadata({type})});
    ASSERT_EQ(decoder.decode(*empty_wire)->size(), 0U) << "empty STRUCT batch changed cardinality";
    auto decoded = decoder.decode(*wire);
    ASSERT_TRUE(decoded->GetValue(0,0).IsNull() && decoded->GetValue(0,1).IsNull()) << "STRUCT parent NULL lost";
}

TEST(NativeBoundaryBuffers, RejectsWideIntegerMetadataWithSamePhysicalLayout) {
    expect_rejection([] {
        lemo::NativeBoundaryDecoder decoder({d::LogicalType::HUGEINT}, {0},
            {lemo::native_boundary_metadata({d::LogicalType::UUID})});
    }, "function/type mismatch");
    expect_rejection([] {
        lemo::NativeBoundaryDecoder decoder({d::LogicalType::UHUGEINT}, {0},
            {lemo::native_boundary_metadata({d::LogicalType::HUGEINT})});
    }, "function/type mismatch");
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::UUID});
    input.SetChildCardinality(1);
    input.data[0].SetValue(0, d::Value(d::LogicalType::UUID));
    for (auto type : {d::LogicalType::HUGEINT, d::LogicalType::UHUGEINT}) {
        expect_rejection([&] { lemo::decode_native_boundary(input, {type}); }, "verified file metadata");
    }
}

// Materialize the stored value and metadata before the producer goes away.
// Compare the decoded value with the original input, never with its carrier.
void check_scalar(const std::string &expression, d::LogicalTypeId carrier, const char *literal = nullptr) {
    SCOPED_TRACE(expression);
    d::LogicalType type;
    d::Value original, stored;
    std::string metadata;
    {
        d::DuckDB database(nullptr);
        d::Connection owner(database);
        auto result = owner.Query("SELECT " + expression + " AS x, " + expression + " AS y");
        ASSERT_FALSE(result->HasError()) << result->GetError();
        auto input = result->Fetch();
        ASSERT_TRUE(input);
        ASSERT_EQ(input->size(), 1U);
        type = input->data[0].GetType();
        original = input->GetValue(0, 0);
        auto wire = lemo::encode_native_boundary(*input);
        EXPECT_EQ(wire->data[0].GetType().id(), carrier);
        stored = wire->GetValue(0, 0);
        EXPECT_EQ(stored.IsNull(), original.IsNull());
        EXPECT_TRUE(d::Value::NotDistinctFrom(stored, wire->GetValue(1, 0)));
        metadata = lemo::native_boundary_metadata({type});
    }
    d::DataChunk wire;
    wire.Initialize(d::Allocator::DefaultAllocator(), {lemo::native_boundary_storage_type(type)});
    wire.SetChildCardinality(1);
    wire.data[0].SetValue(0, stored);
    lemo::NativeBoundaryDecoder decoder({type}, {0}, {metadata});
    auto decoded = decoder.decode(wire);
    const auto actual = decoded->GetValue(0, 0);
    EXPECT_TRUE(actual.type().EqualsIncludingCollation(type));
    EXPECT_TRUE(d::Value::NotDistinctFrom(actual, original));
    if (literal) EXPECT_EQ(actual.IsNull() ? "NULL" : actual.ToString(), literal);
}

struct ScalarInput {
    const char *name;
    const char *expression;
    d::LogicalTypeId carrier;
    const char *expected = nullptr;
};
class NativeBoundaryScalar : public ::testing::TestWithParam<ScalarInput> {};

TEST_P(NativeBoundaryScalar, PreservesValueAndValidityAfterProducerExit) {
    const auto &input = GetParam();
    check_scalar(input.expression, input.carrier, input.expected);
}

constexpr auto uuid = d::LogicalTypeId::UUID;
constexpr auto structure = d::LogicalTypeId::STRUCT;
constexpr ScalarInput scalar_inputs[] = {
    {"SignedMax", "'170141183460469231731687303715884105727'::HUGEINT", uuid, "170141183460469231731687303715884105727"},
    {"SignedMin", "'-170141183460469231731687303715884105728'::HUGEINT", uuid, "-170141183460469231731687303715884105728"},
    {"SignedBeyondDouble", "'9007199254740993'::HUGEINT", uuid, "9007199254740993"},
    {"SignedNull", "NULL::HUGEINT", uuid, "NULL"},
    {"UnsignedMax", "'340282366920938463463374607431768211455'::UHUGEINT", uuid, "340282366920938463463374607431768211455"},
    {"UnsignedHighBit", "'170141183460469231731687303715884105728'::UHUGEINT", uuid, "170141183460469231731687303715884105728"},
    {"UnsignedBeyondDouble", "'9007199254740993'::UHUGEINT", uuid, "9007199254740993"},
    {"UnsignedZero", "0::UHUGEINT", uuid, "0"},
    {"UnsignedNull", "NULL::UHUGEINT", uuid, "NULL"},
    {"StructNullField", "struct_pack(k := 9007199254740993::BIGINT, v := NULL::BIGINT)", structure},
    {"StructAllFieldsNull", "struct_pack(k := NULL::BIGINT, v := NULL::BIGINT)", structure},
    {"StructParentNull", "NULL::STRUCT(k BIGINT, v BIGINT)", structure},
    {"StructNestedDecimal", "struct_pack(k := struct_pack(s := 'x', n := 12.30::DECIMAL(8,2)), v := true)", structure},
    {"StructWideFields", "struct_pack(k := '170141183460469231731687303715884105727'::HUGEINT, "
                         "u := '340282366920938463463374607431768211455'::UHUGEINT)", structure},
};
INSTANTIATE_TEST_SUITE_P(Values, NativeBoundaryScalar, ::testing::ValuesIn(scalar_inputs),
    [](const ::testing::TestParamInfo<ScalarInput> &info) { return info.param.name; });

TEST(NativeBoundaryBuffers, NestedStorageDoesNotGrantHashRouting) {
    const auto floating = d::LogicalType::STRUCT({{"x", d::LogicalType::DOUBLE}});
    const auto list = d::LogicalType::STRUCT({{"x", d::LogicalType::LIST(d::LogicalType::INTEGER)}});
    EXPECT_FALSE(lemo::native_value_codec_type(floating));
    EXPECT_TRUE(lemo::native_value_codec_type(list));
    EXPECT_FALSE(lemo::native_routing_value_type(floating));
    EXPECT_FALSE(lemo::native_routing_value_type(list));
    check_scalar("struct_pack(x := [1,2])", d::LogicalTypeId::STRUCT);
}

TEST(NativeBoundaryBuffers, RejectsEmptyOrOverdeepStructs) {
    const auto empty = d::LogicalType::STRUCT({});
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {empty});
    input.SetChildCardinality(1);
    EXPECT_THROW(lemo::native_boundary_storage_type(empty), lemo::UnsupportedTypeEncoding);
    EXPECT_THROW(lemo::encode_native_boundary(input), lemo::UnsupportedTypeEncoding);
    EXPECT_THROW(lemo::encode_duckdb_storage_type(empty), std::invalid_argument);
    lemo::NativeBoundaryDecoder decoder({empty}, {0}, {lemo::native_boundary_metadata({empty})});
    EXPECT_THROW(decoder.decode(input), lemo::UnsupportedTypeEncoding);
    const auto nested_empty = d::LogicalType::STRUCT({{"empty", empty}});
    EXPECT_THROW(lemo::native_boundary_storage_type(nested_empty), lemo::UnsupportedTypeEncoding);
    auto deep = d::LogicalType::STRUCT({{"v", d::LogicalType::BIGINT}});
    for (size_t depth = 0; depth < 33; ++depth) deep = d::LogicalType::STRUCT({{"nested", deep}});
    EXPECT_THROW(lemo::native_boundary_storage_type(deep), lemo::UnsupportedTypeEncoding);
}
} // namespace
