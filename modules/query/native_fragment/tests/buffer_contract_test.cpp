#include "gtest_runner.hpp"
#include "lemo/native_planning/state.hpp"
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
} // namespace
