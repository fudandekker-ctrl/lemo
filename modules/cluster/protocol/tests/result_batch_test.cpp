#include "gtest_runner.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/protocol/result_wire.hpp"
#include <functional>
#include <google/protobuf/unknown_field_set.h>
#include <iostream>
using namespace lemo;
void check(bool ok) {if(!ok)throw std::runtime_error("result batch assertion");}
void rejects(const std::function<void()> &action) {try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid result batch accepted");}
void rejects_batch(const wire::ResultBatch &batch,const ResultLimits &limits) {
    rejects([&]{protobuf::validate_result_batch(batch,limits);});
    rejects([&]{protobuf::from_wire(batch,limits);});
}

ResultBatch typed_batch() {
    ResultBatch batch;batch.sequence=UINT64_MAX;batch.columns=3;batch.end=true;
    batch.rows={{{},"",std::string("a\0b",3)},{"你好\n\"\\","-9223372036854775808","2026-10-23"}};
    return batch;
}

TEST(ResultDescriptorContract, LegacyDecimalKeepsParametersAndRejectsInternalLists) {
    wire::ResultDescriptor message;
    message.set_token("result-contract");
    message.mutable_limits()->set_rows(3);
    message.mutable_limits()->set_bytes(512);
    auto *field = message.add_schema();
    field->set_id(9);
    field->set_name("amount");
    field->set_nullable(true);
    auto *type = field->mutable_type();
    type->set_kind(wire::TYPEKIND_DECIMAL);
    type->set_precision(18);
    type->set_scale(3);
    const auto result = protobuf::from_wire(message);
    EXPECT_EQ(result.schema, (LogicalSchema{{9, "amount", {LogicalTypeId::Decimal, 18, 3}, true}}));
    const auto encoded = protobuf::to_wire(result);
    ASSERT_EQ(encoded.schema_size(), 1);
    EXPECT_EQ(encoded.schema(0).type().kind(), wire::TYPEKIND_DECIMAL);
    EXPECT_EQ(encoded.schema(0).type().precision(), 18u);
    EXPECT_EQ(encoded.schema(0).type().scale(), 3u);
    type->Clear();
    type->set_kind(wire::TYPEKIND_INTERNAL_LIST);
    type->add_children()->set_kind(wire::TYPEKIND_BIGINT);
    EXPECT_THROW(protobuf::from_wire(message), std::invalid_argument);
}

TEST(ResultBatch, TypedCellBoundsAndResultBatchEncoding) {
    const ResultLimits limits{3,256};const auto batch=typed_batch();
    const auto encoded=protobuf::to_wire(batch);
    wire::ResultBatch received;
    ASSERT_EQ(encoded.rows_size(),2);
    ASSERT_EQ(encoded.rows(0).cells_size(),3);
    EXPECT_EQ(encoded.sequence(),UINT64_MAX);EXPECT_EQ(encoded.columns(),3u);EXPECT_TRUE(encoded.end());
    EXPECT_FALSE(encoded.rows(0).cells(0).has_value());
    ASSERT_TRUE(encoded.rows(0).cells(1).has_value());EXPECT_TRUE(encoded.rows(0).cells(1).value().empty());
    ASSERT_TRUE(encoded.rows(0).cells(2).has_value());EXPECT_EQ(encoded.rows(0).cells(2).value(),std::string("a\0b",3));
    check(received.ParseFromString(encoded.SerializeAsString()));
    protobuf::validate_result_batch(received,limits);
    const auto restored=protobuf::from_wire(received,limits);
    check(restored.sequence==UINT64_MAX && restored.columns==3 && restored.end && restored.rows==batch.rows);
}

TEST(ResultBatch, DimensionAndLimitRejection) {
    const ResultLimits limits{3,256};const auto batch=typed_batch();
    const auto encoded=protobuf::to_wire(batch);
    ASSERT_EQ(encoded.rows_size(),2);ASSERT_EQ(encoded.rows(0).cells_size(),3);
    auto bad=encoded;bad.mutable_rows(0)->clear_cells();rejects_batch(bad,limits);
    bad=encoded;bad.set_columns(0);rejects_batch(bad,limits);
    rejects_batch(encoded,{1,256});
    auto large=batch;large.rows[0][0]=std::string(256,'x');rejects_batch(protobuf::to_wire(large),limits);
    large=batch;large.rows[0][0]=std::string(1024*1024,'x');rejects_batch(protobuf::to_wire(large),{3,1024*1024});
    ResultBatch empty;empty.columns=1;rejects_batch(protobuf::to_wire(empty),limits);empty.end=true;
    check(protobuf::from_wire(protobuf::to_wire(empty),limits).rows.empty());
    bad=encoded;bad.set_columns(10001);rejects_batch(bad,limits);
    rejects_batch(encoded,{0,256});rejects_batch(encoded,{1025,256});
    rejects_batch(encoded,{3,255});rejects_batch(encoded,{3,1024*1024+1});
    rejects([]{ResultLimits{0,256}.validate();});
}

TEST(ResultBatch, WideMessageValidationAndExactByteBudget) {
    ResultBatch wide;wide.columns=64;wide.end=true;
    for(unsigned r=0;r<8;++r) {
        ResultRow row;
        for(unsigned c=0;c<64;++c) row.push_back(c%3?ResultCell(std::string(512,'x')):std::nullopt);
        wide.rows.push_back(std::move(row));
    }
    const auto wire_wide=protobuf::to_wire(wide);
    const auto original=wire_wide.SerializeAsString();
    ASSERT_EQ(wire_wide.rows_size(),8);ASSERT_EQ(wire_wide.rows(0).cells_size(),64);
    const auto *text=&wire_wide.rows(0).cells(1).value();
    const ResultLimits wide_limits{8,1024*1024};
    protobuf::validate_result_batch(wire_wide,wide_limits);
    check(&wire_wide.rows(0).cells(1).value()==text && wire_wide.SerializeAsString()==original);
    check(protobuf::from_wire(wire_wide,wide_limits).rows==wide.rows);
    rejects_batch(wire_wide,{7,1024*1024});rejects_batch(wire_wide,{8,256});
    const auto exact_bytes=static_cast<uint32_t>(wire_wide.ByteSizeLong()+32);
    protobuf::validate_result_batch(wire_wide,{8,exact_bytes});
    rejects_batch(wire_wide,{8,exact_bytes-1});
    auto unknown=wire_wide;
    unknown.GetReflection()->MutableUnknownFields(&unknown)->AddLengthDelimited(99,std::string(1024,'z'));
    rejects_batch(unknown,{8,exact_bytes});
}

TEST(ResultBatch, DescriptorIdentityLimitsAndSchema) {
    ResultDescriptor descriptor{"result-test",{{1,"n",{},true}},{3,256}};
    const auto encoded=protobuf::to_wire(descriptor);
    EXPECT_EQ(encoded.token(),"result-test");EXPECT_EQ(encoded.limits().rows(),3u);EXPECT_EQ(encoded.limits().bytes(),256u);
    const auto decoded=protobuf::from_wire(encoded);
    EXPECT_EQ(decoded.token,"result-test");EXPECT_EQ(decoded.limits.rows,3u);EXPECT_EQ(decoded.limits.bytes,256u);
    check(decoded.schema==descriptor.schema);
    descriptor.schema[0].type={LogicalTypeId::Time};descriptor.schema.push_back({3,"real",{LogicalTypeId::Float},true});
    check(protobuf::from_wire(protobuf::to_wire(descriptor)).schema==descriptor.schema);
    auto invalid=protobuf::to_wire(descriptor);invalid.set_token("../invalid");rejects([&]{protobuf::from_wire(invalid);});
    descriptor.schema[0].name=std::string(16385,'x');rejects([&]{protobuf::to_wire(descriptor);});
}

TEST(ResultBatch, PendingEnvelopeHasNoBatch) {
    const ResultLimits limits{3,256};
    wire::FetchBatchResponse pending;pending.set_sequence(UINT64_MAX);pending.set_pending(true);
    wire::FetchBatchResponse pending_copy;check(pending_copy.ParseFromString(pending.SerializeAsString()) && pending_copy.has_pending() &&
        pending_copy.sequence()==UINT64_MAX && !pending_copy.has_batch());
    rejects([&]{protobuf::from_wire(pending_copy.batch(),limits);});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
