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

static int run_contract() {
    try {
        ResultLimits limits{3,256};ResultBatch batch;batch.sequence=UINT64_MAX;batch.columns=3;batch.end=true;
        batch.rows={{{},"",std::string("a\0b",3)},{"你好\n\"\\","-9223372036854775808","2026-10-23"}};
        const auto encoded=protobuf::to_wire(batch);wire::ResultBatch received;
        check(received.ParseFromString(encoded.SerializeAsString()));
        protobuf::validate_result_batch(received,limits);
        const auto restored=protobuf::from_wire(received,limits);
        check(restored.sequence==batch.sequence && restored.end && restored.rows==batch.rows);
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
        ResultBatch wide;wide.columns=64;wide.end=true;
        for(unsigned r=0;r<8;++r) {
            ResultRow row;
            for(unsigned c=0;c<64;++c) row.push_back(c%3?ResultCell(std::string(512,'x')):std::nullopt);
            wide.rows.push_back(std::move(row));
        }
        const auto wire_wide=protobuf::to_wire(wide);
        const auto original=wire_wide.SerializeAsString();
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
        ResultDescriptor descriptor{"result-test",{{1,"n",{},true}},{3,256}};
        check(protobuf::from_wire(protobuf::to_wire(descriptor)).schema==descriptor.schema);
        descriptor.schema[0].type={TypeKind::Time};descriptor.schema.push_back({3,"real",{TypeKind::Float},true});
        check(protobuf::from_wire(protobuf::to_wire(descriptor)).schema==descriptor.schema);
        auto invalid=protobuf::to_wire(descriptor);invalid.set_token("../invalid");rejects([&]{protobuf::from_wire(invalid);});
        wire::FetchBatchResponse pending;pending.set_sequence(UINT64_MAX);pending.set_pending(true);
        wire::FetchBatchResponse pending_copy;check(pending_copy.ParseFromString(pending.SerializeAsString()) && pending_copy.has_pending() &&
            pending_copy.sequence()==UINT64_MAX && !pending_copy.has_batch());
        rejects([&]{protobuf::from_wire(pending_copy.batch(),limits);});
        descriptor.schema[0].name=std::string(16385,'x');rejects([&]{protobuf::to_wire(descriptor);});
        rejects([&]{limits={0,256};limits.validate();});
        std::cout<<"PASS typed result messages, exact bytes, NULL/empty/binary Unicode values\n";
    } catch(const std::exception &error) {ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(ResultBatch, TypedCellBoundsAndResultBatchEncoding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
