#include "../../src/protocol/result_wire.hpp"
#include <functional>
#include <iostream>
using namespace cspark;
void check(bool ok) {if(!ok)throw std::runtime_error("result batch assertion");}
void rejects(const std::function<void()> &action) {try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid result batch accepted");}
int main() {
    try {
        ResultLimits limits{3,256};ResultBatch batch;batch.sequence=UINT64_MAX;batch.columns=3;batch.end=true;
        batch.rows={{{},"",std::string("a\0b",3)},{"你好\n\"\\","-9223372036854775808","2026-10-23"}};
        const auto encoded=protobuf::to_wire(batch);wire::ResultBatch received;
        check(received.ParseFromString(encoded.SerializeAsString()));
        const auto restored=protobuf::from_wire(received,limits);
        check(restored.sequence==batch.sequence && restored.end && restored.rows==batch.rows);
        auto bad=encoded;bad.mutable_rows(0)->clear_cells();rejects([&]{protobuf::from_wire(bad,limits);});
        bad=encoded;bad.set_columns(0);rejects([&]{protobuf::from_wire(bad,limits);});
        rejects([&]{protobuf::from_wire(encoded,{1,256});});
        auto large=batch;large.rows[0][0]=std::string(256,'x');rejects([&]{protobuf::from_wire(protobuf::to_wire(large),limits);});
        large=batch;large.rows[0][0]=std::string(1024*1024,'x');rejects([&]{protobuf::from_wire(protobuf::to_wire(large),{3,1024*1024});});
        ResultBatch empty;empty.columns=1;rejects([&]{protobuf::from_wire(protobuf::to_wire(empty),limits);});empty.end=true;
        check(protobuf::from_wire(protobuf::to_wire(empty),limits).rows.empty());
        ResultDescriptor descriptor{"result-test",{{1,"n",{},true}},{3,256}};
        check(protobuf::from_wire(protobuf::to_wire(descriptor)).schema==descriptor.schema);
        descriptor.schema[0].type={TypeKind::Time};descriptor.schema.push_back({3,"real",{TypeKind::Float},true});
        check(protobuf::from_wire(protobuf::to_wire(descriptor)).schema==descriptor.schema);
        auto invalid=protobuf::to_wire(descriptor);invalid.set_token("../invalid");rejects([&]{protobuf::from_wire(invalid);});
        wire::ResultFetchResponse pending;pending.set_sequence(UINT64_MAX);pending.set_pending(true);
        wire::ResultFetchResponse pending_copy;check(pending_copy.ParseFromString(pending.SerializeAsString()) && pending_copy.has_pending() &&
            pending_copy.sequence()==UINT64_MAX && !pending_copy.has_batch());
        rejects([&]{protobuf::from_wire(pending_copy.batch(),limits);});
        const ResultFetchError capacity("54000",std::string(4096,'"'));
        const auto error_wire=encode_result_error(capacity);
        check(error_wire.size()>limits.bytes && decode_result_error(error_wire).sqlstate=="54000");
        rejects([&]{encode_result_error(ResultFetchError("00000","invalid success state"));});
        rejects([&]{encode_result_error(ResultFetchError("abcde","lowercase state"));});
        rejects([&]{encode_result_error(ResultFetchError("54000",std::string(4097,'x')));});
        rejects([&]{decode_result_error(error_wire+"tail");});
        rejects([&]{decode_result_error("CSPARK_RESULT_ERROR 2 54000 \"bad version\"");});
        rejects([&]{decode_result_error("CSPARK_RESULT_ERROR 1 54000 not-quoted");});
        rejects([&]{decode_result_error(error_wire+std::string(1,'\0'));});
        rejects([&]{decode_result_error(std::string(16385,'x'));});
        descriptor.schema[0].name=std::string(16385,'x');rejects([&]{protobuf::to_wire(descriptor);});
        rejects([&]{limits={0,256};limits.validate();});
        std::cout<<"PASS typed result messages, exact bytes, NULL/empty/binary Unicode values and bounded errors\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
