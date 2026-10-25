#include "cspark/protocol/result_batch.hpp"
#include <functional>
#include <iostream>
using namespace cspark;
void check(bool ok) {if(!ok)throw std::runtime_error("result batch assertion");}
void rejects(const std::function<void()> &action) {try{action();}catch(const std::exception &){return;}throw std::runtime_error("invalid result batch accepted");}
int main() {
    try {
        ResultLimits limits{3,256};ResultBatch batch;batch.sequence=UINT64_MAX;batch.columns=3;batch.end=true;
        batch.rows={{{},"",std::string("a\0b",3)},{"你好\n\"\\","-9223372036854775808","2026-10-23"}};
        const auto wire=encode_result_batch(batch,limits);auto restored=decode_result_batch(wire,limits);
        check(restored.sequence==batch.sequence && restored.end && restored.rows==batch.rows);
        rejects([&]{decode_result_batch(wire+"tail",limits);});
        rejects([&]{decode_result_batch(wire.substr(0,wire.size()/2),limits);});
        auto bad=wire;bad.replace(bad.find("value 0 ;"),9,"value 1 ;");rejects([&]{decode_result_batch(bad,limits);});
        rejects([&]{encode_result_batch(batch,{1,256});});
        auto large=batch;large.rows[0][0]=std::string(256,'x');rejects([&]{encode_result_batch(large,limits);});
        large=batch;large.rows[0][0]=std::string(1024*1024,'x');rejects([&]{encode_result_batch(large,{3,1024*1024});});
        ResultBatch empty;empty.columns=1;rejects([&]{encode_result_batch(empty,limits);});empty.end=true;
        check(decode_result_batch(encode_result_batch(empty,limits),limits).rows.empty());
        ResultDescriptor descriptor{"result-test",{{1,"n",{},true}},{3,256}};
        check(decode_result_descriptor(encode_result_descriptor(descriptor)).schema==descriptor.schema);
        descriptor.schema.push_back({2,"small",{TypeKind::SmallInt},true});descriptor.schema.push_back({3,"real",{TypeKind::Float},true});
        check(decode_result_descriptor(encode_result_descriptor(descriptor)).schema==descriptor.schema);
        const ResultFetchError capacity("54000",std::string(4096,'"'));
        const auto error_wire=encode_result_error(capacity);
        check(error_wire.size()>limits.bytes && decode_result_error(error_wire).sqlstate=="54000");
        bool typed=false;
        try {decode_result_batch(error_wire,limits);}
        catch(const ResultFetchError &e) {typed=e.sqlstate=="54000" && std::string(e.what())==capacity.what();}
        check(typed);
        const auto pending=encode_result_pending(UINT64_MAX);
        check(decode_result_pending(pending,UINT64_MAX) && !decode_result_pending(wire,0));
        rejects([&]{decode_result_pending(pending,0);});
        rejects([&]{decode_result_pending(pending+"tail",UINT64_MAX);});
        rejects([&]{decode_result_pending("CSPARK_RESULT_PENDING 2 0",0);});
        rejects([&]{decode_result_pending("CSPARK_RESULT_PENDING 1 -1",0);});
        rejects([&]{decode_result_pending(pending+std::string(1,'\0'),UINT64_MAX);});
        rejects([&]{decode_result_pending("CSPARK_RESULT_PENDING "+std::string(129,'0'),0);});
        rejects([&]{decode_result_batch(pending,limits);});
        rejects([&]{encode_result_error(ResultFetchError("00000","invalid success state"));});
        rejects([&]{encode_result_error(ResultFetchError("abcde","lowercase state"));});
        rejects([&]{encode_result_error(ResultFetchError("54000",std::string(4097,'x')));});
        rejects([&]{decode_result_error(error_wire+"tail");});
        rejects([&]{decode_result_error("CSPARK_RESULT_ERROR 2 54000 \"bad version\"");});
        rejects([&]{decode_result_error("CSPARK_RESULT_ERROR 1 54000 not-quoted");});
        rejects([&]{decode_result_error(error_wire+std::string(1,'\0'));});
        rejects([&]{decode_result_error(std::string(16385,'x'));});
        descriptor.schema[0].name=std::string(16385,'x');rejects([&]{encode_result_descriptor(descriptor);});
        rejects([&]{limits={0,256};limits.validate();});
        std::cout<<"PASS bounded typed batch framing, exact bytes, NULL/empty/binary Unicode values, sequence and malformed wire\n";
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
