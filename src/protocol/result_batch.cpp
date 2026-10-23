#include "cspark/protocol/result_batch.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
#include <iomanip>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("result batch: ")+message);
}
char hex(unsigned value) { return "0123456789abcdef"[value]; }
unsigned unhex(char c) {
    require((c>='0' && c<='9') || (c>='a' && c<='f'),"invalid value encoding");
    return c<='9'?c-'0':c-'a'+10;
}
bool valid_error_state(const std::string &state) {
    if(state.size()!=5 || state=="00000")return false;
    for(const auto c:state)if(!((c>='0' && c<='9') || (c>='A' && c<='Z')))return false;
    return true;
}
}
std::string encode_result_error(const ResultFetchError &error) {
    const std::string message=error.what();
    require(valid_error_state(error.sqlstate) && message.size()<=4096 && message.find('\0')==std::string::npos,"invalid result error");
    std::ostringstream out;out<<"CSPARK_RESULT_ERROR 1 "<<error.sqlstate<<' '<<std::quoted(message)<<'\n';
    return out.str();
}
std::string encode_result_pending(uint64_t sequence) {
    return "CSPARK_RESULT_PENDING 1 "+std::to_string(sequence)+'\n';
}
bool decode_result_pending(const std::string &wire,uint64_t expected_sequence) {
    if(wire.rfind("CSPARK_RESULT_PENDING ",0)!=0)return false;
    require(wire.size()<=128 && wire.find('\0')==std::string::npos,"pending response size/NUL");
    std::istringstream in(wire);std::string magic,version,sequence;
    require(bool(in>>magic>>version>>sequence) && magic=="CSPARK_RESULT_PENDING" && version=="1" &&
        wire_text::integer(sequence,UINT64_MAX)==expected_sequence,"pending response version/sequence");
    wire_text::finish(in);return true;
}
ResultFetchError decode_result_error(const std::string &wire) {
    require(wire.size()<=16384 && wire.find('\0')==std::string::npos,"result error size/NUL");
    std::istringstream in(wire);std::string magic,version,state;
    require(bool(in>>magic>>version>>state) && magic=="CSPARK_RESULT_ERROR" && version=="1" && valid_error_state(state),"result error version/state");
    auto message=wire_text::quoted(in);require(message.size()<=4096,"result error message size");wire_text::finish(in);
    return ResultFetchError(state,message);
}
std::string encode_result_descriptor(const ResultDescriptor &d) {
    require(!d.schema.empty() && d.schema.size()<=10000,"descriptor width");
    for(const auto &f:d.schema)require(f.name.size()<=16384,"descriptor field name limit");
    validate_schema(d.schema);d.limits.validate();
    require(wire_text::valid_key(d.token),"invalid token");
    std::ostringstream out;out<<"CSPARK_RESULT 1 "<<std::quoted(d.token)<<' '<<d.limits.rows<<' '<<d.limits.bytes<<' '<<d.schema.size()<<'\n';
    for(const auto &f:d.schema){out<<f.id<<' '<<std::quoted(f.name)<<' '<<static_cast<unsigned>(f.type.kind)<<' '<<f.type.precision<<' '<<f.type.scale<<' '<<f.nullable<<'\n';require(out.tellp()<=1024*1024,"descriptor size");}
    auto result=out.str();require(result.size()<=1024*1024,"descriptor size");return result;
}
ResultDescriptor decode_result_descriptor(const std::string &wire) {
    require(wire.size()<=1024*1024 && wire.find('\0')==std::string::npos,"descriptor size/NUL");
    std::istringstream in(wire);auto word=[&]{std::string s;require(bool(in>>s),"truncated descriptor");return s;};
    auto number=[&](uint64_t max){return wire_text::integer(word(),max);};
    require(word()=="CSPARK_RESULT" && number(1)==1,"descriptor version");ResultDescriptor d;
    d.token=wire_text::quoted(in);require(wire_text::valid_key(d.token),"invalid token");
    d.limits.rows=number(1024);d.limits.bytes=number(1024*1024);d.limits.validate();auto count=number(10000);
    for(uint64_t i=0;i<count;++i) {
        ColumnField f;f.id=number(UINT32_MAX);f.name=wire_text::quoted(in);f.type.kind=static_cast<TypeKind>(number(static_cast<unsigned>(TypeKind::Integer)));
        f.type.precision=number(38);f.type.scale=number(38);f.nullable=number(1);d.schema.push_back(std::move(f));
    }
    validate_schema(d.schema);wire_text::finish(in);return d;
}
std::string encode_result_row(const ResultRow &row) {
    require(!row.empty() && row.size()<=10000,"row width");std::string out="row";
    for(const auto &cell:row) {
        if(!cell) {out+=" null";continue;}
        require(cell->size()<=1024*1024 && out.size()+2*cell->size()+32<=1024*1024,"row byte limit");out+=" value ";out+=std::to_string(cell->size());out+=' ';
        for(unsigned char c:*cell) {out+=hex(c>>4);out+=hex(c&15);}
        out+=';';
    }
    return out+'\n';
}
std::string encode_result_batch(const ResultBatch &batch,const ResultLimits &limits) {
    limits.validate();require(batch.columns>0 && batch.columns<=10000 && batch.rows.size()<=limits.rows,"batch dimensions");
    require(batch.end || !batch.rows.empty(),"nonterminal empty batch");
    std::string out="CSPARK_RESULT_BATCH 1\nsequence "+std::to_string(batch.sequence)+"\ncolumns "+std::to_string(batch.columns)+
        "\nend "+(batch.end?"1":"0")+"\nrows "+std::to_string(batch.rows.size())+'\n';
    for(const auto &row:batch.rows) {require(row.size()==batch.columns,"row/schema width");out+=encode_result_row(row);require(out.size()<=limits.bytes,"byte limit");}
    out+="end_batch\n";require(out.size()<=limits.bytes,"byte limit");return out;
}
ResultBatch decode_result_batch(const std::string &wire,const ResultLimits &limits) {
    limits.validate();
    if(wire.rfind("CSPARK_RESULT_ERROR ",0)==0)throw decode_result_error(wire);
    require(wire.size()<=limits.bytes && wire.find('\0')==std::string::npos,"payload size/NUL");
    std::istringstream in(wire);auto word=[&] {std::string s;require(bool(in>>s),"truncated payload");return s;};
    auto tag=[&](const char *s){require(word()==s,"unexpected field");};
    auto number=[&](uint64_t max){return wire_text::integer(word(),max);};
    tag("CSPARK_RESULT_BATCH");require(number(1)==1,"version");ResultBatch out;
    tag("sequence");out.sequence=number(UINT64_MAX);tag("columns");out.columns=number(10000);
    tag("end");out.end=number(1);tag("rows");auto count=number(limits.rows);
    require(out.columns && (out.end || count),"batch dimensions");
    for(uint64_t i=0;i<count;++i) {
        tag("row");ResultRow row;
        for(uint32_t j=0;j<out.columns;++j) {
            auto kind=word();if(kind=="null") {row.push_back({});continue;}
            require(kind=="value","value tag");auto size=number(limits.bytes);
            auto encoded=word();require(encoded.size()==2*size+1 && encoded.back()==';',"value length");
            std::string value;value.reserve(size);
            for(size_t k=0;k<2*size;k+=2)value+=static_cast<char>((unhex(encoded[k])<<4)|unhex(encoded[k+1]));
            row.push_back(std::move(value));
        }
        out.rows.push_back(std::move(row));
    }
    tag("end_batch");wire_text::finish(in);return out;
}
} // namespace cspark
