#include "cspark/protocol/result_batch.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>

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
    limits.validate();require(wire.size()<=limits.bytes && wire.find('\0')==std::string::npos,"payload size/NUL");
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
