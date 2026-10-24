#include "cspark/protocol/read_context.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
namespace cspark {
std::string encode_read_context(const std::vector<std::string> &bindings) {
    wire_text::require(!bindings.empty() && bindings.size()<=129,"read context sources");std::ostringstream out;
    out<<"CSPARK_READ_CONTEXT 1 "<<bindings.size();for(const auto &binding:bindings){
        wire_text::require(binding.size()<=512*1024 && binding.find('\0')==std::string::npos,"read context binding");out<<' '<<std::quoted(binding);
    }
    auto wire=out.str();wire_text::require(wire.size()<=1024*1024,"read context size");return wire;
}
std::vector<std::string> decode_read_context(const std::string &wire) {
    wire_text::require(wire.size()<=1024*1024 && wire.find('\0')==std::string::npos,"read context size/NUL");
    std::istringstream in(wire);std::string magic,version,count;in>>magic>>version>>count;
    wire_text::require(magic=="CSPARK_READ_CONTEXT" && version=="1","read context version");auto n=wire_text::integer(count,129);
    wire_text::require(n>0,"empty read context");std::vector<std::string> result;
    for(uint64_t i=0;i<n;++i){auto binding=wire_text::quoted(in);wire_text::require(binding.size()<=512*1024,"read context binding");result.push_back(std::move(binding));}
    wire_text::finish(in);return result;
}
} // namespace cspark
