#include "cspark/protocol/query_status.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
namespace cspark {
namespace {
void validate(const QueryStatus &s) {
    wire_text::require(s.id.size()<=80 && !s.id.empty(),"query status ID");
    wire_text::require(s.state=="queued" || s.state=="running" || s.state=="succeeded" || s.state=="failed" || s.state=="cancelled","query status state");
    wire_text::require(s.phase=="admission" || s.phase=="planning" || s.phase=="execution" || s.phase=="publication" || s.phase=="result","query status phase");
    const bool error=s.state=="failed" || s.state=="cancelled";
    wire_text::require(error ? s.sqlstate.size()==5 : s.sqlstate.empty(),"query status SQLSTATE");
    wire_text::require(s.sqlstate.find_first_not_of("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ")==std::string::npos && s.message.size()<=4096,"query status error fields");
    for(const auto *field:{&s.id,&s.message})wire_text::require(field->find('\0')==std::string::npos,"query status NUL");
}
}
std::string encode_query_status(const QueryStatus &s) {
    validate(s);std::ostringstream out;out<<"CSPARK_QUERY_STATUS 1 "<<std::quoted(s.id)<<' '<<s.state<<' '<<s.phase<<' '<<std::quoted(s.sqlstate)<<' '<<std::quoted(s.message);return out.str();
}
QueryStatus decode_query_status(const std::string &wire) {
    wire_text::require(wire.size()<=16384 && wire.find('\0')==std::string::npos,"query status bounds");
    std::istringstream in(wire);std::string magic,version;in>>magic>>version;
    wire_text::require(magic=="CSPARK_QUERY_STATUS" && version=="1","query status version");QueryStatus s;
    s.id=wire_text::quoted(in);in>>s.state>>s.phase;s.sqlstate=wire_text::quoted(in);s.message=wire_text::quoted(in);wire_text::finish(in);validate(s);return s;
}
} // namespace cspark
