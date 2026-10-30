#include "cspark/protocol/result_batch.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
#include <iomanip>

namespace cspark {
namespace {
void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("result batch: ")+message);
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
ResultFetchError decode_result_error(const std::string &wire) {
    require(wire.size()<=16384 && wire.find('\0')==std::string::npos,"result error size/NUL");
    std::istringstream in(wire);std::string magic,version,state;
    require(bool(in>>magic>>version>>state) && magic=="CSPARK_RESULT_ERROR" && version=="1" && valid_error_state(state),"result error version/state");
    auto message=wire_text::quoted(in);require(message.size()<=4096,"result error message size");wire_text::finish(in);
    return ResultFetchError(state,message);
}
} // namespace cspark
