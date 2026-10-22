#pragma once
#include <charconv>
#include <iomanip>
#include <random>
#include <sstream>
#include <stdexcept>

namespace cspark::cluster_protocol {
inline void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument("cluster: " + message);
}
inline std::string token() {
    std::random_device random; std::ostringstream out;
    for (int i=0;i<4;++i) out << std::hex << std::setw(8) << std::setfill('0') << random();
    return out.str();
}
inline void identity(const std::string &s) {
    require(!s.empty() && s.size() <= 80 && s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") == std::string::npos, "invalid identity");
}
struct Reader {
    std::istringstream in;
    explicit Reader(const std::string &wire) : in(wire) {
        require(wire.size() <= 1024 * 1024, "request too large");
        require(word()=="CSPARK_CLUSTER" && word()=="1", "unsupported protocol version");
    }
    std::string word() { std::string s; require(bool(in>>s), "truncated protocol"); return s; }
    std::string text(size_t maximum=65536) {
        in >> std::ws; require(in.peek()=='"', "expected quoted text"); std::string s;
        require(bool(in>>std::quoted(s)) && s.size()<=maximum && s.find('\0')==std::string::npos, "invalid text"); return s;
    }
    uint32_t number(uint32_t maximum) {
        const auto s=word(); uint32_t value=0;
        const auto p=std::from_chars(s.data(),s.data()+s.size(),value);
        require(p.ec==std::errc{} && p.ptr==s.data()+s.size() && value<=maximum,"invalid number"); return value;
    }
    void end() { in>>std::ws; require(in.eof(),"trailing protocol data"); }
};
} // namespace cspark::cluster_protocol
