#include "cspark/protocol/worker_resources.hpp"
#include <iomanip>
#include <sstream>
#include <stdexcept>
#include <climits>

namespace cspark {
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
uint64_t number(std::istream &in, uint64_t maximum) {
    std::string s; require(bool(in >> s), "missing resource number");
    require(!s.empty() && s.find_first_not_of("0123456789") == std::string::npos, "invalid resource number");
    uint64_t n = 0;
    for (char c : s) { require(n <= maximum / 10 && (n < maximum / 10 || uint64_t(c-'0') <= maximum % 10), "resource number overflow"); n = n*10 + c-'0'; }
    return n;
}
std::string text(std::istream &in) {
    in >> std::ws; require(in.peek() == '"', "expected resource text"); std::string s;
    require(bool(in >> std::quoted(s)) && s.size() <= 16384 && s.find('\0') == std::string::npos, "invalid resource text"); return s;
}
void end(std::istream &in) { in >> std::ws; require(in.eof(), "trailing resource data"); }
}
bool operator==(const WorkerResourceConfig &a, const WorkerResourceConfig &b) {
    return a.mode==b.mode && a.slots==b.slots && a.threads==b.threads && a.memory_bytes==b.memory_bytes &&
        a.max_temp_bytes==b.max_temp_bytes && a.process_partial==b.process_partial;
}
bool operator!=(const WorkerResourceConfig &a, const WorkerResourceConfig &b) { return !(a==b); }
void validate_worker_resources(const WorkerResourceConfig &c) {
    require(c.mode=="shared" || c.mode=="fixed", "unsupported resource mode");
    require(c.slots>0 && c.slots<=64 && c.threads>0 && c.threads<=INT32_MAX && c.memory_bytes>0 && c.memory_bytes<=INT64_MAX,
        "invalid Worker resource budget");
    require(!c.max_temp_bytes || *c.max_temp_bytes<=INT64_MAX, "invalid spill budget");
    if (c.mode=="fixed") require(c.threads>=c.slots && c.memory_bytes>=c.slots && c.max_temp_bytes.has_value(),
        "fixed mode requires positive per-slot budgets and explicit spill budget");
}
std::string encode_worker_resources(const WorkerResourceConfig &c) {
    validate_worker_resources(c); std::ostringstream o;
    o << "CSPARK_RESOURCES 1 " << std::quoted(c.mode) << ' ' << c.slots << ' ' << c.threads << ' ' << c.memory_bytes
      << ' ' << bool(c.max_temp_bytes) << ' ' << c.max_temp_bytes.value_or(0) << ' ' << c.process_partial; return o.str();
}
WorkerResourceConfig decode_worker_resources(const std::string &wire) {
    require(wire.size()<=32768, "resource config too large"); std::istringstream in(wire); std::string magic;
    require(bool(in>>magic) && magic=="CSPARK_RESOURCES" && number(in,1)==1, "invalid resource config version");
    WorkerResourceConfig c; c.mode=text(in); c.slots=static_cast<uint32_t>(number(in,64));
    c.threads=number(in,INT32_MAX); c.memory_bytes=number(in,INT64_MAX);
    auto has=number(in,1), spill=number(in,INT64_MAX); require(has || !spill, "unexpected spill budget");
    if(has)c.max_temp_bytes=spill;
    c.process_partial=number(in,1); end(in); validate_worker_resources(c); return c;
}
void validate_worker_resource_status(const WorkerResourceStatus &s) {
    require(s.revision>0 && s.target_revision>=s.revision && s.confirmed_revision<=s.revision,"invalid resource revision");
    require(s.state=="applied" || s.state=="applying" || s.state=="draining" || s.state=="failed" || s.state=="unavailable","invalid resource state");
    require(s.request_id.size()<=16384 && s.error.size()<=16384 && s.request_id.find('\0')==std::string::npos && s.error.find('\0')==std::string::npos,"invalid resource status text");
    validate_worker_resources(s.effective);validate_worker_resources(s.target);
}
std::string encode_worker_resource_status(const WorkerResourceStatus &s) {
    std::ostringstream o; o << "CSPARK_RESOURCE_STATUS 1 " << s.revision << ' ' << s.target_revision << ' '
      << std::quoted(s.state) << ' ' << std::quoted(s.request_id) << ' ' << std::quoted(s.error) << ' '
      << std::quoted(encode_worker_resources(s.effective)) << ' ' << std::quoted(encode_worker_resources(s.target)) << ' ' << s.confirmed_revision; return o.str();
}
WorkerResourceStatus decode_worker_resource_status(const std::string &wire) {
    require(wire.size()<=65536,"resource status too large"); std::istringstream in(wire); std::string magic;
    require(bool(in>>magic) && magic=="CSPARK_RESOURCE_STATUS" && number(in,1)==1,"invalid resource status version");
    WorkerResourceStatus s; s.revision=number(in,UINT64_MAX); s.target_revision=number(in,UINT64_MAX);
    require(s.revision>0 && s.target_revision>=s.revision,"invalid resource revision");
    s.state=text(in); require(s.state=="applied" || s.state=="applying" || s.state=="draining" || s.state=="failed" || s.state=="unavailable", "invalid resource state");
    s.request_id=text(in); s.error=text(in); s.effective=decode_worker_resources(text(in)); s.target=decode_worker_resources(text(in)); s.confirmed_revision=number(in,s.revision); end(in); return s;
}
} // namespace cspark
