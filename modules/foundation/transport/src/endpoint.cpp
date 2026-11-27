#include "lemo/transport/detail/runtime.hpp"

namespace lemo {
namespace fs = std::filesystem;
using namespace transport_detail;
std::string Endpoint::str() const { return host + ":" + std::to_string(port); }
Endpoint Endpoint::parse(const std::string &value) {
    auto split = value.rfind(':');
    require(split != std::string::npos && split > 0, "expected HOST:PORT");
    auto host = value.substr(0, split);
    require(host.find_first_of(" \r\n\t/\\:") == std::string::npos && host.find('\0') == std::string::npos,
            "invalid host (IPv4/DNS only)");
    auto port = integer(value.substr(split + 1), 65535);
    require(port > 0, "port must be nonzero");
    return {host, static_cast<uint16_t>(port)};
}

} // namespace lemo
