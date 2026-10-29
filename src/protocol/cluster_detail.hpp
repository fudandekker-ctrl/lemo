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
} // namespace cspark::cluster_protocol
