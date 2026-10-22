#pragma once
#include <charconv>
#include <cctype>
#include <cstdint>
#include <iomanip>
#include <istream>
#include <stdexcept>
#include <string>

namespace cspark::wire_text {
inline bool valid_key(const std::string &key) {
    if (key.empty() || key.size() > 240) return false;
    for (unsigned char c : key) if (!std::isalnum(c) && c != '-') return false;
    return true;
}

inline void require(bool condition, const std::string &detail) {
    if (!condition) throw std::runtime_error("network protocol: " + detail);
}

inline uint64_t integer(const std::string &value, uint64_t max) {
    uint64_t result = 0;
    auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && result <= max,
            "invalid integer");
    return result;
}

inline std::string quoted(std::istream &in) {
    in >> std::ws;
    require(in.peek() == '"', "expected quoted field");
    std::string result;
    require(bool(in >> std::quoted(result)) && result.find('\0') == std::string::npos, "invalid string");
    return result;
}

inline void finish(std::istream &in) {
    in >> std::ws;
    require(in.eof(), "trailing/malformed fields");
}

} // namespace cspark::wire_text
