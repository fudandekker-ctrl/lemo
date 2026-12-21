#pragma once
#include <algorithm>
#include <cstdint>
#include <string>
#include <ostream>
#include <stdexcept>
#include <string_view>
#include <type_traits>

namespace lemo {
// Counts a text encoding and its escaping without constructing encoded bytes.
// Composable so enclosing quoted fields use the very same wire traversal.
struct WireSize {
    uint64_t bytes = 0, quotes = 0, backslashes = 0;
    WireSize quoted() const {
        return {bytes + quotes + backslashes + 2, quotes + 2, backslashes * 2 + quotes};
    }
};
struct WireQuoted { std::string_view value; };
struct WireQuotedHex { std::string_view value; };
inline WireQuoted wire_quoted(std::string_view value) { return {value}; }
inline WireQuotedHex wire_quoted_hex(std::string_view value) { return {value}; }
inline std::ostream &operator<<(std::ostream &out, WireQuoted value) {
    std::string encoded; encoded.reserve(value.value.size() + 2); encoded += '"';
    for (char c : value.value) {
        if (c == '"' || c == '\\') encoded += '\\';
        encoded += c;
    }
    encoded += '"';
    return out.write(encoded.data(), encoded.size());
}
inline std::ostream &operator<<(std::ostream &out, WireQuotedHex value) {
    constexpr char digits[] = "0123456789abcdef";
    std::string encoded;
    if (value.value.size() > (encoded.max_size() - 2) / 2)
        throw std::length_error("quoted hex exceeds string capacity");
    encoded.resize(value.value.size() * 2 + 2);
    auto *dest = encoded.data();
    *dest++ = '"';
    for (unsigned char byte : value.value) {
        *dest++ = digits[byte >> 4];
        *dest++ = digits[byte & 15];
    }
    *dest = '"';
    return out.write(encoded.data(), encoded.size());
}
class WireSizeCounter {
public:
    WireSizeCounter &operator<<(WireSize value) {
        size_.bytes += value.bytes; size_.quotes += value.quotes; size_.backslashes += value.backslashes;
        return *this;
    }
    WireSizeCounter &operator<<(std::string_view value) {
        if (value.find('\0') != std::string_view::npos) throw std::invalid_argument("wire string contains NUL");
        return *this << WireSize{value.size(), uint64_t(std::count(value.begin(), value.end(), '"')),
            uint64_t(std::count(value.begin(), value.end(), '\\'))};
    }
    WireSizeCounter &operator<<(char value) { return *this << std::string_view(&value, 1); }
    WireSizeCounter &operator<<(WireQuoted value) {
        WireSizeCounter nested; nested << value.value; return *this << nested.size().quoted();
    }
    WireSizeCounter &operator<<(WireQuotedHex value) {
        return *this << WireSize{2 * value.value.size() + 2, 2, 0};
    }
    template<class T, std::enable_if_t<std::is_integral_v<T>, int> = 0>
    WireSizeCounter &operator<<(T value) {
        uint64_t magnitude = static_cast<uint64_t>(value);
        uint64_t digits = 1;
        if constexpr (std::is_signed_v<T>) if (value < 0) { ++digits; magnitude = uint64_t(0) - magnitude; }
        while (magnitude >= 10) { magnitude /= 10; ++digits; }
        return *this << WireSize{digits, 0, 0};
    }
    WireSize size() const { return size_; }
private:
    WireSize size_;
};
} // namespace lemo
