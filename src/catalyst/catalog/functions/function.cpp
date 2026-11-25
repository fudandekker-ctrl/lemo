// C++ translation of Spark 4.0.1 BoundFunction.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Licensed under Apache 2.0.
#include "lemo/catalyst/catalog/functions/function.hpp"
#include <array>
#include <random>

namespace lemo::catalyst {
std::string BoundFunction::canonical_name() const {
    // Source default UUID is fresh for every call, including the same object.
    std::random_device random;
    std::array<unsigned char, 16> bytes;
    for (auto &byte : bytes) byte = static_cast<unsigned char>(random());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    const char *digits = "0123456789abcdef";
    std::string result;
    for (size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) result += '-';
        result += digits[bytes[i] >> 4]; result += digits[bytes[i] & 0xf];
    }
    return result;
}
} // namespace lemo::catalyst
