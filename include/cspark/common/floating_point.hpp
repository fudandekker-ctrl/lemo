#pragma once

#include <cmath>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace cspark {

template <class T>
using FloatBits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;

template <class T>
T float_from_bits(FloatBits<T> bits) {
    T value;
    std::memcpy(&value, &bits, sizeof(value));
    return value;
}

// Iceberg identity distinguishes signed zeros and canonicalizes NaN payloads.
template <class T>
FloatBits<T> iceberg_float_bits(T value) {
    if (std::isnan(value))
        return static_cast<FloatBits<T>>(sizeof(T) == 4 ? 0x7fc00000ULL : 0x7ff8000000000000ULL);
    FloatBits<T> bits;
    std::memcpy(&bits, &value, sizeof(bits));
    return bits;
}

// Both zero encodings satisfy the same SQL equality predicate.
template <class T>
FloatBits<T> float_equality_key(T value) {
    return value == 0 ? 0 : iceberg_float_bits(value);
}

} // namespace cspark
