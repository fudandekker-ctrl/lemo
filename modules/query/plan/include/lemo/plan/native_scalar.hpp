#pragma once
#include "lemo/common/scalar_contracts.hpp"
#include <stdexcept>

namespace lemo {
namespace scalar_detail {
// NativeQuery additions do not become visible to scalar_contract().
inline constexpr ScalarContract native_only_contracts[] = {
    {"round_even", "round_even", 1, 1, ScalarFamily::Round},
    {"encode_utf8", "encode", 1, 1, ScalarFamily::TextTransform},
    {"decode_utf8", "decode", 1, 1, ScalarFamily::TextTransform},
    {"hex", "hex", 1, 1, ScalarFamily::TextTransform},
    {"bin", "bin", 1, 1, ScalarFamily::TextTransform},
    {"last_day", "last_day", 1, 1, ScalarFamily::TextTransform},
    {"make_date", "make_date", 3, 3, ScalarFamily::TextTransform},
    {"reverse_codepoints", "reverse_codepoints", 1, 1, ScalarFamily::TextTransform},
    {"unhex", "unhex", 1, 1, ScalarFamily::TextTransform},
    {"base64", "to_base64", 1, 1, ScalarFamily::TextTransform},
    {"base64_chunked", "base64_chunked", 1, 1, ScalarFamily::TextTransform},
    {"find_in_set", "find_in_set", 2, 2, ScalarFamily::TextPosition},
    {"is_integer_text", "is_integer_text", 1, 1, ScalarFamily::TextPredicate},
    {"normalize_date_text", "normalize_date_text", 1, 1, ScalarFamily::TextTransform},
    {"format_spark_date", "format_spark_date", 1, 1, ScalarFamily::TextTransform},
    {"is_fixed_point_text", "is_fixed_point_text", 1, 1, ScalarFamily::TextPredicate},
    {"is_floating_point_text", "is_floating_point_text", 1, 1, ScalarFamily::TextPredicate},
};
template<size_t N>
constexpr bool valid_native_additions(const ScalarContract (&entries)[N]) {
    if (!valid(entries)) return false;
    for (const auto &entry : entries)
        if (find(common_contracts, entry.name)) return false;
    return true;
}
static_assert(valid_native_additions(native_only_contracts),
    "invalid or shadowed native scalar contract");
} // namespace scalar_detail

// The native builder accepts public value functions only; private markers are
// handled by their owning NativeQuery contracts.
inline ScalarContract native_scalar_contract(const std::string &name, size_t arguments) {
    if (name.rfind("__lemo_", 0) == 0) throw std::invalid_argument("private scalar in native Query");
    const auto *extra = scalar_detail::find(scalar_detail::native_only_contracts, name);
    const auto contract = extra ? *extra : scalar_contract(name);
    if (arguments < contract.min_args || arguments > contract.max_args)
        throw std::invalid_argument("native scalar function arity");
    return contract;
}
} // namespace lemo
