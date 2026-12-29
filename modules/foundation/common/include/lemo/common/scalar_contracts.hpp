#pragma once

#include "lemo/common/expression.hpp"
#include "lemo/common/text_scalars.h"
#include <string_view>

namespace lemo::scalar_detail {
// Public expression metadata only. Dialect and engine binding stay in native planning.
inline constexpr ScalarContract common_contracts[] = {
#define LEMO_TEXT_CONTRACT(id, name, native, min_args, max_args, family) \
    {name, native, min_args, max_args, ScalarFamily::family},
    LEMO_MAPPED_TEXT_SCALARS(LEMO_TEXT_CONTRACT)
#undef LEMO_TEXT_CONTRACT
    {"greatest", "greatest", 1, 10000, ScalarFamily::Extremum},
    {"least", "least", 1, 10000, ScalarFamily::Extremum},
    {"null_if", "nullif", 2, 2, ScalarFamily::NullIf},
    {"distinct_from", "", 2, 2, ScalarFamily::NullSafeEquality},
    {"date_extract", "date_part", 2, 2, ScalarFamily::DateExtract},
    {"abs", "abs", 1, 1, ScalarFamily::Absolute},
    {"lower", "translate", 1, 1, ScalarFamily::TextCase},
    {"round", "round", 1, 2, ScalarFamily::Round},
    {"floor", "floor", 1, 1, ScalarFamily::NumericIntegral},
    {"ceil", "ceil", 1, 1, ScalarFamily::NumericIntegral},
    {"ceiling", "ceil", 1, 1, ScalarFamily::NumericIntegral},
    {"trunc", "trunc", 1, 2, ScalarFamily::Truncate},
    {"sqrt", "sqrt", 1, 1, ScalarFamily::NumericUnary},
    {"cbrt", "cbrt", 1, 1, ScalarFamily::NumericUnary},
    {"exp", "exp", 1, 1, ScalarFamily::NumericUnary},
    {"ln", "ln", 1, 1, ScalarFamily::NumericUnary},
    {"power", "pow", 2, 2, ScalarFamily::NumericBinary},
    {"pow", "pow", 2, 2, ScalarFamily::NumericBinary},
    {"log", "log", 1, 2, ScalarFamily::NumericLogarithm},
    {"log10", "log10", 1, 1, ScalarFamily::NumericUnary},
    {"sign", "sign", 1, 1, ScalarFamily::NumericSign},
    {"mod", "%", 2, 2, ScalarFamily::Modulo},
    {"upper", "translate", 1, 1, ScalarFamily::TextCase},
    {"length", "length", 1, 1, ScalarFamily::TextMeasure},
    {"char_length", "length", 1, 1, ScalarFamily::TextMeasure},
    {"octet_length", "strlen", 1, 1, ScalarFamily::TextMeasure},
    {"bit_length", "bit_length", 1, 1, ScalarFamily::TextMeasure},
    {"ascii", "ascii", 1, 1, ScalarFamily::TextMeasure},
    {"chr", "chr", 1, 1, ScalarFamily::Character},
    {"not", "", 1, 1, ScalarFamily::BooleanNot},
    {"in", "", 2, 10000, ScalarFamily::Membership},
    {"not_in", "", 2, 10000, ScalarFamily::Membership},
    {"concat", "concat", 1, 10000, ScalarFamily::TextConcat},
    {"concat_operator", "||", 2, 2, ScalarFamily::TextConcat},
    {"like", "like_escape", 2, 3, ScalarFamily::TextPredicate},
    {"not_like", "not_like_escape", 2, 3, ScalarFamily::TextPredicate},
};

template<size_t N>
constexpr const ScalarContract *find(const ScalarContract (&entries)[N], std::string_view name) {
    for (const auto &entry : entries) if (name == entry.name) return &entry;
    return nullptr;
}

template<size_t N>
constexpr bool valid(const ScalarContract (&entries)[N]) {
    for (const auto &entry : entries) {
        if (!entry.name || !*entry.name || !entry.native_name || entry.min_args > entry.max_args ||
            std::string_view(entry.name).rfind("__lemo_", 0) == 0) return false;
        // A second occurrence would be shadowed by its predecessor.
        if (find(entries, entry.name) != &entry) return false;
    }
    return true;
}
static_assert(valid(common_contracts), "invalid or shadowed common scalar contract");
} // namespace lemo::scalar_detail
