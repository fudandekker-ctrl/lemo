#pragma once

#include "lemo/common/expression.hpp"
#include "lemo/common/scalar_calls.h"
#include <string_view>

namespace lemo::scalar_detail {
// Public expression metadata only. Dialect and engine binding stay in native planning.
inline constexpr ScalarContract common_contracts[] = {
#define LEMO_SCALAR_CONTRACT(id, name, native, min_args, max_args, family) \
    {name, native, min_args, max_args, ScalarFamily::family},
    LEMO_SCALAR_FUNCTIONS(LEMO_SCALAR_CONTRACT)
#undef LEMO_SCALAR_CONTRACT
    {"greatest", "greatest", 1, 10000, ScalarFamily::Extremum},
    {"least", "least", 1, 10000, ScalarFamily::Extremum},
    {"null_if", "nullif", 2, 2, ScalarFamily::NullIf},
    {"distinct_from", "", 2, 2, ScalarFamily::NullSafeEquality},
    {"not", "", 1, 1, ScalarFamily::BooleanNot},
    {"in", "", 2, 10000, ScalarFamily::Membership},
    {"not_in", "", 2, 10000, ScalarFamily::Membership},
    {LEMO_CONCAT_OPERATOR_NAME, "||", 2, 2, ScalarFamily::TextConcat},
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
