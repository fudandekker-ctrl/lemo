#pragma once

#include "scalar_signature.hpp"
#include "lemo/common/scalar_contracts.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"

namespace lemo::binding_detail {
// A default added to the logical tree consumes a child slot. A dialect's
// implicit trim set is only a physical argument, never a second LP child.
enum class TextDefault { None, NullValue, PadSpace, SubstringLength, TrimSet };

struct MappedText {
    ScalarId id;
    const ScalarContract &contract;

    constexpr TextDefault default_argument() const {
        switch (contract.family) {
        case ScalarFamily::TextConcatWs: return TextDefault::NullValue;
        case ScalarFamily::TextPad: return TextDefault::PadSpace;
        case ScalarFamily::Substring: return TextDefault::SubstringLength;
        default:
            if (id == ScalarId::Trim || id == ScalarId::Ltrim || id == ScalarId::Rtrim)
                return TextDefault::TrimSet;
            return TextDefault::None;
        }
    }
    constexpr size_t logical_min_args() const {
        const auto extra = default_argument();
        return contract.min_args + (extra != TextDefault::None && extra != TextDefault::TrimSet);
    }
    constexpr size_t logical_max_args() const {
        // Public requests have an entry limit. The intrinsic is variadic.
        return contract.family == ScalarFamily::TextConcatWs ? SIZE_MAX : contract.max_args;
    }
};

inline constexpr MappedText mapped_text_calls[] = {
#define LEMO_MAP_TEXT(id, name, native, lo, hi, family) \
    {ScalarId::id, *scalar_detail::find(scalar_detail::common_contracts, name)},
    LEMO_MAPPED_TEXT_SCALARS(LEMO_MAP_TEXT)
#undef LEMO_MAP_TEXT
};

constexpr const MappedText *find_text_call(std::string_view name) {
    for (const auto &call : mapped_text_calls)
        if (name == call.contract.name) return &call;
    return nullptr;
}
constexpr const MappedText &text_call(ScalarId id) {
    for (const auto &call : mapped_text_calls)
        if (id == call.id) return call;
    throw std::invalid_argument("not a mapped text scalar");
}
constexpr bool valid_text_calls() {
    for (const auto &call : mapped_text_calls)
        if (&text_call(call.id) != &call || !*call.contract.native_name ||
            call.logical_min_args() > call.logical_max_args()) return false;
    return true;
}
static_assert(valid_text_calls(), "invalid or shadowed text scalar identity");

constexpr bool implicit_trim_space(TrimPolicy trim) { return trim == TrimPolicy::AsciiSpace; }
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_text_scalar(
    duckdb::Connection &, ScalarId, std::vector<catalyst::AnnotatedType>);
} // namespace lemo::binding_detail
