#pragma once

#include <cstdint>
#include <stdexcept>
#include <string_view>

namespace lemo {
// Profile identity is versioned on the wire. These policy choices are local
// to that version and never replace the identity in a snapshot or cache key.
enum class SqlDialect : uint8_t { Default, Spark, Postgres, SparkRtrim, Count };
enum class DivisionPolicy : uint8_t { Native, Error, Null };
enum class DialectBackend : uint8_t { Inherit, None, Spark };
enum class DialectArithmetic : uint8_t { Inherit, Checked, SparkAnsi };
enum class TextLengthPolicy : uint8_t { Length, CharLength };
enum class BothTrimPolicy : uint8_t { UnicodeSpaceSeparator, AsciiSpace };
enum class SinglePairCorrelation : uint8_t { Native, Null };
enum class ComparisonKeyPolicy : uint8_t { NativeCollation, RtrimSpace };

struct DialectProfile {
    SqlDialect id;
    std::string_view marker;
    DialectBackend backend;
    DialectArithmetic arithmetic;
    TextLengthPolicy text_length;
    BothTrimPolicy both_trim;
    SinglePairCorrelation single_pair;
    ComparisonKeyPolicy keys;

    // Require a deliberate choice for each family, including shared defaults.
    constexpr DialectProfile(SqlDialect id, std::string_view marker, DialectBackend backend,
            DialectArithmetic arithmetic, TextLengthPolicy text_length, BothTrimPolicy both_trim,
            SinglePairCorrelation single_pair, ComparisonKeyPolicy keys)
        : id(id), marker(marker), backend(backend), arithmetic(arithmetic), text_length(text_length),
          both_trim(both_trim), single_pair(single_pair), keys(keys) {}

    constexpr bool guards_ieee_division() const { return arithmetic != DialectArithmetic::Inherit; }
    constexpr bool supports_spark_ansi() const { return arithmetic == DialectArithmetic::SparkAnsi; }
    constexpr DivisionPolicy default_division() const {
        return guards_ieee_division() ? DivisionPolicy::Error : DivisionPolicy::Native;
    }
};

inline constexpr DialectProfile dialect_profiles[] = {
    {SqlDialect::Default, {}, DialectBackend::Inherit, DialectArithmetic::Inherit,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Native, ComparisonKeyPolicy::NativeCollation},
    {SqlDialect::Spark, "spark_4_0_1_v1", DialectBackend::Spark, DialectArithmetic::SparkAnsi,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Null, ComparisonKeyPolicy::NativeCollation},
    {SqlDialect::Postgres, "postgres_17_4_v1", DialectBackend::None, DialectArithmetic::Checked,
        TextLengthPolicy::CharLength, BothTrimPolicy::AsciiSpace,
        SinglePairCorrelation::Native, ComparisonKeyPolicy::NativeCollation},
    {SqlDialect::SparkRtrim, "spark_4_0_1_rtrim_v1", DialectBackend::Spark, DialectArithmetic::SparkAnsi,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Null, ComparisonKeyPolicy::RtrimSpace},
};

constexpr bool valid_dialect_profiles() {
    unsigned index = 0;
    for (const auto &profile : dialect_profiles) {
        const bool unmarked = profile.id == SqlDialect::Default;
        if (static_cast<unsigned>(profile.id) != index++ || profile.marker.empty() != unmarked ||
            (profile.backend == DialectBackend::Inherit) != unmarked ||
            (unmarked && profile.arithmetic != DialectArithmetic::Inherit) ||
            profile.backend > DialectBackend::Spark || profile.arithmetic > DialectArithmetic::SparkAnsi ||
            profile.both_trim > BothTrimPolicy::AsciiSpace || profile.keys > ComparisonKeyPolicy::RtrimSpace ||
            profile.supports_spark_ansi() != (profile.id == SqlDialect::Spark || profile.id == SqlDialect::SparkRtrim)) return false;
        for (char ch : profile.marker)
            if (!(ch >= 'a' && ch <= 'z') && !(ch >= '0' && ch <= '9') && ch != '_') return false;
        for (const auto &other : dialect_profiles)
            if (other.id != profile.id && other.marker == profile.marker) return false;
    }
    return index == static_cast<unsigned>(SqlDialect::Count);
}
static_assert(valid_dialect_profiles());

constexpr const DialectProfile &dialect_profile(SqlDialect id) {
    if (id >= SqlDialect::Count) throw std::invalid_argument("unsupported native query dialect");
    return dialect_profiles[static_cast<unsigned>(id)];
}

// Absence of a marker is handled by each wire reader before calling this.
// An explicit empty or unknown marker must never select the unmarked profile.
constexpr const DialectProfile *marked_dialect_profile(std::string_view marker) {
    for (const auto &profile : dialect_profiles)
        if (profile.id != SqlDialect::Default && profile.marker == marker) return &profile;
    return nullptr;
}
} // namespace lemo
