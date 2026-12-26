#pragma once

#include <cstdint>
#include <optional>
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

// Plain VARCHAR domains. A prepared key can serve joins, partitioning and
// window peers only when all three operations agree on equivalence classes.
// No cross-domain equivalence has been certified yet.
enum class ComparisonKeyUse : uint8_t { Equality, Ordering, Hash };
enum class NullOrderPolicy : uint8_t { FromPlan, Low, High };
struct ComparisonPolicy {
    ComparisonKeyPolicy equality;
    ComparisonKeyPolicy ordering;
    ComparisonKeyPolicy hash;
    NullOrderPolicy null_order;

    static constexpr ComparisonPolicy shared(ComparisonKeyPolicy key, NullOrderPolicy null_order) {
        return {key, key, key, null_order};
    }
    constexpr bool valid() const {
        return equality <= ComparisonKeyPolicy::RtrimSpace && equality == ordering && equality == hash &&
            null_order <= NullOrderPolicy::High;
    }
    constexpr ComparisonKeyPolicy key(ComparisonKeyUse use) const {
        switch (use) {
        case ComparisonKeyUse::Equality: return equality;
        case ComparisonKeyUse::Ordering: return ordering;
        case ComparisonKeyUse::Hash: return hash;
        }
        throw std::invalid_argument("unsupported comparison key use");
    }
    // Only the frontend resolving an omitted NULLS clause calls this.
    // The typed plan already carries the final placement for each key.
    constexpr bool default_nulls_first(bool descending) const {
        switch (null_order) {
        case NullOrderPolicy::Low: return !descending;
        case NullOrderPolicy::High: return descending;
        case NullOrderPolicy::FromPlan: break;
        }
        throw std::invalid_argument("comparison requires a bound NULL order");
    }
};

struct DialectProfile {
    SqlDialect id;
    std::string_view marker;
    DialectBackend backend;
    DialectArithmetic arithmetic;
    TextLengthPolicy text_length;
    BothTrimPolicy both_trim;
    SinglePairCorrelation single_pair;
    ComparisonPolicy comparison;

    // Require a deliberate choice for each family, including shared defaults.
    constexpr DialectProfile(SqlDialect id, std::string_view marker, DialectBackend backend,
            DialectArithmetic arithmetic, TextLengthPolicy text_length, BothTrimPolicy both_trim,
            SinglePairCorrelation single_pair, ComparisonPolicy comparison)
        : id(id), marker(marker), backend(backend), arithmetic(arithmetic), text_length(text_length),
          both_trim(both_trim), single_pair(single_pair), comparison(comparison) {}

    constexpr bool guards_ieee_division() const { return arithmetic != DialectArithmetic::Inherit; }
    constexpr bool supports_spark_ansi() const { return arithmetic == DialectArithmetic::SparkAnsi; }
    constexpr DivisionPolicy default_division() const {
        return guards_ieee_division() ? DivisionPolicy::Error : DivisionPolicy::Native;
    }
};

inline constexpr auto bound_comparison = ComparisonPolicy::shared(
    ComparisonKeyPolicy::NativeCollation, NullOrderPolicy::FromPlan);
inline constexpr auto spark_comparison = ComparisonPolicy::shared(
    ComparisonKeyPolicy::NativeCollation, NullOrderPolicy::Low);
inline constexpr auto spark_rtrim_comparison = ComparisonPolicy::shared(
    ComparisonKeyPolicy::RtrimSpace, NullOrderPolicy::Low);

inline constexpr DialectProfile dialect_profiles[] = {
    {SqlDialect::Default, {}, DialectBackend::Inherit, DialectArithmetic::Inherit,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Native, bound_comparison},
    {SqlDialect::Spark, "spark_4_0_1_v1", DialectBackend::Spark, DialectArithmetic::SparkAnsi,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Null, spark_comparison},
    {SqlDialect::Postgres, "postgres_17_4_v1", DialectBackend::None, DialectArithmetic::Checked,
        TextLengthPolicy::CharLength, BothTrimPolicy::AsciiSpace,
        SinglePairCorrelation::Native, bound_comparison},
    {SqlDialect::SparkRtrim, "spark_4_0_1_rtrim_v1", DialectBackend::Spark, DialectArithmetic::SparkAnsi,
        TextLengthPolicy::Length, BothTrimPolicy::UnicodeSpaceSeparator,
        SinglePairCorrelation::Null, spark_rtrim_comparison},
};

constexpr bool valid_dialect_profiles() {
    unsigned index = 0;
    for (const auto &profile : dialect_profiles) {
        const bool unmarked = profile.id == SqlDialect::Default;
        const bool spark = profile.id == SqlDialect::Spark || profile.id == SqlDialect::SparkRtrim;
        if (static_cast<unsigned>(profile.id) != index++ || profile.marker.empty() != unmarked ||
            (profile.backend == DialectBackend::Inherit) != unmarked ||
            (unmarked && profile.arithmetic != DialectArithmetic::Inherit) ||
            profile.backend > DialectBackend::Spark || profile.arithmetic > DialectArithmetic::SparkAnsi ||
            profile.text_length > TextLengthPolicy::CharLength || profile.both_trim > BothTrimPolicy::AsciiSpace ||
            profile.single_pair > SinglePairCorrelation::Null || !profile.comparison.valid() ||
            (spark && profile.comparison.null_order == NullOrderPolicy::FromPlan) ||
            profile.supports_spark_ansi() != spark) return false;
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

// The source describes the request. Workers only need the effective settings
// and the versioned profile, so provenance never enters the execution layout.
enum class DivisionSource { Session, Dialect, SparkAnsi };
struct DialectPolicy {
    const DialectProfile &profile;
    DivisionPolicy division;
    DivisionSource source;
};

constexpr DialectPolicy resolve_dialect_policy(SqlDialect id, std::optional<bool> spark_ansi = {}) {
    const auto &profile = dialect_profile(id);
    if (spark_ansi.has_value()) {
        if (!profile.supports_spark_ansi())
            throw std::invalid_argument("Spark arithmetic policy requires Spark dialect");
        return {profile, *spark_ansi ? DivisionPolicy::Error : DivisionPolicy::Null, DivisionSource::SparkAnsi};
    }
    const auto division = profile.default_division();
    return {profile, division, division == DivisionPolicy::Native ? DivisionSource::Session : DivisionSource::Dialect};
}

// Absence of a marker is handled by each wire reader before calling this.
// An explicit empty or unknown marker must never select the unmarked profile.
constexpr const DialectProfile *marked_dialect_profile(std::string_view marker) {
    for (const auto &profile : dialect_profiles)
        if (profile.id != SqlDialect::Default && profile.marker == marker) return &profile;
    return nullptr;
}
} // namespace lemo
