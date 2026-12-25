#pragma once

#include <cstdint>
#include <string_view>

namespace lemo {
// Semantic profiles are independent of backend compatibility settings.
// Each non-default profile has one stable, versioned wire name.
enum class SqlDialect : uint8_t { Default, Spark, Postgres, Count };
struct DialectProfile {
    SqlDialect id;
    std::string_view marker;
};
inline constexpr DialectProfile dialect_profiles[] = {
    {SqlDialect::Default, {}},
    {SqlDialect::Spark, "spark_4_0_1_v1"},
    {SqlDialect::Postgres, "postgres_17_4_v1"},
};
constexpr bool valid_dialect_profiles() {
    unsigned index = 0;
    for (auto profile : dialect_profiles) {
        if (static_cast<unsigned>(profile.id) != index++ ||
            profile.marker.empty() != (profile.id == SqlDialect::Default)) return false;
        for (auto other : dialect_profiles)
            if (other.id != profile.id && other.marker == profile.marker) return false;
    }
    return index == static_cast<unsigned>(SqlDialect::Count);
}
static_assert(valid_dialect_profiles());
} // namespace lemo
