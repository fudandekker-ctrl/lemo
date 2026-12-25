#pragma once

#include "lemo/common/sql_dialect.hpp"
#include <cstddef>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>

namespace lemo::udf {
using Dialect = SqlDialect;

// Unrestricted candidates cover future profiles. An explicit set only
// covers its listed profiles, so new omissions fail the completeness check.
class DialectSet {
public:
    constexpr DialectSet() = default;
    constexpr DialectSet(Dialect id) : bits_(bit(id)) {}
    constexpr DialectSet(std::initializer_list<Dialect> ids) : bits_(0) {
        for (auto id : ids) {
            if (id >= Dialect::Count) { bits_ = 0; return; }
            bits_ |= bit(id);
        }
    }
    // Derive shared eligibility from one policy, independently of the
    // backend mode or the choices made by unrelated function families.
    template<class Predicate>
    static constexpr DialectSet where(Predicate accepts) {
        DialectSet result;
        result.bits_ = 0;
        for (const auto &profile : dialect_profiles)
            if (accepts(profile)) result.bits_ |= bit(profile.id);
        return result;
    }
    constexpr bool contains(Dialect id) const { return (bits_ & bit(id)) != 0; }
private:
    static_assert(static_cast<unsigned>(Dialect::Count) < 32);
    static constexpr unsigned bit(Dialect id) {
        return id < Dialect::Count ? 1u << static_cast<unsigned>(id) : 0;
    }
    unsigned bits_ = (1u << static_cast<unsigned>(Dialect::Count)) - 1;
};
enum class Requirement { Either, On, Off };
enum class Domain {
    Standard, Integral, Decimal, Floating, Text, Binary, Int64, RuntimePrecision, FrozenPrecision,
    NullOnUndefined, NativeOnUndefined, NaturalLog, Chunked, ZeroBasedIndex, ExplicitTrimSet, Count
};
constexpr unsigned domains(Domain domain) {
    return static_cast<unsigned>(domain) < static_cast<unsigned>(Domain::Count)
        ? 1u << static_cast<unsigned>(domain) : 0;
}
template<class... Rest>
constexpr unsigned domains(Domain domain, Rest... other) {
    return domains(domain) | domains(other...);
}
struct Facts {
    Dialect dialect;
    Domain domain = Domain::Standard;
    bool ieee = false;
    bool error_on_zero = false;
};
struct Conditions {
    Domain domain = Domain::Standard;
    DialectSet dialects = {};
    Requirement ieee = Requirement::Either;
    Requirement error_on_zero = Requirement::Either;

    static constexpr bool accepts(Requirement requirement, bool value) {
        return requirement == Requirement::Either || requirement == (value ? Requirement::On : Requirement::Off);
    }
    constexpr bool matches(Facts facts) const {
        return domain == facts.domain && dialects.contains(facts.dialect) &&
            accepts(ieee, facts.ieee) && accepts(error_on_zero, facts.error_on_zero);
    }
};

template<class Id>
struct LogicalUdf {
    Id id;
    const char *name;
    size_t min_args;
    size_t max_args;
    unsigned inputs = domains(Domain::Standard);
};
template<class Id, class Provider>
struct PhysicalUdf {
    Id logical;
    Provider provider;
    Conditions when = {};

    // Compound providers declare which fields are required. For example,
    // a system catalog lookup may deliberately have no factory pointer.
    constexpr bool has_provider() const {
        if constexpr (std::is_same_v<Provider, const char *>) return provider && *provider;
        if constexpr (std::is_pointer_v<Provider>) return provider != nullptr;
        if constexpr (std::is_class_v<Provider>) return provider.valid_for(logical);
        return true;
    }
};

// No registration-order tie breaking. DuckDB still owns overload costs,
// implicit casts, result types and bind data inside the selected provider.
template<class Id, class Provider, size_t N>
constexpr const Provider &select(const LogicalUdf<Id> &logical, size_t arity, Facts facts,
                                const PhysicalUdf<Id, Provider> (&candidates)[N]) {
    if (arity < logical.min_args || arity > logical.max_args)
        throw std::invalid_argument(std::string(logical.name) + " invalid UDF argument count");
    if (facts.dialect >= Dialect::Count)
        throw std::invalid_argument("unknown UDF execution dialect");
    if (!(logical.inputs & domains(facts.domain)))
        throw std::invalid_argument(std::string(logical.name) + " unsupported physical UDF input");
    const Provider *selected = nullptr;
    for (const auto &candidate : candidates) {
        if (candidate.logical != logical.id || !candidate.when.matches(facts)) continue;
        if (!candidate.has_provider()) throw std::invalid_argument(std::string(logical.name) + " missing physical UDF provider");
        if (selected) throw std::invalid_argument(std::string(logical.name) + " ambiguous physical UDF");
        selected = &candidate.provider;
    }
    if (!selected) throw std::invalid_argument(std::string(logical.name) + " no compatible physical UDF");
    return *selected;
}

// Check both directions. Each declared input domain must be covered exactly
// once across all profiles and the four setting combinations.
template<class Id, class Provider, size_t N, size_t M>
constexpr bool complete(const LogicalUdf<Id> (&logical)[N], const PhysicalUdf<Id, Provider> (&physical)[M]) {
    for (const auto &entry : logical) {
        if (!entry.name || !*entry.name || entry.min_args > entry.max_args) return false;
        for (const auto &other : logical) {
            if (&entry == &other) continue;
            if (!other.name || entry.id == other.id || std::string_view(entry.name) == other.name) return false;
        }
        unsigned covered = 0;
        for (const auto &candidate : physical) {
            if (candidate.logical != entry.id) continue;
            if (!candidate.has_provider() || !domains(candidate.when.domain)) return false;
            bool reachable = false;
            covered |= domains(candidate.when.domain);
            for (const auto &profile : dialect_profiles) for (unsigned bits = 0; bits < 4; ++bits) {
                const Facts facts{profile.id, candidate.when.domain, bool(bits & 1), bool(bits & 2)};
                reachable |= candidate.when.matches(facts);
                size_t matches = 0;
                for (const auto &other : physical)
                    if (other.logical == entry.id && other.when.matches(facts)) ++matches;
                if (matches != 1) return false;
            }
            if (!reachable) return false;
        }
        if (!covered || covered != entry.inputs) return false;
    }
    for (const auto &candidate : physical) {
        bool found = false;
        for (const auto &entry : logical) if (entry.id == candidate.logical) found = true;
        if (!found) return false;
    }
    return true;
}
template<class Id, size_t N>
constexpr const LogicalUdf<Id> &lookup(const LogicalUdf<Id> (&entries)[N], Id id) {
    for (const auto &entry : entries) if (entry.id == id) return entry;
    throw std::invalid_argument("unregistered logical UDF");
}
} // namespace lemo::udf
