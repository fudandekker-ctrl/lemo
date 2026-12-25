#pragma once

#include <duckdb/common/types.hpp>
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <array>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace duckdb { class Connection; }

namespace lemo::binding_detail {
// Persist a typed operation and the selected kernel. A catalog alias only
// changes the lookup spelling, never the semantic identity or policy table.
enum class ScalarId {
    Like, Substring, Round, Repeat, Instr, Replace, Trim,
    Ltrim, Rtrim, Lpad, Rpad, Left, Right, Reverse,
    ConcatWs, Remainder, Divide, IntegralDivide, LambdaIndex, EncodeUtf8, DecodeUtf8,
    Hex, Bin, MakeDate, Unhex, FullMatch, ReverseCodepoints, NormalizeDate,
    FormatDate,
    Count, Mod, Snapshot
};

// Parameter rules are indexed by logical slot, before any physical
// permutation or literal insertion. Casts stay visible to Catalyst.
enum class ScalarParameter { Absent, PlainText, PlainBlob, PlainInteger, PlainBigInt, IntegralAsBigInt };
enum class ScalarMatch { AllowDeclaredCasts, Exact };
enum class ScalarResult { PlainText, BigIntAsInteger };
struct ScalarSignature {
    std::array<ScalarParameter, 2> parameters;
    ScalarResult result;

    constexpr size_t arity() const {
        return parameters[1] == ScalarParameter::Absent ? 1 : 2;
    }
    constexpr duckdb::LogicalTypeId input_id(size_t slot) const {
        using Type = duckdb::LogicalTypeId;
        switch (parameters.at(slot)) {
        case ScalarParameter::PlainText: return Type::VARCHAR;
        case ScalarParameter::PlainBlob: return Type::BLOB;
        case ScalarParameter::PlainInteger: return Type::INTEGER;
        case ScalarParameter::PlainBigInt:
        case ScalarParameter::IntegralAsBigInt: return Type::BIGINT;
        case ScalarParameter::Absent: break;
        }
        throw std::invalid_argument("missing scalar parameter type");
    }
    duckdb::LogicalType input_type(size_t slot) const {
        return duckdb::LogicalType(input_id(slot));
    }
    constexpr bool same_targets(const ScalarSignature &other) const {
        if (arity() != other.arity()) return false;
        for (size_t i = 0; i < arity(); ++i)
            if (input_id(i) != other.input_id(i)) return false;
        return true;
    }

    // Only ingress can insert an approved Cast. Each such conversion has
    // unit cost. No implicit widening or coercion is inferred here.
    std::optional<size_t> cost(const std::vector<catalyst::AnnotatedType> &inputs, ScalarMatch mode) const {
        if (inputs.size() != arity()) return {};
        size_t casts = 0;
        for (size_t i = 0; i < arity(); ++i) {
            const auto &type = inputs[i].native_type;
            if (inputs[i].annotations || type.HasAlias() || type.HasExtensionInfo()) return {};
            if (type.EqualsIncludingCollation(input_type(i))) continue;
            if (mode == ScalarMatch::Exact || parameters[i] != ScalarParameter::IntegralAsBigInt ||
                    !type.IsIntegral()) return {};
            ++casts;
        }
        return casts;
    }

    std::string describe(ScalarMatch mode) const {
        std::string text = "(";
        for (size_t i = 0; i < arity(); ++i) {
            if (i) text += ", ";
            if (parameters[i] == ScalarParameter::IntegralAsBigInt && mode == ScalarMatch::AllowDeclaredCasts)
                text += "integral count as BIGINT";
            else
                text += "plain " + input_type(i).ToString();
        }
        return text + ")";
    }
    duckdb::LogicalType native_result() const {
        return result == ScalarResult::BigIntAsInteger ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::VARCHAR;
    }
    duckdb::LogicalType exposed_result() const {
        if (result == ScalarResult::BigIntAsInteger) return duckdb::LogicalType::INTEGER;
        return native_result();
    }
};

inline constexpr ScalarSignature position_signature{
    {ScalarParameter::PlainText, ScalarParameter::PlainText}, ScalarResult::BigIntAsInteger};

// One policy-selected family can expose several implementations. The
// adapted slot types must identify the winner again during restoration.
template<class Candidate>
class ScalarOverloads {
public:
    template<size_t N>
    constexpr ScalarOverloads(const Candidate (&entries)[N]) : entries_(entries), count_(N) {}

    constexpr const Candidate *begin() const { return entries_; }
    constexpr const Candidate *end() const { return entries_ + count_; }
    constexpr bool distinct_targets() const {
        for (size_t i = 0; i < count_; ++i) {
            const auto &signature = entries_[i].signature;
            if (signature.parameters[0] == ScalarParameter::Absent) return false;
            for (size_t j = 0; j < i; ++j)
                if (signature.same_targets(entries_[j].signature)) return false;
        }
        return true;
    }

    const Candidate &select(const char *logical, const std::vector<catalyst::AnnotatedType> &inputs,
            ScalarMatch mode) const {
        const Candidate *best = nullptr;
        size_t lowest = 0;
        bool tie = false;
        for (const auto &entry : *this) {
            const auto cost = entry.signature.cost(inputs, mode);
            if (!cost) continue;
            if (!best || *cost < lowest) {
                best = &entry;
                lowest = *cost;
                tie = false;
            } else if (*cost == lowest) {
                tie = true;
            }
        }
        if (best && !tie) return *best;
        std::string message = std::string(logical) +
            (tie ? " ambiguous physical UDF for (" : " no compatible physical UDF for (");
        for (size_t i = 0; i < inputs.size(); ++i) {
            if (i) message += ", ";
            message += inputs[i].native_type.ToString();
        }
        message += "), candidates";
        for (const auto &entry : *this) {
            if (tie && entry.signature.cost(inputs, mode) != lowest) continue;
            message += " " + entry.signature.describe(mode);
        }
        throw std::invalid_argument(message);
    }

private:
    const Candidate *entries_;
    size_t count_;
};

const ScalarSignature &mapped_scalar_signature(duckdb::Connection &, ScalarId,
    const std::vector<catalyst::AnnotatedType> &inputs);
} // namespace lemo::binding_detail
