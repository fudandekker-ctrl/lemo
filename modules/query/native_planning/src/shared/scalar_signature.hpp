#pragma once

#include <duckdb/common/types.hpp>
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <array>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include "lemo/common/expression.hpp"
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
    FormatDate, NotLike,
    Count, Mod, Snapshot
};

// Parameter rules are indexed by logical slot, before any physical
// permutation or literal insertion. Casts stay visible to Catalyst.
enum class ScalarParameter {
    Absent, PlainText, PlainBlob, PlainInteger, PlainBigInt, PlainDate, IntegralAsBigInt,
    ImplicitInteger, ImplicitBigInt, ScalarTextValues
};
// A literal and a column of the same type can have different native cast
// eligibility. The probe is local to selection, never stored in a definition.
using ScalarCastProbe = std::function<bool(size_t, const duckdb::LogicalType &)>;
enum class ScalarMatch { AllowDeclaredCasts, RequireNativeImplicitCasts, Exact };
enum class ScalarResult { PlainText, PlainBlob, PlainDate, PlainBoolean, PlainInteger, PlainBigInt, BigIntAsInteger };
struct ScalarSignature {
    static constexpr size_t max_arity = 3;
    std::array<ScalarParameter, max_arity> parameters;
    ScalarResult result;

    constexpr size_t arity() const {
        size_t count = 0;
        while (count < max_arity && parameters[count] != ScalarParameter::Absent) ++count;
        return count;
    }
    // CONCAT_WS takes a separator and one or more scalar values. The
    // final rule repeats without expanding the registry for each arity.
    constexpr bool variadic() const { return parameters[1] == ScalarParameter::ScalarTextValues; }
    constexpr bool accepts_arity(size_t count) const {
        return variadic() ? count >= arity() : count == arity();
    }
    constexpr ScalarParameter parameter(size_t slot) const {
        return variadic() && slot >= 1 ? ScalarParameter::ScalarTextValues : parameters.at(slot);
    }
    constexpr bool valid() const {
        const auto count = arity();
        if (variadic()) return count == 2 && parameters[0] == ScalarParameter::PlainText &&
            result == ScalarResult::PlainText;
        for (const auto rule : parameters)
            if (rule == ScalarParameter::ScalarTextValues) return false;
        for (size_t i = count; i < max_arity; ++i)
            if (parameters[i] != ScalarParameter::Absent) return false;
        return count > 0;
    }
    constexpr duckdb::LogicalTypeId input_id(size_t slot) const {
        using Type = duckdb::LogicalTypeId;
        switch (parameter(slot)) {
        case ScalarParameter::ScalarTextValues:
        case ScalarParameter::PlainText: return Type::VARCHAR;
        case ScalarParameter::PlainBlob: return Type::BLOB;
        case ScalarParameter::PlainDate: return Type::DATE;
        case ScalarParameter::PlainInteger:
        case ScalarParameter::ImplicitInteger: return Type::INTEGER;
        case ScalarParameter::ImplicitBigInt:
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

    constexpr bool requires_probe(size_t slot) const {
        return parameter(slot) == ScalarParameter::ImplicitInteger ||
            parameter(slot) == ScalarParameter::ImplicitBigInt;
    }

    // Only ingress can insert an approved Cast. Each such conversion has
    // unit cost. Native implicit rules must qualify the actual expression.
    std::optional<size_t> cost(const std::vector<catalyst::AnnotatedType> &inputs, ScalarMatch mode,
            const ScalarCastProbe &probe = {}) const {
        if (!accepts_arity(inputs.size())) return {};
        size_t casts = 0;
        for (size_t i = 0; i < inputs.size(); ++i) {
            const auto &type = inputs[i].native_type;
            if (inputs[i].annotations || type.HasAlias() || type.HasExtensionInfo()) return {};
            const auto target = input_type(i);
            const bool exact = type.EqualsIncludingCollation(target);
            if (mode == ScalarMatch::Exact) {
                if (!exact) return {};
            } else if (requires_probe(i)) {
                if (!probe || !probe(i, target)) return {};
            } else if (parameter(i) == ScalarParameter::ScalarTextValues) {
                // The native value binder explicitly casts non-list scalars.
                // A collated string must not lose its annotation via a Cast.
                if (!type.IsComplete() || type.IsNested() || (!exact && type.id() == duckdb::LogicalTypeId::VARCHAR))
                    return {};
            } else if (!exact) {
                if (parameter(i) != ScalarParameter::IntegralAsBigInt || !type.IsIntegral()) return {};
                // An integer domain check alone also accepts HUGEINT. Native
                // overload resolution must approve the conversion before we
                // can expose it as a Cast in the plan.
                if (mode == ScalarMatch::RequireNativeImplicitCasts && (!probe || !probe(i, target))) return {};
            }
            if (!exact) ++casts;
        }
        return casts;
    }

    std::string describe(ScalarMatch mode) const {
        std::string text = "(";
        for (size_t i = 0; i < arity(); ++i) {
            if (i) text += ", ";
            if (parameters[i] == ScalarParameter::IntegralAsBigInt && mode != ScalarMatch::Exact)
                text += "integral counts as BIGINT";
            else if (parameters[i] == ScalarParameter::ScalarTextValues)
                text += mode == ScalarMatch::Exact ? "plain VARCHAR..." : "scalar values as VARCHAR...";
            else if (mode != ScalarMatch::Exact && requires_probe(i))
                text += "native implicit " + input_type(i).ToString() + " binding";
            else
                text += "plain " + input_type(i).ToString();
        }
        return text + ")";
    }
    duckdb::LogicalType native_result() const {
        if (result == ScalarResult::PlainBlob) return duckdb::LogicalType::BLOB;
        if (result == ScalarResult::PlainDate) return duckdb::LogicalType::DATE;
        if (result == ScalarResult::PlainBoolean) return duckdb::LogicalType::BOOLEAN;
        if (result == ScalarResult::PlainInteger) return duckdb::LogicalType::INTEGER;
        if (result == ScalarResult::PlainBigInt || result == ScalarResult::BigIntAsInteger)
            return duckdb::LogicalType::BIGINT;
        return duckdb::LogicalType::VARCHAR;
    }
    duckdb::LogicalType exposed_result() const {
        if (result == ScalarResult::BigIntAsInteger) return duckdb::LogicalType::INTEGER;
        return native_result();
    }
};

// Native providers check native_result(). The parsed query and Catalyst
// ingress apply the same public result conversion outside the kernel.
inline constexpr ScalarSignature text_length_signature{{ScalarParameter::PlainText}, ScalarResult::BigIntAsInteger};
inline constexpr ScalarSignature blob_length_signature{{ScalarParameter::PlainBlob}, ScalarResult::BigIntAsInteger};
inline constexpr ScalarSignature ascii_signature{{ScalarParameter::PlainText}, ScalarResult::PlainInteger};

struct TextMeasure {
    const char *native_name;
    const ScalarSignature &signature;
};

inline TextMeasure text_measure(const ScalarContract &contract, bool blob) {
    const std::string_view name(contract.name);
    if (!blob) return {contract.native_name, name == "ascii" ? ascii_signature : text_length_signature};
    // bytea length counts bytes. DuckDB length and strlen take text.
    if (name == "length" || name == "octet_length") return {"octet_length", blob_length_signature};
    if (name == "bit_length") return {contract.native_name, blob_length_signature};
    throw std::invalid_argument("text length requires VARCHAR or an admitted BLOB overload");
}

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
            if (!signature.valid() || (signature.variadic() && count_ != 1)) return false;
            for (size_t j = 0; j < i; ++j)
                if (signature.same_targets(entries_[j].signature)) return false;
        }
        return true;
    }

    const Candidate &select(const char *logical, const std::vector<catalyst::AnnotatedType> &inputs,
            ScalarMatch mode, const ScalarCastProbe &probe = {}) const {
        const Candidate *best = nullptr;
        size_t lowest = 0;
        // Preserve the first pass's native eligibility decisions for diagnostics.
        std::vector<const Candidate *> tied;
        for (const auto &entry : *this) {
            const auto cost = entry.signature.cost(inputs, mode, probe);
            if (!cost) continue;
            if (!best || *cost < lowest) {
                best = &entry;
                lowest = *cost;
                tied.clear();
            } else if (*cost == lowest) {
                tied.push_back(&entry);
            }
        }
        if (best && tied.empty()) return *best;
        std::string message = std::string(logical) +
            (best ? " ambiguous physical UDF for (" : " no compatible physical UDF for (");
        for (size_t i = 0; i < inputs.size(); ++i) {
            if (i) message += ", ";
            message += inputs[i].native_type.ToString();
        }
        message += "), candidates";
        if (best) {
            message += " " + best->signature.describe(mode);
            for (const auto *entry : tied) message += " " + entry->signature.describe(mode);
        } else {
            for (const auto &entry : *this) message += " " + entry.signature.describe(mode);
        }
        throw std::invalid_argument(message);
    }

private:
    const Candidate *entries_;
    size_t count_;
};

const ScalarSignature &mapped_scalar_signature(duckdb::Connection &, ScalarId,
    const std::vector<catalyst::AnnotatedType> &inputs, const ScalarCastProbe &probe);
} // namespace lemo::binding_detail
