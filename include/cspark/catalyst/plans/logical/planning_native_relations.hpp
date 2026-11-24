// Closed source-option payloads. SQL values and executable attachments are excluded.
#pragma once
#include "cspark/catalyst/trees/planning_native.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
#include <memory>
#include <typeinfo>

namespace cspark::catalyst {
// CaseInsensitiveStringMap owns exactly two string-to-string maps; it has no
// virtual callbacks or graph fields. Node prepare makes an exact owned copy.
template<> struct NativeQualification<CaseInsensitiveStringMap> {
    static CaseInsensitiveStringMap prepare(CaseInsensitiveStringMap value) {
        return CaseInsensitiveStringMap(value.as_case_sensitive_map());
    }
    static void validate(const CaseInsensitiveStringMap &) {
        // Exact final value type: original_/delegate_ are owned string maps.
        // There is no callback, extension object, or shared control block.
    }
};
template<> struct NativeQualification<std::unique_ptr<const CaseInsensitiveStringMap>> {
    static std::unique_ptr<const CaseInsensitiveStringMap> prepare(std::unique_ptr<const CaseInsensitiveStringMap> value) {
        if (!value) throw std::invalid_argument("missing planning source options");
        return std::make_unique<const CaseInsensitiveStringMap>(value->as_case_sensitive_map());
    }
    static void validate(const std::unique_ptr<const CaseInsensitiveStringMap> &value) {
        if (!value) throw std::invalid_argument("missing planning source options");
        NativeQualification<CaseInsensitiveStringMap>::validate(*value);
    }
};
// Identifier is a metadata value, not a plugin service. Only the fixed final
// implementation is admitted; prepare replaces every caller control block.
template<> struct NativeQualification<std::shared_ptr<const Identifier>> {
    static std::shared_ptr<const Identifier> prepare(std::shared_ptr<const Identifier> value) {
        if (!value) return {};
        if (typeid(*value) != typeid(IdentifierImpl))
            throw std::invalid_argument("unqualified planning identifier implementation");
        return Identifier::of(value->name_space(), value->name());
    }
    static void validate(const std::shared_ptr<const Identifier> &value) {
        if (value && typeid(*value) != typeid(IdentifierImpl))
            throw std::invalid_argument("unqualified planning identifier implementation");
    }
};
} // namespace cspark::catalyst
