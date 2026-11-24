// Closed source-option payloads. SQL values and executable attachments are excluded.
#pragma once
#include "cspark/catalyst/trees/planning_native.hpp"
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
#include <memory>

namespace cspark::catalyst {
// CaseInsensitiveStringMap owns exactly two string-to-string maps; it has no
// virtual callbacks or graph fields. Node prepare makes an exact owned copy.
template<> struct NativeQualification<CaseInsensitiveStringMap> {
    static void validate(const CaseInsensitiveStringMap &) {
        // Exact final value type: original_/delegate_ are owned string maps.
        // There is no callback, extension object, or shared control block.
    }
};
template<> struct NativeQualification<std::unique_ptr<const CaseInsensitiveStringMap>> {
    static void validate(const std::unique_ptr<const CaseInsensitiveStringMap> &value) {
        if (!value) throw std::invalid_argument("missing planning source options");
        NativeQualification<CaseInsensitiveStringMap>::validate(*value);
    }
};
} // namespace cspark::catalyst
