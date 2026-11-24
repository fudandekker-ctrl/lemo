// Exact owned catalog property values, not arbitrary maps or plugin callbacks.
#pragma once
#include "cspark/catalyst/trees/planning_native.hpp"
#include <map>
#include <string>
namespace cspark::catalyst {
template<> struct NativeQualification<std::map<std::string, std::string>> {
    static std::map<std::string, std::string> prepare(std::map<std::string, std::string> value) { return value; }
    static void validate(const std::map<std::string, std::string> &) noexcept {}
};
} // namespace cspark::catalyst
