// Spark 4.0.1 variantExpressions.scala VariantPathParser; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/trees/planning_native.hpp"
#include <optional>
#include <cstdint>
#include <map>
#include <variant>
#include <vector>
#include <string>
#include <stdexcept>
namespace lemo::catalyst::variant {
struct ObjectExtraction { std::string key; bool operator==(const ObjectExtraction &other) const { return key == other.key; } };
struct ArrayExtraction { int32_t index; bool operator==(const ArrayExtraction &other) const { return index == other.index; } };
using VariantPathSegment = std::variant<ObjectExtraction, ArrayExtraction>;
class VariantPathParser final {
public:
    static std::optional<std::vector<VariantPathSegment>> parse(const std::string &);
};
class InvalidVariantGetPath;
} // namespace lemo::catalyst::variant
namespace lemo::catalyst {
template<> struct NativeQualification<variant::InvalidVariantGetPath> {
    static variant::InvalidVariantGetPath prepare(variant::InvalidVariantGetPath);
    static void validate(const variant::InvalidVariantGetPath &) noexcept {}
};
}
namespace lemo::catalyst::variant {
class InvalidVariantGetPath final : public std::runtime_error, public PlanningNativeError<InvalidVariantGetPath> {
public:
    InvalidVariantGetPath(std::string path, std::string function_name)
        : std::runtime_error("INVALID_VARIANT_GET_PATH: " + function_name + ": " + path),
          path(std::move(path)), function_name(std::move(function_name)) {}
    const std::string path, function_name;
    const char *condition() const { return "INVALID_VARIANT_GET_PATH"; }
    std::map<std::string, std::string> parameters() const { return {{"path", path}, {"functionName", "`" + function_name + "`"}}; }
};
std::vector<VariantPathSegment> get_parsed_path(const std::string &, const std::string &function_name);
} // namespace lemo::catalyst::variant
namespace lemo::catalyst {
inline variant::InvalidVariantGetPath NativeQualification<variant::InvalidVariantGetPath>::prepare(variant::InvalidVariantGetPath value) { return value; }
}
