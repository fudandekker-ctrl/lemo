// Apache Spark 4.0.1 functionResources.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/catalog/function_resources.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include <codecvt>
#include <locale>
namespace lemo::catalyst {
FunctionResourceType function_resource_type_from_string(const std::string &text) {
    auto name = text;
    for (char &c : name) if (c >= 'A' && c <= 'Z') c = char(c - 'A' + 'a');
    if (name == "jar") return FunctionResourceType::JAR;
    if (name == "file") return FunctionResourceType::FILE;
    if (name == "archive") return FunctionResourceType::ARCHIVE;
    throw AnalysisException("_LEGACY_ERROR_TEMP_1079", "", {{"resourceType", text}}, CurrentOrigin::get(), "resource type not supported");
}
std::string function_resource_type_name(FunctionResourceType type) {
    switch (type) {
    case FunctionResourceType::JAR: return "jar";
    case FunctionResourceType::FILE: return "file";
    case FunctionResourceType::ARCHIVE: return "archive";
    }
    throw std::invalid_argument("unknown function resource type");
}
std::u16string function_resource_utf16(const std::string &text) {
    std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> codec;
    auto result = codec.from_bytes(text);
    if (codec.converted() != text.size()) throw std::invalid_argument("incomplete UTF-8 function resource");
    return result;
}
std::string function_resource_utf8(const std::u16string &text) {
    std::wstring_convert<std::codecvt_utf8_utf16<char16_t>, char16_t> codec;
    auto result = codec.to_bytes(text);
    if (codec.converted() != text.size()) throw std::invalid_argument("incomplete UTF-16 function resource");
    return result;
}
FunctionResource FunctionResource::from_utf8(FunctionResourceType type, const std::string &text) {
    return {type, function_resource_utf16(text)};
}
std::string FunctionResource::uri_utf8() const { return function_resource_utf8(uri); }
PlanningBorrow<const DummyFunctionResourceLoader> DummyFunctionResourceLoader::instance() {
    auto access = CurrentAccess::get();
    return access.host_service<DummyFunctionResourceLoader>("catalog.dummy_function_resource_loader", [](PlanningOwnerAccess &current) {
        return NodeFactory<DummyFunctionResourceLoader>::make(current);
    });
}
void DummyFunctionResourceLoader::load_resource(const FunctionResource &) const {
    throw UnsupportedAnalysisPath("DummyFunctionResourceLoader.loadResource");
}
} // namespace lemo::catalyst
