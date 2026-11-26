// Apache Spark 4.0.1 catalog/functionResources.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <string>
namespace lemo::catalyst {
enum class FunctionResourceType { JAR, FILE, ARCHIVE };
FunctionResourceType function_resource_type_from_string(const std::string &);
std::string function_resource_type_name(FunctionResourceType);
// Spark resource URIs are Java strings. Keep UTF-16 code units so catalog
// property chunks can split a surrogate pair exactly as String.grouped does.
// Ordinary resource I/O converts at its adapter boundary, never while chunking.
struct FunctionResource final {
    FunctionResourceType resource_type;
    std::u16string uri;
    static FunctionResource from_utf8(FunctionResourceType, const std::string &);
    std::string uri_utf8() const;
    bool operator==(const FunctionResource &other) const { return resource_type == other.resource_type && uri == other.uri; }
};
std::u16string function_resource_utf16(const std::string &);
std::string function_resource_utf8(const std::u16string &);
class FunctionResourceLoader : public execution::PlanningHeapObject {
protected:
    explicit FunctionResourceLoader(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual void load_resource(const FunctionResource &) const = 0;
};
class DummyFunctionResourceLoader final : public FunctionResourceLoader {
    struct GCArgs {};
    friend struct NodeFactory<DummyFunctionResourceLoader>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    DummyFunctionResourceLoader(PlanningOwnerAccess &access, GCArgs &&) noexcept : FunctionResourceLoader(access) {}
    static PlanningBorrow<const DummyFunctionResourceLoader> instance();
    void load_resource(const FunctionResource &) const override;
};
} // namespace lemo::catalyst
