// Apache Spark 4.0.1 catalog/interface.scala:123-128, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/function_identifier.hpp"
#include "lemo/catalyst/catalog/function_resources.hpp"
namespace lemo::catalyst {
class CatalogFunction final {
public:
    CatalogFunction(FunctionIdentifier identifier, std::string class_name, std::vector<FunctionResource> resources)
        : identifier(std::move(identifier)), class_name(std::move(class_name)), resources(std::move(resources)) {}
    const FunctionIdentifier identifier;
    const std::string class_name;
    const std::vector<FunctionResource> resources;
    bool is_user_defined_function() const;
    CatalogFunction with_identifier(FunctionIdentifier name) const { return CatalogFunction(std::move(name), class_name, resources); }
    bool operator==(const CatalogFunction &other) const {
        return identifier == other.identifier && class_name == other.class_name && resources == other.resources;
    }
};
} // namespace lemo::catalyst
