#pragma once
#include "cspark/catalog/metadata_client.hpp"
#include <optional>
namespace cspark::metadata {
// Source-independent directory/object access. No transaction or execution API.
class CatalogProvider {
  public:
    virtual ~CatalogProvider() = default;
    virtual std::vector<MetadataCatalog> catalogs() const = 0;
    virtual MetadataCatalogDescription catalog(const std::string &) const = 0;
    virtual std::vector<MetadataNamespace> namespaces(const std::string &) const = 0;
    virtual MetadataNamespace database(const std::string &, const std::string &) const = 0;
    virtual std::vector<MetadataTable> tables(const std::string &, const std::string &) const = 0;
    virtual bool exists(const MetadataTable &) const = 0;
    virtual MetadataTableDescription table(const MetadataTable &, const std::string &version = "") const = 0;
    virtual MetadataTableDescription table_layout(const MetadataTable &, const std::string &version) const = 0;
    virtual void manage(const std::string &operation, const std::string &action,
                        const std::string &catalog, const std::string &ns, const MetadataProperties &) = 0;
    virtual bool external(const std::string &) const { return false; }
    virtual void attach(const std::string &, const std::string &, const std::string &, const std::string &) {
        throw MetadataError(MetadataErrorCode::Unsupported, "external catalogs unsupported");
    }
    virtual void detach(const std::string &, const std::string &) {
        throw MetadataError(MetadataErrorCode::Unsupported, "external catalogs unsupported");
    }
    virtual void refresh(const std::string &) const {
        throw MetadataError(MetadataErrorCode::Unsupported, "refresh unsupported");
    }
    // Preserve the historical raw v1 commands; new clients use operation IDs.
    virtual void legacy_manage(const std::string &action, const std::string &, const std::string &) = 0;
};
// Returns nullopt only for v1 requests owned by the existing transaction backend.
std::optional<std::string> dispatch_metadata(CatalogProvider &, int version, const std::string &verb,
                                             std::istream &);
} // namespace cspark::metadata
