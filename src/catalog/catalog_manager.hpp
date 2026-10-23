#pragma once
#include <filesystem>
#include <map>
#include <string>
#include <vector>
#include <stdexcept>
namespace cspark::metadata {
// Adapted management model: Apache Doris CatalogMgr at 96abadcc8fd3887847b45ee3858e5e8e62907af8.
// Durable ID index is authoritative; the name index is rebuilt on load. No FE/Env dependency.
class CatalogStorageError : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
class ManagementUnknown : public std::runtime_error {
  public:
    using std::runtime_error::runtime_error;
};
struct CatalogObject {
    std::string id, name;
    int64_t configuration_version = 1;
    bool managed = true;
};
struct NamespaceObject {
    CatalogObject catalog;
    std::string name;
    std::map<std::string, std::string> properties;
};
struct TableObject {
    NamespaceObject ns;
    std::string id, name;
};
class CatalogManager {
  public:
    explicit CatalogManager(std::filesystem::path database);
    CatalogObject get(const std::string &) const;
    std::vector<CatalogObject> list() const;
    CatalogObject create(const std::string &, bool managed = true);
    void rename(const std::string &, const std::string &);
    void drop(const std::string &);
    std::vector<NamespaceObject> namespaces(const std::string &) const;
    NamespaceObject describe_namespace(const std::string &, const std::string &) const;
    // Atomic mutation + immutable success receipt; false means parameter conflict.
    bool manage(const std::string &operation, const std::string &payload, const std::string &verb,
                const std::string &catalog, const std::string &ns,
                const std::map<std::string, std::string> &properties);


  private:
    std::filesystem::path database_;
    std::map<std::string, CatalogObject> by_id_;
    std::map<std::string, std::string> by_name_;
    void reload();
};
} // namespace cspark::metadata
