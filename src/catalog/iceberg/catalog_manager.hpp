#pragma once
#include <filesystem>
#include <map>
#include <string>
#include <vector>
namespace cspark::metadata {
// Adapted management model: Apache Doris CatalogMgr at 96abadcc8fd3887847b45ee3858e5e8e62907af8.
// Durable ID index is authoritative; the name index is rebuilt on load. No FE/Env dependency.
struct CatalogObject {
    std::string id, name;
    int64_t configuration_version = 1;
    bool managed = true;
};
struct NamespaceObject {
    CatalogObject catalog;
    std::string name;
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

  private:
    std::filesystem::path database_;
    std::map<std::string, CatalogObject> by_id_;
    std::map<std::string, std::string> by_name_;
    void reload();
};
} // namespace cspark::metadata
