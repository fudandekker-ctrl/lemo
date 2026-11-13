#pragma once
#include "cspark/storage/hdfs.hpp"
#include <filesystem>
#include <memory>
#include <array>
#include <mutex>
namespace cspark::metadata {
// Table locations are URIs; the service database and staging remain local.
// Shared byte transport is rebuilt under the service's C++23 toolchain.
struct WarehouseIdentity { uint64_t bytes; std::string token; };
class Warehouse {
public:
    Warehouse(const std::filesystem::path &service_root, bool existing_catalog);
    std::shared_ptr<Warehouse> independent_reader(bool maintenance_cache = false) const;
    const std::string &location() const { return location_; }
    bool remote() const { return bool(hdfs_); }
    void check(const std::string &) const;
    bool exists(const std::string &) const;
    std::filesystem::path stage(const std::string &) const;
    std::filesystem::path read(const std::string &, uint64_t limit = 8 * 1024 * 1024) const;
    WarehouseIdentity inspect(const std::string &) const;
    std::string identity(const std::string &) const;
    bool closed(const std::string &) const;
    uint64_t size(const std::string &) const;
    std::string range(const std::string &, uint64_t, uint64_t) const;
    FileFingerprint fingerprint(const std::string &, uint64_t bytes) const;
    void publish(const std::string &, const std::filesystem::path &) const;
    void remove(const std::string &) const;
    bool remove_closed_upload_inode(const std::string &uri, const std::string &inode) const;
private:
    Warehouse() = default;
    std::filesystem::path root_;
    bool hdfs_closed(const std::string &uri) const;
    std::string location_;
    std::string cache_directory_ = "warehouse-cache";
    std::shared_ptr<std::array<std::mutex,64>> cache_locks_ = std::make_shared<std::array<std::mutex,64>>();
    std::unique_ptr<WebHdfsReader> hdfs_;
    std::pair<uint64_t, std::string> status(const std::string &) const;
};
}
