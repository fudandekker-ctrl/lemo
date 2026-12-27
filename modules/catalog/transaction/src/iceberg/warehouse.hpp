#pragma once
#include "lemo/storage/hdfs_native_backend.hpp"
#include "lemo/storage/s3_write.hpp"
#include <chrono>
#include <filesystem>
#include <memory>
#include <array>
#include <mutex>
#include <map>
#include <string_view>
#include <vector>
namespace lemo::metadata {
// Table locations are URIs; the service database and staging remain local.
// Shared byte transport is rebuilt under the service's C++23 toolchain.
struct WarehouseIdentity { uint64_t bytes; std::string token; };
// Shared by the foreground, independent readers and maintenance. The last
// reference to a staged path must outlive even a deferred InputFile::Open.
class WarehouseCache {
public:
    using File = std::shared_ptr<const std::filesystem::path>;
    using Clock = std::chrono::steady_clock;
    explicit WarehouseCache(const std::filesystem::path &root);
    File pin(bool maintenance, const std::string &uri);
    void sweep(Clock::time_point now, uint64_t budget = 256ULL * 1024 * 1024);
private:
    struct Entry {
        File path;
        Clock::time_point accessed;
    };
    std::filesystem::path directory_;
    std::mutex mutex_;
    std::map<std::filesystem::path, Entry> files_;
};

class Warehouse {
public:
    Warehouse(const std::filesystem::path &service_root, bool existing_catalog,
              const std::filesystem::path &instance = {});
    std::shared_ptr<Warehouse> independent_reader(bool maintenance_cache = false) const;
    const std::string &location() const { return location_; }
    bool remote() const { return s3_ || bool(hdfs_) || bool(native_hdfs_); }
    bool hdfs() const {return bool(hdfs_) || bool(native_hdfs_);}
    void check(const std::string &) const;
    bool exists(const std::string &) const;
    void sweep_cache() const;
    WarehouseCache::File stage(const std::string &) const;
    WarehouseCache::File read(const std::string &, uint64_t limit = 8 * 1024 * 1024) const;
    WarehouseIdentity inspect(const std::string &) const;
    std::string identity(const std::string &) const;
    bool closed(const std::string &) const;
    uint64_t size(const std::string &) const;
    std::string range(const std::string &, uint64_t, uint64_t) const;
    FileFingerprint fingerprint(const std::string &, uint64_t bytes) const;
    void publish(const std::string &, const std::filesystem::path &) const;
    void publish_bytes(const std::string &, std::string_view bytes) const;
    void remove(const std::string &) const;
    void remove_verified(const std::string &, const FileFingerprint &) const;
    std::string gc_namespace() const;
    void require_gc_namespace(std::string_view identity) const;
    void remove_committed_identity(const std::string &uri, std::string_view identity) const;
    void cleanup_lease_probe() const;
    bool remove_closed_upload_inode(const std::string &uri, const std::string &inode);
private:
    friend class WarehouseFixture;
    Warehouse() = default;
    std::filesystem::path root_;
    void recover_upload_lease(const std::string &alias);
    int run_lease_client(std::vector<std::string> args) const;
    std::string lease_client_, lease_rpc_;
    std::chrono::steady_clock::time_point next_lease_recovery_{};
    std::map<std::string, std::chrono::steady_clock::time_point> lease_retry_;
    std::map<std::string, std::pair<uint64_t, std::chrono::steady_clock::time_point>> lease_waiters_;
    uint64_t lease_ticket_ = 0;
    bool hdfs_closed(const std::string &uri) const;
    bool s3_ = false;
    std::string location_;
    bool maintenance_cache_ = false;
    std::shared_ptr<WarehouseCache> cache_;
    std::shared_ptr<std::array<std::mutex,64>> cache_locks_ = std::make_shared<std::array<std::mutex,64>>();
    std::shared_ptr<std::mutex> gc_namespace_mutex_ = std::make_shared<std::mutex>();
    std::unique_ptr<WebHdfsReader> hdfs_;
    std::unique_ptr<HdfsNativeBackend> native_hdfs_;
    std::string rpc_endpoint_, authority_, user_, hadoop_conf_;
    FileFingerprint remote_fingerprint(const std::string &uri, uint64_t bytes) const;
    void remove_remote(const std::string &uri) const;
    std::pair<uint64_t, std::string> status(const std::string &) const;
};
}
