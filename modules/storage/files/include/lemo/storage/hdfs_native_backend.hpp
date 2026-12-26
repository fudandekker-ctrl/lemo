#pragma once
#include "lemo/storage/hdfs.hpp"
#include <vector>

namespace lemo {
namespace hdfs_detail {
struct Status {
    uint64_t bytes = 0, modified = 0;
    std::string file_id;
    bool operator==(const Status &other) const {
        return bytes == other.bytes && modified == other.modified && file_id == other.file_id;
    }
};
}
class HdfsReadBackend {
public:
    virtual ~HdfsReadBackend() = default;
    virtual hdfs_detail::Status stat(const std::string &uri) = 0;
    // Exact positional read into caller-owned memory. Keep the buffer alive
    // through completion and discard its contents if the call fails.
    virtual void read_range(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) = 0;
    virtual void request_stop() noexcept = 0;
    virtual HdfsReadStats stats() const noexcept = 0;
};
class HdfsNativeBackend : public HdfsReadBackend {
public:
    virtual std::vector<std::string> directories(const std::string &uri) = 0;
    virtual bool closed(const std::string &uri) = 0;
    virtual void remove(const std::string &uri) = 0;
};
bool hdfs_backend_uses_webhdfs();
enum class HdfsNativeScope { Scan, Warehouse };
// Only task-scoped readers cache handles. Warehouse readers live across
// operations and reopen objects after checking their current identity.
std::unique_ptr<HdfsNativeBackend> native_hdfs_backend(
    std::string endpoint, std::string authority, const std::string &user, HdfsNativeScope scope = HdfsNativeScope::Scan);
}
