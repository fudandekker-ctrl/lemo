#pragma once
#include "hdfs_status.hpp"
namespace cspark {
// Private transport boundary: plans and DuckDB handles retain logical identity.
class HdfsReadBackend {
public:
    virtual ~HdfsReadBackend() = default;
    virtual hdfs_detail::Status stat(const std::string &uri) = 0;
    // Exact positional read into caller-owned memory. The buffer must remain
    // alive until this call completes, including cancellation callback draining.
    // Its contents may be partial on failure and must not be consumed then.
    virtual void read_range(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) = 0;
    virtual void request_stop() noexcept = 0;
    virtual HdfsReadStats stats() const noexcept = 0;
};
std::unique_ptr<HdfsReadBackend> web_hdfs_backend(WebHdfsReader reader);
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend();
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend(std::string endpoint, std::string authority, std::string user);
}
