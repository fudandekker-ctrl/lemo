#pragma once
#include "hdfs_status.hpp"
namespace cspark {
// Private transport boundary: plans and DuckDB handles retain logical identity.
class HdfsReadBackend {
public:
    virtual ~HdfsReadBackend() = default;
    virtual hdfs_detail::Status stat(const std::string &uri) = 0;
    virtual std::string read_range(const std::string &uri, uint64_t offset, uint64_t length) = 0;
    virtual void request_stop() noexcept = 0;
    virtual HdfsReadStats stats() const noexcept = 0;
};
std::unique_ptr<HdfsReadBackend> web_hdfs_backend(WebHdfsReader reader);
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend();
}
