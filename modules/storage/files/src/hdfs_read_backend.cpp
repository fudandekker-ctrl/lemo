#include "lemo/common/environment.hpp"
#include "hdfs_read_backend.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include <cstdlib>
namespace lemo {
namespace {
std::string setting(const char *name) { auto value = lemo::get_environment(name); return value ? value : ""; }
class WebBackend final : public HdfsReadBackend {
public:
    explicit WebBackend(WebHdfsReader reader) : reader_(std::move(reader)) {}
    hdfs_detail::Status stat(const std::string &uri) override { return hdfs_detail::stat(reader_, uri); }
    void read_range(const std::string &uri, uint64_t offset, void *buffer, uint64_t length) override {
        reader_.read_range_into(uri, offset, buffer, length);
    }
    void request_stop() noexcept override { reader_.request_stop(); }
    HdfsReadStats stats() const noexcept override { return reader_.stats(); }
private:
    WebHdfsReader reader_;
};
}
std::unique_ptr<HdfsReadBackend> web_hdfs_backend(WebHdfsReader reader) { return std::make_unique<WebBackend>(std::move(reader)); }
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend() {
    return configured_hdfs_backend(setting("LEMO_STORAGE_HDFS_WEB_ENDPOINT"), setting("LEMO_STORAGE_HDFS_AUTHORITY"), setting("LEMO_STORAGE_HDFS_USER"));
}
std::unique_ptr<HdfsReadBackend> configured_hdfs_backend(std::string endpoint, std::string authority, std::string user) {
    if (hdfs_backend_uses_webhdfs()) return web_hdfs_backend(WebHdfsReader(
        std::move(endpoint), authority, user));
    return native_hdfs_backend(setting("LEMO_STORAGE_HDFS_RPC_ENDPOINT"), authority, user);
}
void read_hdfs_output(const std::string &uri,uint64_t size,uint64_t offset,void *data,uint64_t bytes) {
    auto reader=configured_hdfs_backend();
    if(reader->stat(uri).bytes!=size)throw std::runtime_error("HDFS candidate size changed");
    reader->read_range(uri,offset,data,bytes);
}
}
