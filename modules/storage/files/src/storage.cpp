#include "lemo/common/environment.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/storage/hdfs.hpp"
#include "lemo/storage/hdfs_files.hpp"
#include "hdfs_read_backend.hpp"
#include "lemo/storage/uri.hpp"
#include <cstdlib>
#include <stdexcept>

namespace lemo {
namespace {
std::string env(const char *name) { const auto value = lemo::get_environment(name); return value ? value : ""; }
}
struct StorageScanSession::Impl {
    std::shared_ptr<HdfsReadSession> hdfs;
    std::atomic<bool> stopped{false};
    Impl(DuckDBExecutor &executor, const std::vector<std::string> &uris) {
        bool s3 = false, remote_hdfs = false;
        for (const auto &uri : uris) {
            if (uri.rfind("file://", 0) == 0 && !std::filesystem::is_regular_file(uri.substr(7)))
                throw std::runtime_error("shared local input missing: " + uri.substr(7));
            s3 |= uri.rfind("s3://", 0) == 0;
            remote_hdfs |= uri.rfind("hdfs://", 0) == 0;
        }
        if (s3) configure_s3(executor);

        if (remote_hdfs) {
            hdfs = std::make_shared<HdfsReadSession>();
            hdfs->configure(executor);
        }
    }
};
StorageScanSession::StorageScanSession(DuckDBExecutor &executor,
    const std::vector<std::string> &uris) : impl_(std::make_unique<Impl>(executor, uris)) {}
StorageScanSession::~StorageScanSession() = default;
void StorageScanSession::request_stop() {
    impl_->stopped = true;
    if (impl_->hdfs) impl_->hdfs->request_stop();
}
std::string StorageScanSession::location(const std::string &uri) {
    if (impl_->stopped) throw Cancelled();
    if (uri.rfind("hdfs://", 0) == 0) {
        if (!impl_->hdfs) throw std::invalid_argument("HDFS source not prepared by scan session");
        return impl_->hdfs->location(uri);
    }
    return uri.rfind("file://", 0) == 0 ? uri.substr(7) : uri;
}
std::optional<ScanReadStats> StorageScanSession::read_stats() const {
    if (!impl_->hdfs) return {};
    const auto value = impl_->hdfs->stats();
    return ScanReadStats{value.status_requests, value.range_requests, value.failed_requests,
        value.status_ns, value.range_ns, value.range_bytes,
        value.range_connect_ns, value.range_open_ns, value.range_lock_ns, value.range_read_ns,
        value.range_wait_ns, value.range_waits, value.range_limit, value.range_peak};
}
void configure_httpfs(DuckDBExecutor &executor) {
    // httpfs is linked into the pinned cancellation-aware DuckDB dependency.
    // LOAD by name activates that built-in extension without network installation.
    executor.initialize_shared("httpfs", [&] { executor.query("LOAD httpfs"); });
}
void configure_s3(DuckDBExecutor &executor) {
    configure_httpfs(executor);
    const auto key = env("AWS_ACCESS_KEY_ID"), secret = env("AWS_SECRET_ACCESS_KEY");
    if (key.empty() != secret.empty()) throw std::runtime_error("S3 credential pair incomplete");
    auto ssl = env("LEMO_STORAGE_S3_SSL_ENABLED"), style = env("LEMO_STORAGE_S3_URL_STYLE");
    if (ssl.empty()) ssl = "true";
    if (style.empty()) style = "vhost";
    if ((ssl != "true" && ssl != "false") || (style != "path" && style != "vhost"))
        throw std::runtime_error("invalid S3 SSL or URL style setting");
    auto region = env("AWS_REGION"); if (region.empty()) region = "us-east-1";
    std::string sql = "CREATE OR REPLACE SECRET lemo_s3 (TYPE s3, KEY_ID " + sql_string(key) +
        ", SECRET " + sql_string(secret) + ", REGION " + sql_string(region) + ", URL_STYLE " + sql_string(style) + ", USE_SSL " + ssl;
    const auto token = env("AWS_SESSION_TOKEN"), endpoint = env("LEMO_STORAGE_S3_ENDPOINT");
    if (!token.empty()) sql += ", SESSION_TOKEN " + sql_string(token);
    if (!endpoint.empty()) sql += ", ENDPOINT " + sql_string(endpoint);
    sql += ")";
    try { executor.initialize_shared("lemo-s3-secret", [&] { executor.query(sql); }); }
    catch (...) { throw std::runtime_error("S3 credential configuration failed (details redacted)"); }
}
} // namespace lemo
