#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs.hpp"
#include "cspark/storage/hdfs_files.hpp"
#include "hdfs_read_backend.hpp"
#include "cspark/storage/uri.hpp"
#include <cstdlib>
#include <stdexcept>

namespace cspark {
namespace {
std::string env(const char *name) { const auto value = std::getenv(name); return value ? value : ""; }
}
struct StorageScanSession::Impl {
    std::shared_ptr<HdfsReadSession> hdfs;
    std::atomic<bool> stopped{false};
    Impl(DuckDBExecutor &executor, const std::filesystem::path &temporary,
        const std::vector<std::string> &uris) {
        (void)temporary;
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
StorageScanSession::StorageScanSession(DuckDBExecutor &executor, const std::filesystem::path &temporary,
    const std::vector<std::string> &uris) : impl_(std::make_unique<Impl>(executor, temporary, uris)) {}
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
        value.status_ns, value.range_ns, value.range_bytes};
}
std::string query_result_storage_root() {
    auto mode=env("CSPARK_STORAGE_MODE");
    if(mode.empty())mode="local";
    auto root=env("CSPARK_RESULT_ROOT");
    if(mode!="local" && mode!="cluster")throw std::invalid_argument("CSPARK_STORAGE_MODE requires local or cluster");
    if(mode=="local") {
        if(!root.empty())throw std::invalid_argument("CSPARK_RESULT_ROOT requires cluster storage mode");
        return {};
    }
    if(!root.empty() && root.back()=='/')root.pop_back();
    if(root.rfind("s3://",0)==0)validate_s3_uri(root+"/result.parquet");
    else if(root.rfind("hdfs://",0)==0)validate_hdfs_uri(root+"/result.parquet");
    else throw std::invalid_argument("cluster storage requires CSPARK_RESULT_ROOT=s3://... or hdfs://...");
    return root;
}
void configure_httpfs(DuckDBExecutor &executor, const std::filesystem::path &directory) {
    // httpfs is linked into the pinned cancellation-aware DuckDB dependency.
    // LOAD by name activates that built-in extension without network installation.
    (void)directory;
    executor.initialize_shared("httpfs", [&] { executor.query("LOAD httpfs"); });
}
void configure_s3(DuckDBExecutor &executor, const std::filesystem::path &directory) {
    configure_httpfs(executor, directory);
    const auto key = env("AWS_ACCESS_KEY_ID"), secret = env("AWS_SECRET_ACCESS_KEY");
    if (key.empty() != secret.empty()) throw std::runtime_error("S3 credential pair incomplete");
    auto ssl = env("CSPARK_S3_USE_SSL"), style = env("CSPARK_S3_URL_STYLE");
    if (ssl.empty()) ssl = "true";
    if (style.empty()) style = "vhost";
    if ((ssl != "true" && ssl != "false") || (style != "path" && style != "vhost"))
        throw std::runtime_error("invalid S3 SSL or URL style setting");
    auto region = env("AWS_REGION"); if (region.empty()) region = "us-east-1";
    std::string sql = "CREATE OR REPLACE SECRET cspark_s3 (TYPE s3, KEY_ID " + sql_string(key) +
        ", SECRET " + sql_string(secret) + ", REGION " + sql_string(region) + ", URL_STYLE " + sql_string(style) + ", USE_SSL " + ssl;
    const auto token = env("AWS_SESSION_TOKEN"), endpoint = env("CSPARK_S3_ENDPOINT");
    if (!token.empty()) sql += ", SESSION_TOKEN " + sql_string(token);
    if (!endpoint.empty()) sql += ", ENDPOINT " + sql_string(endpoint);
    sql += ")";
    try { executor.initialize_shared("cspark-s3-secret", [&] { executor.query(sql); }); }
    catch (...) { throw std::runtime_error("S3 credential configuration failed (details redacted)"); }
}
} // namespace cspark
