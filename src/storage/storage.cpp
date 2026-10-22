#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs.hpp"
#include <cstdlib>
#include <stdexcept>

namespace cspark {
namespace {
std::string env(const char *name) { const auto value = std::getenv(name); return value ? value : ""; }
}
void validate_s3_uri(const std::string &uri) {
    const auto slash = uri.find('/', 5);
    if (uri.rfind("s3://", 0) != 0 || slash == std::string::npos || slash == 5 || slash + 1 == uri.size() ||
        uri.size() > 16384 || uri.find_first_of("?#[*\\\r\n") != std::string::npos || uri.find('\0') != std::string::npos)
        throw std::invalid_argument("expected exact s3://bucket/key without query or glob");
    const auto bucket = uri.substr(5, slash - 5);
    if (bucket.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789.-") != std::string::npos)
        throw std::invalid_argument("invalid S3 bucket name");
}
void validate_object_uri(const std::string &uri) {
    if (uri.rfind("hdfs://", 0) == 0) validate_hdfs_uri(uri);
    else validate_s3_uri(uri);
}
void configure_httpfs(DuckDBExecutor &executor, const std::filesystem::path &directory) {
    const auto location = directory.empty() ? std::filesystem::path(env("CSPARK_EXTENSION_DIRECTORY")) : directory;
    if (location.empty()) throw std::runtime_error("remote reads require CSPARK_EXTENSION_DIRECTORY on each process");
    executor.initialize_shared("httpfs", [&] {
        executor.query("LOAD " + sql_string((location / "httpfs.duckdb_extension").string()));
    });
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
