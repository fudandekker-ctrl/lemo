#include "cspark/storage/uri.hpp"
#include "cspark/storage/hdfs.hpp"
#include <stdexcept>

namespace cspark {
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
    if (uri.rfind("file://", 0) == 0) {
        if (uri.rfind("file:///", 0) != 0 || uri.size() <= 8 || uri.size() > 16384 ||
            uri.find_first_of("%?#[*\\\r\n") != std::string::npos || uri.find('\0') != std::string::npos)
            throw std::invalid_argument("expected exact file:///absolute/path without host, escapes or glob");
    }
    else if (uri.rfind("hdfs://", 0) == 0) validate_hdfs_uri(uri);
    else validate_s3_uri(uri);
}
} // namespace cspark
