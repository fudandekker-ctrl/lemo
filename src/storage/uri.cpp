#include "lemo/common/environment.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/storage/hdfs.hpp"
#include <stdexcept>
#include <cstdlib>

namespace lemo {
std::string query_result_storage_root() {
    const auto env=[](const char *name){const auto value=lemo::get_environment(name);return std::string(value?value:"");};
    auto mode=env("LEMO_STORAGE_RESULT_MODE");
    if(mode.empty())mode="local";
    auto root=env("LEMO_STORAGE_RESULT_ROOT_URI");
    if(mode!="local" && mode!="cluster")throw std::invalid_argument("LEMO_STORAGE_RESULT_MODE requires local or cluster");
    if(mode=="local") {
        if(!root.empty())throw std::invalid_argument("LEMO_STORAGE_RESULT_ROOT_URI requires cluster storage mode");
        return {};
    }
    if(!root.empty() && root.back()=='/')root.pop_back();
    if(root.rfind("s3://",0)==0)validate_s3_uri(root+"/result.parquet");
    else if(root.rfind("hdfs://",0)==0)validate_hdfs_uri(root+"/result.parquet");
    else throw std::invalid_argument("cluster storage requires LEMO_STORAGE_RESULT_ROOT_URI=s3://... or hdfs://...");
    return root;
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
    if (uri.rfind("file://", 0) == 0) {
        if (uri.rfind("file:///", 0) != 0 || uri.size() <= 8 || uri.size() > 16384 ||
            uri.find_first_of("%?#[*\\\r\n") != std::string::npos || uri.find('\0') != std::string::npos)
            throw std::invalid_argument("expected exact file:///absolute/path without host, escapes or glob");
    }
    else if (uri.rfind("hdfs://", 0) == 0) validate_hdfs_uri(uri);
    else validate_s3_uri(uri);
}
} // namespace lemo
