#pragma once
#include "cspark/storage/hdfs.hpp"
#include <duckdb/third_party/yyjson.hpp>
#include <memory>
#include <set>
#include <stdexcept>
namespace cspark { namespace hdfs_detail {
struct Status {
    uint64_t bytes = 0, modified = 0;
    std::string file_id;
    bool operator==(const Status &other) const { return bytes == other.bytes && modified == other.modified && file_id == other.file_id; }
};
inline Status stat(const WebHdfsReader &reader, const std::string &uri) {
    const auto require = [](bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("HDFS status: ") + message); };
        const auto json = reader.status_json(uri);
        using namespace duckdb_yyjson;
        std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> document(
            yyjson_read_opts(const_cast<char *>(json.data()), json.size(),
                YYJSON_READ_ALLOW_INF_AND_NAN | YYJSON_READ_ALLOW_TRAILING_COMMAS | YYJSON_READ_BIGNUM_AS_RAW,
                nullptr, nullptr),
            yyjson_doc_free);
        require(bool(document), "invalid FileStatus JSON");
        const auto object = [&](yyjson_val *value) {
            require(yyjson_is_obj(value), "invalid FileStatus object");
            std::set<std::string> keys;
            auto iterator = yyjson_obj_iter_with(value);
            while (auto key = yyjson_obj_iter_next(&iterator))
                require(keys.emplace(yyjson_get_str(key), yyjson_get_len(key)).second, "duplicate FileStatus field");
        };
        auto root = yyjson_doc_get_root(document.get());
        object(root);
        auto status = yyjson_obj_get(root, "FileStatus");
        object(status);
        auto type = yyjson_obj_get(status, "type");
        require(yyjson_is_str(type) && std::string(yyjson_get_str(type), yyjson_get_len(type)) == "FILE",
            "unsupported FileStatus type");
        const auto integer = [&](yyjson_val *value) {
            require(yyjson_is_int(value), "invalid FileStatus integer type");
            require(yyjson_is_uint(value) || yyjson_get_sint(value) >= 0, "negative FileStatus integer");
            const auto result = yyjson_get_uint(value);
            require(result <= INT64_MAX, "FileStatus integer overflow");
            return result;
        };
        Status result;
        result.bytes = integer(yyjson_obj_get(status, "length"));
        result.modified = integer(yyjson_obj_get(status, "modificationTime"));
        if (auto id = yyjson_obj_get(status, "fileId")) result.file_id = std::to_string(integer(id));
        return result;
}
}}
