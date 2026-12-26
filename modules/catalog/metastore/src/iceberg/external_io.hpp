#pragma once
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/storage/hdfs_native_backend.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/uri.hpp"
#include <iceberg/arrow/arrow_io_internal.h>
#include <nlohmann/json.hpp>
#include <algorithm>
#include <cstring>
#include <filesystem>
#include <functional>
#include <mutex>

namespace lemo::metadata {
// A scan owns its connections. Only JSON and Avro metadata enter this adapter.
// Parquet remains a fixed URI consumed by Workers.
class ExternalIcebergIO final : public iceberg::FileIO {
    struct Stream final : iceberg::SeekableInputStream {
        explicit Stream(std::shared_ptr<const std::string> bytes) : bytes_(std::move(bytes)) {}
        iceberg::Result<int64_t> Position() const override { return offset_; }
        iceberg::Status Seek(int64_t offset) override {
            if (offset < 0 || uint64_t(offset) > bytes_->size()) return iceberg::IOError("invalid metadata seek");
            offset_ = offset;
            return {};
        }
        iceberg::Result<int64_t> Read(std::span<std::byte> out) override {
            auto count = std::min(out.size(), bytes_->size() - offset_);
            if (count) std::memcpy(out.data(), bytes_->data() + offset_, count);
            offset_ += count;
            return count;
        }
        iceberg::Status ReadFully(int64_t offset, std::span<std::byte> out) override {
            if (offset < 0 || uint64_t(offset) > bytes_->size() || out.size() > bytes_->size() - offset)
                return iceberg::IOError("short metadata read");
            if (!out.empty()) std::memcpy(out.data(), bytes_->data() + offset, out.size());
            return {};
        }
        iceberg::Status Close() override { return {}; }
        std::shared_ptr<const std::string> bytes_;
        size_t offset_ = 0;
    };
    struct Input final : iceberg::InputFile {
        Input(std::string uri, std::string bytes)
            : uri_(std::move(uri)), bytes_(std::make_shared<const std::string>(std::move(bytes))) {}
        std::string_view location() const override { return uri_; }
        iceberg::Result<int64_t> Size() const override { return bytes_->size(); }
        iceberg::Result<std::unique_ptr<iceberg::SeekableInputStream>> Open() override {
            return std::unique_ptr<iceberg::SeekableInputStream>(new Stream(bytes_));
        }
        std::string uri_;
        std::shared_ptr<const std::string> bytes_;
    };
    std::string root_;
    std::shared_ptr<iceberg::FileIO> local_;
    std::unique_ptr<WebHdfsReader> web_;
    std::unique_ptr<HdfsNativeBackend> native_;
    std::mutex mutex_;
    static std::string env(const char *key) {
        auto value = get_environment(key);
        return value ? value : "";
    }
    hdfs_detail::Status status(const std::string &uri) {
        if (native_) return native_->stat(uri);
        std::string missing;
        const auto status = web_->status_json(uri, &missing);
        if (status.empty()) {
            const auto error = nlohmann::json::parse(missing, nullptr, false);
            if (error.is_object() && error.contains("RemoteException") &&
                error.at("RemoteException").is_object() &&
                error.at("RemoteException").value("javaClassName", "") == "java.io.FileNotFoundException")
                throw HdfsObjectNotFound();
            throw MetadataError(MetadataErrorCode::IO, "unconfirmed external HDFS object absence");
        }
        const auto doc = nlohmann::json::parse(status);
        const auto &info = doc.at("FileStatus");
        if (info.at("type") != "FILE" || !info.at("length").is_number_unsigned() ||
            !info.at("modificationTime").is_number_unsigned())
            throw MetadataError(MetadataErrorCode::IO, "invalid external HDFS FileStatus");
        return {info.at("length").get<uint64_t>(), info.at("modificationTime").get<uint64_t>(),
                info.contains("fileId") ? info.at("fileId").dump() : ""};
    }
  public:
    explicit ExternalIcebergIO(std::string root) : root_(std::move(root)) {
        if (root_.starts_with("hdfs://")) {
            validate_hdfs_uri(root_);
            const auto authority = env("LEMO_STORAGE_HDFS_AUTHORITY");
            if (!root_.starts_with("hdfs://" + authority + "/"))
                throw MetadataError(MetadataErrorCode::Validation, "external HDFS authority mismatch");
            const auto user = env("LEMO_STORAGE_HDFS_USER");
            if (hdfs_backend_uses_webhdfs())
                web_ = std::make_unique<WebHdfsReader>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"), authority, user);
            else
                native_ = native_hdfs_backend(env("LEMO_STORAGE_HDFS_RPC_ENDPOINT"), authority, user, HdfsNativeScope::Warehouse);
        } else if (root_.starts_with("s3://")) {
            validate_s3_uri(root_);
        } else {
            local_ = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
        }
    }
    std::string resolve(std::string path) const {
        namespace fs = std::filesystem;
        if (local_) {
            if (path.starts_with("file:///")) path.erase(0, 7);
            else if (path.starts_with("file:/") && !path.starts_with("file://")) path.erase(0, 5);
            const fs::path file(path);
            if (!file.is_absolute() || path.find('\0') != path.npos || file.lexically_normal() != file ||
                fs::weakly_canonical(file) != file)
                throw MetadataError(MetadataErrorCode::Validation, "invalid external local file or symlink");
        } else {
            validate_object_uri(path);
            if (path.find("/../") != path.npos || path.find("/./") != path.npos ||
                path.find('%') != path.npos || path.ends_with("/..") || path.ends_with("/."))
                throw MetadataError(MetadataErrorCode::Validation, "invalid external object path");
        }
        if (!path.starts_with(root_ + "/"))
            throw MetadataError(MetadataErrorCode::Validation, "external object outside table");
        return path;
    }
    std::vector<std::string> directories(const std::string &uri) {
        if (native_) return native_->directories(uri);
        const auto doc = nlohmann::json::parse(web_->listing_json(uri));
        const auto &entries = doc.at("FileStatuses").at("FileStatus");
        if (!entries.is_array()) throw MetadataError(MetadataErrorCode::IO, "invalid HDFS listing");
        std::vector<std::string> result;
        for (const auto &entry : entries)
            if (entry.at("type") == "DIRECTORY") result.push_back(entry.at("pathSuffix").get<std::string>());
        return result;
    }
    bool exists(const std::string &path) {
        if (local_) return std::filesystem::is_regular_file(path);
        try { (void)status(resolve(path)); return true; }
        catch (const HdfsObjectNotFound &) { return false; }
    }
    std::string read(const std::string &path) {
        std::lock_guard lock(mutex_);
        const auto uri = resolve(path);
        const bool s3 = uri.starts_with("s3://");
        const auto identity = s3 ? inspect_s3_object(uri) : S3ObjectIdentity{};
        const auto hdfs = s3 ? hdfs_detail::Status{} : status(uri);
        const auto size = s3 ? identity.bytes : hdfs.bytes;
        if (!size || size > 64 * 1024 * 1024) throw MetadataError(MetadataErrorCode::IO, "invalid external metadata size");
        std::string result;
        result.reserve(size);
        while (result.size() < size) {
            const size_t offset = result.size();
            const auto length = std::min<size_t>(size - offset, 8 * 1024 * 1024);
            if (s3) result += read_s3_object_range(uri, identity, offset, length);
            else if (web_) result += web_->read_range(uri, offset, length);
            else {
                result.resize(offset + length);
                native_->read_range(uri, offset, result.data() + offset, length);
            }
        }
        if (!s3 && !(status(uri) == hdfs)) throw MetadataError(MetadataErrorCode::IO, "external metadata changed during read");
        return result;
    }
    iceberg::Result<std::unique_ptr<iceberg::InputFile>> NewInputFile(std::string path) override {
        try {
            if (local_) return local_->NewInputFile(resolve(std::move(path)));
            return std::unique_ptr<iceberg::InputFile>(new Input(path, read(path)));
        } catch (const std::exception &e) {
            return iceberg::IOError(e.what());
        }
    }
    iceberg::Result<std::unique_ptr<iceberg::InputFile>> NewInputFile(std::string path, size_t) override {
        return NewInputFile(std::move(path));
    }
};
} // namespace lemo::metadata
