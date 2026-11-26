#pragma once
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>

namespace lemo {
class IcebergManifestScanLimit : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
class DuckDBExecutor;
// Metadata and durable data access are distinct from ephemeral Shuffle transport.
class FileIO {
public:
    virtual ~FileIO() = default;
    virtual std::string read_metadata(const std::string &uri) const = 0;
    // Durable, normalized identity for plans, deduplication and reference indexes.
    virtual std::string canonical_uri(const std::string &uri) const = 0;
    // Process-local read location only; never persist this result.
    virtual std::string scan_location(const std::string &uri) const = 0;
    virtual void configure(DuckDBExecutor &executor) const = 0;
};
class LocalFileIO final : public FileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::filesystem::path local_path(const std::string &uri) const;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &) const override {};
};
class S3FileIO final : public FileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
};
// Owns process-local native read capabilities; keep alive through all scans using them.
// One namespace per instance. Only request_stop may run concurrently with use.
class HdfsFileIO final : public FileIO {
public:
    HdfsFileIO(std::string endpoint,
               std::string authority, std::string user = {});
    ~HdfsFileIO();
    HdfsFileIO(const HdfsFileIO &) = delete;
    HdfsFileIO &operator=(const HdfsFileIO &) = delete;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    std::string read_metadata(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
    void request_stop();
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
