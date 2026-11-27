#pragma once
#include "lemo/storage/file_io.hpp"
#include <memory>
namespace lemo {
class DuckDBExecutor;
// Explicit native scan capability. File/metadata-only implementations do not
// need to declare an executor hook. The caller retains the same FileIO lifetime.
class DuckDBFileIO : public FileIO {
public:
    virtual void configure(DuckDBExecutor &executor) const = 0;
};
// LocalFileIO needs no setup. Other scan providers must explicitly implement
// DuckDBFileIO; metadata-only providers cannot silently skip required setup.
void configure_file_io_engine(const FileIO &, DuckDBExecutor &);
class S3FileIO final : public DuckDBFileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
    void configure(DuckDBExecutor &executor) const override;
};
// Owns process-local native read capabilities; keep alive through all scans using them.
// One namespace per instance. Only request_stop may run concurrently with use.
class HdfsFileIO final : public DuckDBFileIO {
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
