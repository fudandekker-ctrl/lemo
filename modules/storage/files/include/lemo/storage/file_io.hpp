#pragma once
#include <filesystem>
#include <stdexcept>
#include <string>

namespace lemo {
class IcebergManifestScanLimit : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Metadata and durable data access are distinct from ephemeral Shuffle transport.
class FileIO {
public:
    virtual ~FileIO() = default;
    virtual std::string read_metadata(const std::string &uri) const = 0;
    // Durable, normalized identity for plans, deduplication and reference indexes.
    virtual std::string canonical_uri(const std::string &uri) const = 0;
    // Process-local read location only; never persist this result.
    virtual std::string scan_location(const std::string &uri) const = 0;
};
class LocalFileIO final : public FileIO {
public:
    std::string read_metadata(const std::string &uri) const override;
    std::filesystem::path local_path(const std::string &uri) const;
    std::string canonical_uri(const std::string &uri) const override;
    std::string scan_location(const std::string &uri) const override;
};
} // namespace lemo
