#include "lemo/storage/file_io.hpp"
#include <fstream>
namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("scan planner: ") + message); }
}
fs::path LocalFileIO::local_path(const std::string &uri) const {
    require(!uri.empty() && uri.find('\0') == std::string::npos, "invalid URI");
    std::string value = uri;
    if (value.rfind("file://", 0) == 0) value = value.substr(7);
    require(value.find("://") == std::string::npos, "local FileIO does not support remote URI");
    const fs::path path(value);
    require(path.is_absolute() && path == path.lexically_normal(), "expected normalized absolute local path");
    return path;
}
std::string LocalFileIO::read_metadata(const std::string &uri) const {
    const auto path = local_path(uri);
    const auto size = fs::file_size(path);
    require(size > 0, "empty metadata file");
    if (size > 8 * 1024 * 1024)
        throw IcebergManifestScanLimit("scan planner: metadata exceeds 8 MiB");
    std::ifstream in(path, std::ios::binary); require(bool(in), "cannot open metadata");
    std::string result(size, '\0'); in.read(result.data(), static_cast<std::streamsize>(size));
    require(in.gcount() == static_cast<std::streamsize>(size) && in.peek() == EOF, "metadata changed while reading");
    return result;
}
std::string LocalFileIO::canonical_uri(const std::string &uri) const { return local_path(uri).string(); }
std::string LocalFileIO::scan_location(const std::string &uri) const { return canonical_uri(uri); }
} // namespace lemo
