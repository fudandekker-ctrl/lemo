#include "lemo/storage/file_io.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include <fstream>
#include <optional>
#include <string_view>
#include <unistd.h>

namespace lemo {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("scan planner: ") + message); }
std::optional<std::string_view> bytes_at(duckdb_vector vector, idx_t row) {
    const auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) return {};
    auto data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return std::string_view(duckdb_string_t_data(&data[row]), duckdb_string_t_length(data[row]));
}
std::string text(duckdb_data_chunk chunk, idx_t column, idx_t row) {
    const auto value = bytes_at(duckdb_data_chunk_get_vector(chunk, column), row);
    require(value.has_value(), "missing metadata field");
    return std::string(*value);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto name = (fs::temp_directory_path() / "lemo-iceberg-XXXXXX").string();
        require(mkdtemp(name.data()) != nullptr, "temporary directory failed"); path = name;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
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
void S3FileIO::configure(DuckDBExecutor &executor) const { configure_s3(executor); }
std::string S3FileIO::canonical_uri(const std::string &uri) const { validate_s3_uri(uri); return uri; }
std::string S3FileIO::scan_location(const std::string &uri) const { return canonical_uri(uri); }
std::string S3FileIO::read_metadata(const std::string &uri) const {
    validate_s3_uri(uri);
    Temporary temporary; DuckDBExecutor executor((temporary.path / "spill").string()); configure(executor);
    std::string result;
    executor.query("SELECT content FROM read_text(" + sql_string(uri) + ") WHERE size > 0 AND size <= 8388608",
        [&](duckdb_data_chunk chunk) {
            require(duckdb_data_chunk_get_size(chunk) == 1 && result.empty(), "expected one metadata object");
            result = text(chunk, 0, 0); return true;
        });
    require(!result.empty() && result.size() <= 8388608, "metadata size outside 1..8 MiB");
    return result;
}
} // namespace lemo
