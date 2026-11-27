#include "lemo/storage/file_io_engine.hpp"
#include <type_traits>
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::DuckDBExecutor>::value,
    "scan capability binding only declares the executor reference");
static_assert(std::is_base_of_v<lemo::FileIO, lemo::DuckDBFileIO> &&
    std::is_base_of_v<lemo::DuckDBFileIO, lemo::S3FileIO> &&
    std::is_base_of_v<lemo::DuckDBFileIO, lemo::HdfsFileIO>, "native providers declare the explicit scan capability");
class MetadataOnly final : public lemo::FileIO {
public:
    std::string read_metadata(const std::string &) const override { return "metadata"; }
    std::string canonical_uri(const std::string &uri) const override { return uri; }
    std::string scan_location(const std::string &uri) const override { return uri; }
};
int main() {
    auto volatile configure = &lemo::configure_file_io_engine;
    MetadataOnly metadata;
    return configure && metadata.read_metadata("uri") == "metadata" ? 0 : 1;
}
