#include "cspark/table/scan.hpp"
#include "cspark/storage/hdfs_bridge.hpp"
#include "cspark/storage/storage.hpp"
#include <atomic>
#include <map>
#include <unistd.h>

namespace cspark {
namespace fs = std::filesystem;
namespace {
struct Temporary {
    fs::path path;
    Temporary() {
        auto pattern = (fs::temp_directory_path() / "cspark-hdfs-fileio-XXXXXX").string();
        if (!::mkdtemp(pattern.data())) throw std::runtime_error("cannot create HDFS FileIO directory");
        path = pattern;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
}
struct HdfsFileIO::Impl {
    fs::path extensions;
    std::string authority;
    Temporary temporary;
    HdfsRangeBridge bridge;
    std::map<std::string, std::string> locations;
    std::atomic<bool> stopped{false};
    Impl(fs::path directory, std::string endpoint, std::string name, std::string user)
        : extensions(std::move(directory)), authority(std::move(name)),
          bridge(WebHdfsReader(std::move(endpoint), authority, std::move(user)), temporary.path) {}
};
HdfsFileIO::HdfsFileIO(fs::path extensions, std::string endpoint, std::string authority, std::string user)
    : impl_(std::make_unique<Impl>(std::move(extensions), std::move(endpoint), std::move(authority), std::move(user))) {}
HdfsFileIO::~HdfsFileIO() = default;
std::string HdfsFileIO::canonical_uri(const std::string &uri) const {
    validate_hdfs_uri(uri);
    const auto prefix = "hdfs://" + impl_->authority + '/';
    if (uri.rfind(prefix, 0) != 0) throw std::invalid_argument("HDFS FileIO namespace mismatch");
    return uri;
}
std::string HdfsFileIO::scan_location(const std::string &uri) const {
    const auto identity = canonical_uri(uri);
    if (impl_->stopped) throw Cancelled();
    const auto found = impl_->locations.find(identity);
    if (found != impl_->locations.end()) return found->second;
    const auto location = impl_->bridge.location(identity);
    if (impl_->stopped) throw Cancelled();
    impl_->locations.emplace(identity, location);
    return location;
}
std::string HdfsFileIO::read_metadata(const std::string &uri) const {
    return impl_->bridge.read_metadata(canonical_uri(uri));
}
void HdfsFileIO::configure(DuckDBExecutor &executor) const {
    if (impl_->stopped) throw Cancelled();
    configure_httpfs(executor, impl_->extensions);
    executor.query("SET http_retries=0");
}
void HdfsFileIO::request_stop() {
    impl_->stopped = true;
    impl_->bridge.request_stop();
}
} // namespace cspark
