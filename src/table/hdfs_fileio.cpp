#include "cspark/table/scan.hpp"
#include "cspark/storage/hdfs_files.hpp"
#include <atomic>

namespace cspark {
namespace fs = std::filesystem;
struct HdfsFileIO::Impl {
    std::string authority;
    HdfsReadSession files;
    std::atomic<bool> stopped{false};
    Impl(fs::path, std::string endpoint, std::string name, std::string user)
        : authority(std::move(name)),
          files(std::move(endpoint), authority, std::move(user)) {}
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
    const auto location = impl_->files.location(identity);
    if (impl_->stopped) throw Cancelled();
    return location;
}
std::string HdfsFileIO::read_metadata(const std::string &uri) const {
    return impl_->files.read_metadata(canonical_uri(uri));
}
void HdfsFileIO::configure(DuckDBExecutor &executor) const {
    if (impl_->stopped) throw Cancelled();
    impl_->files.configure(executor);
}
void HdfsFileIO::request_stop() {
    impl_->stopped = true;
    impl_->files.request_stop();
}
} // namespace cspark
