#include "cspark/storage/immutable_file.hpp"
#include <array>
#include <cerrno>
#include <fcntl.h>
#include <random>
#include <string>
#include <system_error>
#include <sys/stat.h>
#include <unistd.h>

namespace cspark {
namespace {
[[noreturn]] void fail(const char *operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}
class Descriptor {
public:
    explicit Descriptor(int value) : value_(value) { if (value < 0) fail("open immutable file"); }
    ~Descriptor() { ::close(value_); }
    Descriptor(const Descriptor &) = delete;
    Descriptor &operator=(const Descriptor &) = delete;
    int get() const { return value_; }
private:
    int value_;
};
struct TemporaryName {
    int directory;
    std::string name;
    ~TemporaryName() { if (!name.empty()) ::unlinkat(directory, name.c_str(), 0); }
};
void sync_file(int fd) {
    int result;
    do { result = ::fsync(fd); } while (result < 0 && errno == EINTR);
    if (result < 0) fail("sync immutable file");
}
}
LocalFileReceipt publish_local_file(const std::filesystem::path &source,
                                   const std::filesystem::path &destination) {
    if (!destination.is_absolute() || destination.lexically_normal() != destination ||
        !destination.has_filename() || destination.string().find('\0') != std::string::npos ||
        source.string().find('\0') != std::string::npos)
        throw std::invalid_argument("immutable destination requires normalized absolute file path");
    Descriptor input(::open(source.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC));
    struct stat initial {};
    if (::fstat(input.get(), &initial) < 0) fail("stat immutable source");
    if (!S_ISREG(initial.st_mode) || initial.st_size < 0)
        throw std::invalid_argument("immutable source must be a regular file");
    Descriptor directory(::open(destination.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    TemporaryName temporary{directory.get(), {}};
    std::random_device random;
    int staging = -1;
    for (int attempt = 0; attempt < 32; ++attempt) {
        const auto candidate = ".cspark-publish-" + std::to_string(random()) + "-" + std::to_string(random());
        staging = ::openat(directory.get(), candidate.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (staging >= 0) { temporary.name = candidate; break; }
        if (errno != EEXIST) fail("create immutable staging file");
    }
    Descriptor output(staging);
    std::array<char, 65536> buffer {};
    uint64_t bytes = 0;
    while (true) {
        ssize_t count;
        do { count = ::read(input.get(), buffer.data(), buffer.size()); } while (count < 0 && errno == EINTR);
        if (count < 0) fail("read immutable source");
        if (!count) break;
        bytes += static_cast<uint64_t>(count);
        if (bytes > static_cast<uint64_t>(initial.st_size))
            throw std::runtime_error("immutable source changed during copy");
        ssize_t offset = 0;
        while (offset < count) {
            const auto written = ::write(output.get(), buffer.data() + offset, static_cast<size_t>(count - offset));
            if (written < 0 && errno == EINTR) continue;
            if (written < 0) fail("write immutable staging file");
            if (!written) throw std::runtime_error("zero-length immutable file write");
            offset += written;
        }
    }
    if (bytes != static_cast<uint64_t>(initial.st_size))
        throw std::runtime_error("immutable source changed during copy");
    if (::fchmod(output.get(), 0444) < 0) fail("protect immutable staging file");
    sync_file(output.get());
    // linkat atomically fails if any destination entry already exists (including symlinks).
    if (::linkat(directory.get(), temporary.name.c_str(), directory.get(), destination.filename().c_str(), 0) < 0)
        fail("publish immutable file without replacement");
    if (::unlinkat(directory.get(), temporary.name.c_str(), 0) < 0)
        throw PublicationUncertain("immutable file visible; staging cleanup failed, reconcile publication");
    temporary.name.clear();
    try { sync_file(directory.get()); }
    catch (const std::exception &) {
        throw PublicationUncertain("immutable file visible; directory sync failed, reconcile publication");
    }
    return {destination, bytes};
}
} // namespace cspark
