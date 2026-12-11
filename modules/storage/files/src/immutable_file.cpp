#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/managed_buffer.hpp"
#include <array>
#include <chrono>
#include <optional>
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <random>
#include <string>
#include <system_error>
#include <sys/stat.h>
#include <unistd.h>

namespace lemo {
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
static LocalFileReceipt publish(const std::filesystem::path &source,
                               const std::filesystem::path &destination, const std::string_view *payload,
                               const ManagedBuffer *managed, PublicationTimings *timings) {
    if (!destination.is_absolute() || destination.lexically_normal() != destination ||
        !destination.has_filename() || destination.string().find('\0') != std::string::npos ||
        source.string().find('\0') != std::string::npos)
        throw std::invalid_argument("immutable destination requires normalized absolute file path");
    std::optional<Descriptor> input;
    uint64_t expected_bytes;
    if (payload) expected_bytes = payload->size();
    else if (managed) expected_bytes = managed->size();
    else {
        input.emplace(::open(source.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC));
        struct stat initial {};
        if (::fstat(input->get(), &initial) < 0) fail("stat immutable source");
        if (!S_ISREG(initial.st_mode) || initial.st_size < 0)
            throw std::invalid_argument("immutable source must be a regular file");
        expected_bytes = static_cast<uint64_t>(initial.st_size);
    }
    Descriptor directory(::open(destination.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    TemporaryName temporary{directory.get(), {}};
    std::random_device random;
    int staging = -1;
    for (int attempt = 0; attempt < 32; ++attempt) {
        const auto candidate = ".lemo-publish-" + std::to_string(random()) + "-" + std::to_string(random());
        staging = ::openat(directory.get(), candidate.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (staging >= 0) { temporary.name = candidate; break; }
        if (errno != EEXIST) fail("create immutable staging file");
    }
    Descriptor output(staging);
    std::array<char, 65536> buffer {};
    uint64_t bytes = 0;
    while (true) {
        ssize_t count;
        if (payload) {
            count = static_cast<ssize_t>(std::min<uint64_t>(buffer.size(), expected_bytes-bytes));
            if (count) std::copy_n(payload->data()+bytes, count, buffer.data());
        } else if (managed) {
            count = static_cast<ssize_t>(std::min<uint64_t>(buffer.size(), expected_bytes-bytes));
            if (count) managed->read(bytes, buffer.data(), static_cast<uint64_t>(count));
        } else {
            do { count = ::read(input->get(), buffer.data(), buffer.size()); } while (count < 0 && errno == EINTR);
        }
        if (count < 0) fail("read immutable source");
        if (!count) break;
        bytes += static_cast<uint64_t>(count);
        if (bytes > expected_bytes)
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
    if (bytes != expected_bytes)
        throw std::runtime_error("immutable source changed during copy");
    if (::fchmod(output.get(), 0444) < 0) fail("protect immutable staging file");
    const auto file_begin = std::chrono::steady_clock::now();
    sync_file(output.get());
    if (timings) timings->file_sync_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-file_begin).count();
    // linkat atomically fails if any destination entry already exists (including symlinks).
    if (::linkat(directory.get(), temporary.name.c_str(), directory.get(), destination.filename().c_str(), 0) < 0)
        fail("publish immutable file without replacement");
    if (::unlinkat(directory.get(), temporary.name.c_str(), 0) < 0)
        throw PublicationUncertain("immutable file visible; staging cleanup failed, reconcile publication");
    temporary.name.clear();
    const auto directory_begin = std::chrono::steady_clock::now();
    try { sync_file(directory.get()); }
    catch (const std::exception &) {
        throw PublicationUncertain("immutable file visible; directory sync failed, reconcile publication");
    }
    if (timings) timings->directory_sync_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-directory_begin).count();
    return {destination, bytes};
}
LocalFileReceipt publish_local_file(const std::filesystem::path &source,
                                   const std::filesystem::path &destination, PublicationTimings *timings) {
    return publish(source, destination, nullptr, nullptr, timings);
}
LocalFileReceipt publish_local_bytes(std::string_view bytes,
                                    const std::filesystem::path &destination, PublicationTimings *timings) {
    return publish({}, destination, &bytes, nullptr, timings);
}
LocalFileReceipt publish_local_buffer(const ManagedBuffer &buffer, const std::filesystem::path &destination) {
    return publish({}, destination, nullptr, &buffer, nullptr);
}
LocalFileReceipt adopt_local_file(const std::filesystem::path &source,
                                 const std::filesystem::path &destination) {
    for (const auto &path : {source, destination}) {
        if (!path.is_absolute() || path.lexically_normal() != path || !path.has_filename() ||
            path.string().find('\0') != std::string::npos)
            throw std::invalid_argument("immutable adoption requires normalized absolute file paths");
    }
    if (source == destination) throw std::invalid_argument("immutable adoption requires distinct paths");
    Descriptor origin(::open(source.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    Descriptor target(::open(destination.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    Descriptor input(::openat(origin.get(), source.filename().c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC));
    struct stat initial {}, current {}, directory {};
    if (::fstat(input.get(), &initial) < 0 || ::fstat(target.get(), &directory) < 0) fail("stat adoption source/destination");
    if (!S_ISREG(initial.st_mode) || initial.st_size < 0 || initial.st_nlink != 1)
        throw std::invalid_argument("immutable adoption requires an exclusively owned regular file");
    if (initial.st_dev != directory.st_dev)
        throw std::invalid_argument("immutable adoption requires the same filesystem");
    if (::fstatat(origin.get(), source.filename().c_str(), &current, AT_SYMLINK_NOFOLLOW) < 0)
        fail("stat adoption source name");
    if (!S_ISREG(current.st_mode) || current.st_dev != initial.st_dev || current.st_ino != initial.st_ino ||
        current.st_size != initial.st_size || current.st_nlink != 1)
        throw std::runtime_error("immutable adoption source changed");
    if (::fchmod(input.get(), 0444) < 0) fail("protect adopted immutable file");
    sync_file(input.get());
    // The caller owns both namespaces; linkat provides portable no-replace
    // publication. The old name is retained until the new directory is durable.
    if (::linkat(origin.get(), source.filename().c_str(), target.get(), destination.filename().c_str(), 0) < 0)
        fail("adopt immutable file without replacement");
    try {
        sync_file(target.get());
        if (::unlinkat(origin.get(), source.filename().c_str(), 0) < 0) fail("remove adopted source name");
        sync_file(origin.get());
    } catch (const std::exception &) {
        throw PublicationUncertain("adopted immutable file visible; source cleanup/directory sync uncertain, reconcile publication");
    }
    return {destination, static_cast<uint64_t>(initial.st_size)};
}
} // namespace lemo
