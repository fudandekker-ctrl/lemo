#include "cspark/storage/immutable_file.hpp"
#include <array>
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "sha256.hpp"

namespace cspark {
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
struct File {
    int fd;
    ~File() { if (fd >= 0) ::close(fd); }
};
bool unchanged(const struct stat &before, const struct stat &after) {
#ifdef __APPLE__
    const auto bm = before.st_mtimespec, am = after.st_mtimespec;
    const auto bc = before.st_ctimespec, ac = after.st_ctimespec;
#else
    const auto bm = before.st_mtim, am = after.st_mtim;
    const auto bc = before.st_ctim, ac = after.st_ctim;
#endif
    return before.st_dev == after.st_dev && before.st_ino == after.st_ino && before.st_size == after.st_size &&
        bm.tv_sec == am.tv_sec && bm.tv_nsec == am.tv_nsec && bc.tv_sec == ac.tv_sec && bc.tv_nsec == ac.tv_nsec;
}
}
FileFingerprint fingerprint_bytes(std::string_view bytes) {
    detail::Sha256 digest;
    // Bound updates for platform hash APIs with narrower length arguments.
    for (size_t offset = 0; offset < bytes.size();) {
        const auto count = std::min<size_t>(65536, bytes.size() - offset);
        digest.update(bytes.data() + offset, count); offset += count;
    }
    return {static_cast<uint64_t>(bytes.size()), detail::finish_hex(digest)};
}
FileFingerprint fingerprint_local_file(const std::filesystem::path &path) {
    return fingerprint_local_file(path, {});
}
FileFingerprint fingerprint_local_file(const std::filesystem::path &path,
                                      const std::function<void()> &check_cancelled) {
    if (check_cancelled) check_cancelled();
    require(path.string().find('\0') == std::string::npos, "invalid fingerprint path");
    File file{::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
    require(file.fd >= 0, "cannot open file for fingerprint");
    struct stat before {}, after {}, named {};
    require(::fstat(file.fd, &before) == 0 && S_ISREG(before.st_mode) && before.st_size >= 0,
        "fingerprint requires regular file");
    detail::Sha256 digest;
    std::array<char, 65536> buffer {};
    uint64_t bytes = 0;
    while (true) {
        ssize_t count;
        do {
            if (check_cancelled) check_cancelled();
            count = ::read(file.fd, buffer.data(), buffer.size());
        } while (count < 0 && errno == EINTR);
        require(count >= 0, "fingerprint read failed");
        if (!count) break;
        bytes += static_cast<uint64_t>(count);
        require(bytes <= static_cast<uint64_t>(before.st_size), "file grew during fingerprint");
        digest.update(buffer.data(), static_cast<size_t>(count));
    }
    require(::fstat(file.fd, &after) == 0 && ::lstat(path.c_str(), &named) == 0 && S_ISREG(named.st_mode) &&
        unchanged(before, after) && unchanged(after, named) && bytes == static_cast<uint64_t>(before.st_size),
        "file changed during fingerprint");
    if (check_cancelled) check_cancelled();
    return {bytes, detail::finish_hex(digest)};
}
} // namespace cspark
