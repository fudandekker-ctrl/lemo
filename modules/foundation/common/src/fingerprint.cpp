#include "lemo/common/fingerprint.hpp"
#include <array>
#include <algorithm>
#include <cerrno>
#include <optional>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "lemo/common/detail/sha256.hpp"

namespace lemo {
struct FingerprintStream::Impl {
    detail::Sha256 digest;
    uint64_t bytes = 0;
    bool finished = false;
};
FingerprintStream::FingerprintStream() : impl_(std::make_unique<Impl>()) {}
FingerprintStream::~FingerprintStream() = default;
void FingerprintStream::append(const void *data, size_t bytes) {
    if (impl_->finished || bytes > UINT64_MAX - impl_->bytes || (bytes && !data))
        throw std::invalid_argument("invalid fingerprint stream append");
    auto input = static_cast<const char *>(data);
    for (size_t offset = 0; offset < bytes;) {
        const auto count = std::min<size_t>(65536, bytes-offset);
        impl_->digest.update(input+offset,count); offset += count;
    }
    impl_->bytes += bytes;
}
FileFingerprint FingerprintStream::finish() {
    if (impl_->finished) throw std::logic_error("fingerprint stream already finished");
    impl_->finished = true;
    return {impl_->bytes,detail::finish_hex(impl_->digest)};
}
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
static FileFingerprint fingerprint_file(const std::filesystem::path &path, uint64_t offset,
                                       std::optional<uint64_t> length, const std::function<void()> &check_cancelled,
                                       const std::function<void(std::string_view)> &observe = {}) {
    if (check_cancelled) check_cancelled();
    require(path.string().find('\0') == std::string::npos, "invalid fingerprint path");
    File file{::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
    require(file.fd >= 0, "cannot open file for fingerprint");
    struct stat before {}, after {}, named {};
    require(::fstat(file.fd, &before) == 0 && S_ISREG(before.st_mode) && before.st_size >= 0,
        "fingerprint requires regular file");
    const auto size = static_cast<uint64_t>(before.st_size);
    require(offset <= size && (!length || *length <= size - offset), "fingerprint segment outside file");
    require(::lseek(file.fd, static_cast<off_t>(offset), SEEK_SET) >= 0, "cannot seek fingerprint segment");
    const auto expected = length.value_or(size);
    detail::Sha256 digest;
    std::array<char, 65536> buffer {};
    uint64_t bytes = 0;
    while (bytes < expected || !length) {
        ssize_t count;
        do {
            if (check_cancelled) check_cancelled();
            const auto wanted = length ? std::min<uint64_t>(buffer.size(), expected - bytes) : buffer.size();
            count = ::read(file.fd, buffer.data(), static_cast<size_t>(wanted));
        } while (count < 0 && errno == EINTR);
        require(count >= 0, "fingerprint read failed");
        if (!count) break;
        bytes += static_cast<uint64_t>(count);
        require(bytes <= expected, "file grew during fingerprint");
        digest.update(buffer.data(), static_cast<size_t>(count));
        if (observe) observe(std::string_view(buffer.data(), static_cast<size_t>(count)));
    }
    if (!(::fstat(file.fd, &after) == 0 && ::lstat(path.c_str(), &named) == 0 && S_ISREG(named.st_mode) &&
        unchanged(before, after) && unchanged(after, named) && bytes == expected))
        throw FileChangedDuringFingerprint();
    if (check_cancelled) check_cancelled();
    return {bytes, detail::finish_hex(digest)};
}
FileFingerprint fingerprint_local_file(const std::filesystem::path &path,
                                      const std::function<void()> &check_cancelled) {
    return fingerprint_file(path, 0, {}, check_cancelled);
}
FileFingerprint fingerprint_local_segment(const std::filesystem::path &path, uint64_t offset, uint64_t bytes,
                                         const std::function<void()> &check_cancelled,
                                         const std::function<void(std::string_view)> &observe) {
    return fingerprint_file(path, offset, bytes, check_cancelled, observe);
}
FileFingerprint fingerprint_local_segments(const std::filesystem::path &path,const std::vector<FileSegment> &parts,
        const std::function<void()> &check, const std::function<void(std::string_view)> &observe) {
    if(check)check();
    require(path.string().find('\0')==std::string::npos,"invalid fingerprint path");
    File file{::open(path.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK)};
    require(file.fd>=0,"cannot open segmented fingerprint file");
    struct stat before{},after{},named{};
    require(::fstat(file.fd,&before)==0 && S_ISREG(before.st_mode) && before.st_size>=0,"fingerprint requires regular file");
    const auto expected=validate_file_segments(parts,static_cast<uint64_t>(before.st_size));
    FingerprintStream digest;std::array<char,65536> buffer{};
    for(const auto &part:parts) {
        require(::lseek(file.fd,static_cast<off_t>(part.offset),SEEK_SET)>=0,"cannot seek fingerprint segment");
        uint64_t remaining=part.bytes;
        while(remaining) {
            ssize_t count;
            do {if(check)check();count=::read(file.fd,buffer.data(),std::min<uint64_t>(remaining,buffer.size()));}
            while(count<0 && errno==EINTR);
            require(count>0,"short segmented fingerprint read");
            digest.append(buffer.data(),static_cast<size_t>(count));remaining-=static_cast<uint64_t>(count);
            if (observe) observe(std::string_view(buffer.data(), static_cast<size_t>(count)));
        }
    }
    require(::fstat(file.fd,&after)==0 && ::lstat(path.c_str(),&named)==0 && S_ISREG(named.st_mode) &&
        unchanged(before,after) && unchanged(after,named),"file changed during fingerprint");
    if(check)check();auto result=digest.finish();require(result.bytes==expected,"segmented fingerprint coverage differs");return result;
}
} // namespace lemo
