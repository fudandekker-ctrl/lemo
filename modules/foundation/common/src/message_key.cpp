#include "lemo/common/message_key.hpp"
#include <cerrno>
#include <fcntl.h>
#include <stdexcept>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __APPLE__
#include <CommonCrypto/CommonHMAC.h>
#include <CommonCrypto/CommonRandom.h>
#include <sys/random.h>
#include <string.h>
#else
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#endif

namespace lemo {
namespace {
void erase(std::array<unsigned char, 32> &key) {
    volatile unsigned char *p = key.data();
    for (size_t i = 0; i < key.size(); ++i) p[i] = 0;
}
}
MessageKey::MessageKey(const char *path) {
    struct File {
        int fd;
        ~File() { if (fd >= 0) ::close(fd); }
    } file{::open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
    struct stat info{};
    if (file.fd < 0 || ::fstat(file.fd, &info) || !S_ISREG(info.st_mode) ||
        (info.st_mode & 0077) || info.st_size != static_cast<off_t>(key_.size()))
        throw std::invalid_argument("expected private 32-byte message key file");
    size_t pos = 0;
    while (pos < key_.size()) {
        const auto n = ::read(file.fd, key_.data() + pos, key_.size() - pos);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            erase(key_);
            throw std::runtime_error("cannot read message key");
        }
        pos += static_cast<size_t>(n);
    }
}
MessageKey::~MessageKey() { erase(key_); }

std::string MessageKey::nonce() {
    std::string value(32, '\0');
#ifdef __APPLE__
    if (CCRandomGenerateBytes(value.data(), value.size()) != kCCSuccess)
#else
    if (RAND_bytes(reinterpret_cast<unsigned char *>(value.data()), value.size()) != 1)
#endif
        throw std::runtime_error("cannot generate message nonce");
    return value;
}

std::string MessageKey::sign(std::initializer_list<std::string_view> fields) const {
    std::string data;
    for (const auto field : fields) {
        data += std::to_string(field.size());
        data += ':';
        data.append(field);
    }
    unsigned char tag[32];
#ifdef __APPLE__
    CCHmac(kCCHmacAlgSHA256, key_.data(), key_.size(), data.data(), data.size(), tag);
#else
    if (!HMAC(EVP_sha256(), key_.data(), key_.size(), reinterpret_cast<const unsigned char *>(data.data()),
              data.size(), tag, nullptr))
        throw std::runtime_error("cannot authenticate message");
#endif
    return {reinterpret_cast<const char *>(tag), sizeof(tag)};
}

bool MessageKey::verify(std::string_view tag, std::initializer_list<std::string_view> fields) const {
    if (tag.size() != 32) return false;
    const auto expected = sign(fields);
#ifdef __APPLE__
    return timingsafe_bcmp(tag.data(), expected.data(), tag.size()) == 0;
#else
    return CRYPTO_memcmp(tag.data(), expected.data(), tag.size()) == 0;
#endif
}
} // namespace lemo
