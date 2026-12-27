#pragma once
#include "pg_gateway_runtime.hpp"
#ifdef __APPLE__
#include <CommonCrypto/CommonCryptor.h>
#include <CommonCrypto/CommonHMAC.h>
#include <CommonCrypto/CommonRandom.h>
#include <sys/random.h>
#else
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/rand.h>
#endif

namespace lemo::pg_detail {
// Versioned, authenticated metadata only. Keep the login verifiers and
// projection SQL out of transport diagnostics and Catalog plaintext.
class ProjectionEnvelope {
    unsigned char keys_[64]{};
    std::string mac(const std::string &message) const {
        unsigned char result[32];
#ifdef __APPLE__
        CCHmac(kCCHmacAlgSHA256, keys_ + 32, 32, message.data(), message.size(), result);
#else
        require(HMAC(EVP_sha256(), keys_ + 32, 32,
                reinterpret_cast<const unsigned char *>(message.data()), message.size(), result, nullptr),
                "PG projection authentication failed");
#endif
        return {reinterpret_cast<char *>(result), sizeof(result)};
    }
    std::string crypt(bool encrypt, const std::string &iv, const std::string &input) const {
        std::string output(input.size() + 16, '\0');
#ifdef __APPLE__
        size_t size = 0;
        require(CCCrypt(encrypt ? kCCEncrypt : kCCDecrypt, kCCAlgorithmAES, kCCOptionPKCS7Padding,
                        keys_, 32, iv.data(), input.data(), input.size(), output.data(), output.size(), &size)
                == kCCSuccess, "PG projection cipher failed");
        output.resize(size);
#else
        std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> ctx(EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free);
        auto *dest = reinterpret_cast<unsigned char *>(output.data());
        int size = 0, tail = 0;
        require(ctx && EVP_CipherInit_ex(ctx.get(), EVP_aes_256_cbc(), nullptr, keys_,
                        reinterpret_cast<const unsigned char *>(iv.data()), encrypt) == 1 &&
                EVP_CipherUpdate(ctx.get(), dest, &size, reinterpret_cast<const unsigned char *>(input.data()),
                                 static_cast<int>(input.size())) == 1 &&
                EVP_CipherFinal_ex(ctx.get(), dest + size, &tail) == 1, "PG projection cipher failed");
        output.resize(size + tail);
#endif
        return output;
    }
public:
    explicit ProjectionEnvelope(const char *path) {
        std::ifstream file(path, std::ios::binary);
        require(file.read(reinterpret_cast<char *>(keys_), sizeof(keys_)) && file.peek() == EOF,
                "missing PG projection key");
    }
    std::string seal(const std::string &revision, const std::string &sql) const {
        require(!sql.empty() && sql.size() <= 4 * 1024 * 1024 - 64, "PG projection exceeds limit");
        std::string iv(16, '\0');
#ifdef __APPLE__
        require(CCRandomGenerateBytes(iv.data(), iv.size()) == kCCSuccess, "PG projection randomness unavailable");
#else
        require(RAND_bytes(reinterpret_cast<unsigned char *>(iv.data()), iv.size()) == 1, "PG projection randomness unavailable");
#endif
        auto payload = iv + crypt(true, iv, sql);
        return payload + mac("lemo-pg-v1/" + revision + payload);
    }
    std::string open(const std::string &revision, const std::string &data) const {
        require(revision.size() == 32 && data.size() >= 64, "invalid PG projection");
        const auto payload = data.substr(0, data.size() - 32);
        const auto expected = mac("lemo-pg-v1/" + revision + payload);
        const auto *actual = data.data() + payload.size();
#ifdef __APPLE__
        const auto difference = timingsafe_bcmp(actual, expected.data(), expected.size());
#else
        const auto difference = CRYPTO_memcmp(actual, expected.data(), expected.size());
#endif
        require(!difference, "PG projection authentication failed");
        return crypt(false, payload.substr(0, 16), payload.substr(16));
    }
};
} // namespace lemo::pg_detail
