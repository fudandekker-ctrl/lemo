#pragma once
#include <cstddef>
#include <stdexcept>
#include <string>
#include <array>
#ifdef __APPLE__
#include <CommonCrypto/CommonDigest.h>
#else
#include <openssl/evp.h>
#endif

namespace cspark { namespace detail {
struct Sha256 {
    static void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
#ifdef __APPLE__
    CC_SHA256_CTX context;
    Sha256() { check(CC_SHA256_Init(&context) == 1, "SHA-256 initialization failed"); }
    void update(const void *data, size_t size) { check(CC_SHA256_Update(&context, data, static_cast<CC_LONG>(size)) == 1, "SHA-256 update failed"); }
    void finish(unsigned char *bytes) { check(CC_SHA256_Final(bytes, &context) == 1, "SHA-256 finalization failed"); }
#else
    EVP_MD_CTX *context = EVP_MD_CTX_new();
    Sha256() {
        if (!context || EVP_DigestInit_ex(context, EVP_sha256(), nullptr) != 1) {
            EVP_MD_CTX_free(context); throw std::runtime_error("SHA-256 initialization failed");
        }
    }
    ~Sha256() { EVP_MD_CTX_free(context); }
    void update(const void *data, size_t size) { check(EVP_DigestUpdate(context, data, size) == 1, "SHA-256 update failed"); }
    void finish(unsigned char *bytes) {
        unsigned int size = 0;
        check(EVP_DigestFinal_ex(context, bytes, &size) == 1 && size == 32, "SHA-256 finalization failed");
    }
#endif
};
inline std::string finish_hex(Sha256 &digest) {
    std::array<unsigned char, 32> raw{}; digest.finish(raw.data());
    const char *hex = "0123456789abcdef";
    std::string result;
    for (auto byte : raw) { result += hex[byte >> 4]; result += hex[byte & 15]; }
    return result;
}
} }
