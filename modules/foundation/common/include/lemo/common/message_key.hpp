#pragma once
#include <array>
#include <initializer_list>
#include <memory>
#include <string>
#include <string_view>

namespace lemo {
// Fixed-size binary secret. Never pass the secret itself via argv or RPC.
class MessageKey final {
public:
    explicit MessageKey(const char *path);
    MessageKey(const MessageKey &) = delete;
    MessageKey &operator=(const MessageKey &) = delete;
    ~MessageKey();
    static std::string nonce();
    std::string sign(std::initializer_list<std::string_view>) const;
    bool verify(std::string_view, std::initializer_list<std::string_view>) const;
private:
    std::array<unsigned char, 32> key_{};
};
} // namespace lemo
