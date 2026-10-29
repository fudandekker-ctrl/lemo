#pragma once
#include <functional>
#include "cspark/transport/endpoint.hpp"
#include "cspark/common/wire_text.hpp"
#include <arpa/inet.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cctype>
#include <condition_variable>
#include <chrono>
#include <cstring>
#include <cstdlib>
#include <deque>
#include <fcntl.h>
#include <fstream>
#include <filesystem>
#include <iomanip>
#include <map>
#include <mutex>
#include <netdb.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <random>
#include <set>
#include <sstream>
#include <sys/socket.h>
#include <sys/resource.h>
#include <sys/file.h>
#include <thread>
#include <unistd.h>


namespace cspark::transport_detail {
constexpr uint64_t metadata_limit = 8 * 1024 * 1024;
constexpr const char *reuse_probe = "CSPARK_RPC_REUSE 1";
constexpr uint8_t health_command = 1, file_command = 4, stats_command = 5, service_command = 6, process_command = 18;

inline std::string token() {
    std::random_device random;
    std::ostringstream out;
    for (int i = 0; i < 4; ++i) out << std::hex << std::setw(8) << std::setfill('0') << random();
    return out.str();
}

using wire_text::valid_key;
using wire_text::require;
using wire_text::integer;
using wire_text::quoted;
using wire_text::finish;

struct Socket {
    int fd = -1;
    explicit Socket(int value = -1) : fd(value) { if (fd >= 0) fcntl(fd, F_SETFD, FD_CLOEXEC); }
    ~Socket() { if (fd >= 0) close(fd); }
    Socket(const Socket &) = delete;
    Socket &operator=(const Socket &) = delete;
    Socket(Socket &&other) noexcept : fd(other.fd) { other.fd = -1; }
};

inline void configure(int fd, int timeout_ms) {
    // Frame headers and bodies are separate writes on pooled connections.
    // Avoid Nagle/delayed-ACK stalls for small request and response frames.
    int no_delay = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &no_delay, sizeof(no_delay));
    timeval timeout{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &no_delay, sizeof(no_delay));
#ifdef SO_NOSIGPIPE
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
}

inline void send_all(int fd, const void *data, size_t size) {
    auto bytes = static_cast<const char *>(data);
    while (size) {
#ifdef MSG_NOSIGNAL
        auto written = send(fd, bytes, size, MSG_NOSIGNAL);
#else
        auto written = send(fd, bytes, size, 0);
#endif
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) throw NetworkError("socket write failed: " + std::string(std::strerror(errno)));
        bytes += written;
        size -= static_cast<size_t>(written);
    }
}

inline void receive(int fd, void *data, size_t size) {
    auto bytes = static_cast<char *>(data);
    while (size) {
        auto count = recv(fd, bytes, size, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw NetworkError("socket read failed/timeout or peer closed");
        bytes += count;
        size -= static_cast<size_t>(count);
    }
}

inline void header(int fd, uint8_t code, uint64_t length) {
    unsigned char bytes[13] = {'C', 'S', 'P', '1', code};
    for (int i = 0; i < 8; ++i) bytes[5 + i] = static_cast<unsigned char>(length >> (56 - i * 8));
    send_all(fd, bytes, sizeof(bytes));
}

inline std::pair<uint8_t, uint64_t> read_header(int fd) {
    unsigned char bytes[13];
    receive(fd, bytes, sizeof(bytes));
    require(std::memcmp(bytes, "CSP1", 4) == 0, "unsupported frame");
    uint64_t size = 0;
    for (int i = 0; i < 8; ++i) size = (size << 8) | bytes[5 + i];
    return {bytes[4], size};
}

inline std::string body(int fd, uint64_t size) {
    require(size <= metadata_limit, "metadata too large");
    std::string value(static_cast<size_t>(size), '\0');
    receive(fd, value.data(), value.size());
    return value;
}

inline Socket connect_to(const Endpoint &endpoint, int timeout_ms) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo *addresses = nullptr;
    const auto port = std::to_string(endpoint.port);
    if (getaddrinfo(endpoint.host.c_str(), port.c_str(), &hints, &addresses)) throw NetworkError("cannot resolve " + endpoint.str());
    struct FreeAddress { addrinfo *ptr; ~FreeAddress() { freeaddrinfo(ptr); } } cleanup{addresses};
    int last_error = 0;
    for (auto address = addresses; address; address = address->ai_next) {
        Socket socket(::socket(address->ai_family, SOCK_STREAM, 0));
        if (socket.fd < 0) { last_error = errno; continue; }
        fcntl(socket.fd, F_SETFL, O_NONBLOCK);
        int status = ::connect(socket.fd, address->ai_addr, address->ai_addrlen);
        if (status < 0 && errno == EINPROGRESS) {
            pollfd event{socket.fd, POLLOUT, 0};
            do { status = poll(&event, 1, timeout_ms); } while (status < 0 && errno == EINTR);
            if (status <= 0) { last_error = status == 0 ? ETIMEDOUT : errno; continue; }
            int error = 0;
            socklen_t length = sizeof(error);
            if (getsockopt(socket.fd, SOL_SOCKET, SO_ERROR, &error, &length)) { last_error = errno; continue; }
            if (error) { last_error = error; continue; }
        } else if (status < 0) { last_error = errno; continue; }
        fcntl(socket.fd, F_SETFL, 0);
        configure(socket.fd, timeout_ms);
        return socket;
    }
    throw NetworkError("cannot connect to " + endpoint.str() + " (errno=" + std::to_string(last_error) + ": " + std::strerror(last_error) + ")");
}

inline void request(int fd, uint8_t command, const std::string &value) {
    require(value.size() <= metadata_limit, "metadata too large");
    header(fd, command, value.size());
    send_all(fd, value.data(), value.size());
}

std::string rpc(const Endpoint &endpoint, int timeout_ms, uint8_t command, const std::string &value);
void download(const Endpoint &endpoint, int timeout_ms, const std::string &key, uint64_t bytes,
    const std::filesystem::path &destination, const std::function<void()> &check_cancelled);

inline std::string session_request(const std::string &session, const std::string &payload) {
    std::ostringstream out;
    out << std::quoted(session) << '\n' << payload;
    return out.str();
}
} // namespace cspark::transport_detail
