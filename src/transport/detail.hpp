#pragma once
#include <functional>
#include <filesystem>
#include "cspark/transport/endpoint.hpp"
#include "cspark/common/wire_text.hpp"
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
#include <iomanip>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <sys/resource.h>
#include <sys/file.h>
#include <thread>
#include <unistd.h>


namespace cspark::transport_detail {
constexpr uint64_t metadata_limit = 8 * 1024 * 1024;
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

std::string rpc(const Endpoint &endpoint, int timeout_ms, uint8_t command, const std::string &value);

inline std::string session_request(const std::string &session, const std::string &payload) {
    std::ostringstream out;
    out << std::quoted(session) << '\n' << payload;
    return out.str();
}
} // namespace cspark::transport_detail
