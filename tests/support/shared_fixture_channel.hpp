#pragma once

#include <cerrno>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

namespace lemo::test {

inline std::string fixture_json_string(const std::string &value) {
    std::string result = "\"";
    const char hex[] = "0123456789abcdef";
    for (unsigned char ch : value) {
        if (ch == '\\' || ch == '"') { result += '\\'; result += char(ch); }
        else if (ch < 32) {
            result += "\\u00"; result += hex[ch >> 4]; result += hex[ch & 15];
        } else result += char(ch);
    }
    return result + '"';
}

// The private JSON-line envelope is shared with the Python fixture host. Only
// canonical case/shutdown requests are accepted; stdout remains test output.
class SharedFixtureChannel {
public:
    explicit SharedFixtureChannel(int fd) : fd_(fd) {
#ifdef SO_NOSIGPIPE
        int enabled = 1;
        setsockopt(fd_, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
    }
    ~SharedFixtureChannel() { if (fd_ >= 0) ::close(fd_); }
    SharedFixtureChannel(const SharedFixtureChannel &) = delete;
    SharedFixtureChannel &operator=(const SharedFixtureChannel &) = delete;
    void send(const std::string &message) {
        const auto line = message + '\n';
        size_t offset = 0;
        while (offset < line.size()) {
#ifdef MSG_NOSIGNAL
            const auto count = ::send(fd_, line.data() + offset, line.size() - offset, MSG_NOSIGNAL);
#else
            const auto count = ::send(fd_, line.data() + offset, line.size() - offset, 0);
#endif
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) throw std::runtime_error("shared fixture response failed");
            offset += size_t(count);
        }
    }
    std::string receive() {
        std::string line;
        char ch;
        while (line.size() < 4096) {
            const auto count = ::recv(fd_, &ch, 1, 0);
            if (count < 0 && errno == EINTR) continue;
            if (count != 1) throw std::runtime_error("shared fixture owner disconnected");
            if (ch == '\n') return line;
            line += ch;
        }
        throw std::runtime_error("shared fixture request exceeds envelope limit");
    }
private:
    int fd_;
};

inline bool shared_it_case(const std::string &name) {
    const char *path = std::getenv("LEMO_IT_SHARED_SOCKET");
    if (!path) return false;
    const char *cases = std::getenv("LEMO_IT_SHARED_CASES");
    if (!cases || std::string(cases).find("|" + name + "|") == std::string::npos) return false;
    const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("shared IT client socket failed");
    SharedFixtureChannel peer(fd);
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    const std::string socket_path(path);
    if (socket_path.size() >= sizeof(address.sun_path)) throw std::runtime_error("shared IT socket path too long");
    socket_path.copy(address.sun_path, socket_path.size());
    if (::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0)
        throw std::runtime_error("shared IT fixture is unavailable");
    peer.send("{\"case\": " + fixture_json_string(name) + "}");
    if (peer.receive() != "{\"status\": \"passed\"}")
        throw std::runtime_error("shared IT failed; see shared environment worker.log");
    return true;
}

} // namespace lemo::test
