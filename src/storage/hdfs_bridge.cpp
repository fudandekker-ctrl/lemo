#include "cspark/storage/hdfs_bridge.hpp"
#include "cspark/executor/executor.hpp"
#include <arpa/inet.h>
#include <sys/socket.h>
#include <poll.h>
#include <unistd.h>
#include <fcntl.h>
#include <atomic>
#include <algorithm>
#include <charconv>
#include <cctype>
#include <cerrno>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <thread>

namespace cspark {
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("HDFS bridge: ") + message); }
uint64_t number(const std::string &value) {
    uint64_t result = 0;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    require(!value.empty() && parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && result <= INT64_MAX, "invalid integer");
    return result;
}
std::string text(duckdb_data_chunk chunk, idx_t col) {
    auto vector = duckdb_data_chunk_get_vector(chunk, col);
    auto valid = duckdb_vector_get_validity(vector);
    require(!valid || duckdb_validity_row_is_valid(valid, 0), "missing status field");
    auto strings = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(strings), duckdb_string_t_length(strings[0])};
}
void send_bytes(int fd, const std::string &bytes) {
    size_t offset = 0;
    while (offset < bytes.size()) {
#ifdef MSG_NOSIGNAL
        const auto n = ::send(fd, bytes.data() + offset, bytes.size() - offset, MSG_NOSIGNAL);
#else
        const auto n = ::send(fd, bytes.data() + offset, bytes.size() - offset, 0);
#endif
        if (n < 0 && errno == EINTR) continue;
        require(n > 0, "client disconnected"); offset += static_cast<size_t>(n);
    }
}
struct Status {
    uint64_t bytes = 0, modified = 0;
    std::string file_id;
    bool operator==(const Status &other) const { return bytes == other.bytes && modified == other.modified && file_id == other.file_id; }
};
}
struct HdfsRangeBridge::Impl {
    WebHdfsReader reader;
    DuckDBExecutor metadata;
    std::mutex metadata_mutex, routes_mutex, socket_mutex;
    struct Entry { std::string uri; Status status; };
    std::map<std::string, Entry> routes;
    int listener = -1, active = -1;
    uint16_t port = 0;
    std::string token;
    std::atomic<bool> stopped{false};
    std::thread thread;
    Status stat(const std::string &uri) {
        const auto json = reader.status_json(uri);
        std::lock_guard<std::mutex> lock(metadata_mutex);
        Status result;
        size_t records = 0;
        const auto doc = sql_string(json) + "::JSON";
        try { metadata.query("SELECT json_type(doc), json_type(doc,'$.FileStatus'), json_extract_string(doc,'$.FileStatus.type'),"
            "json_type(doc,'$.FileStatus.length'), json_extract_string(doc,'$.FileStatus.length'),"
            "json_type(doc,'$.FileStatus.modificationTime'),json_extract_string(doc,'$.FileStatus.modificationTime'),"
            "COALESCE(json_extract_string(doc,'$.FileStatus.fileId'),''),"
            "CAST((SELECT COUNT(*)=COUNT(DISTINCT key) FROM json_each(doc)) AND "
            "(SELECT COUNT(*)=COUNT(DISTINCT key) FROM json_each(doc,'$.FileStatus')) AS VARCHAR),"
            "COALESCE(json_type(doc,'$.FileStatus.fileId'),'ABSENT') FROM (SELECT " + doc + " AS doc)", [&](duckdb_data_chunk chunk) {
                require(++records == 1 && duckdb_data_chunk_get_size(chunk) == 1, "invalid status result");
                const auto integral = [](const std::string &type) { return type == "BIGINT" || type == "UBIGINT"; };
                require(text(chunk, 0) == "OBJECT" && text(chunk, 1) == "OBJECT" && text(chunk, 2) == "FILE" &&
                    integral(text(chunk, 3)) && integral(text(chunk, 5)) && text(chunk, 8) == "true", "unsupported or ambiguous FileStatus");
                result.bytes = number(text(chunk, 4)); result.modified = number(text(chunk, 6)); result.file_id = text(chunk, 7);
                if (text(chunk, 9) != "ABSENT") { require(integral(text(chunk, 9)), "invalid file ID type"); number(result.file_id); }
                return true;
            }); } catch (...) { throw std::runtime_error("HDFS bridge: invalid FileStatus"); }
        require(records == 1, "missing FileStatus");
        return result;
    }
    Impl(WebHdfsReader source, const std::filesystem::path &temporary)
        : reader(std::move(source)), metadata((temporary / "status-spill").string()) {
        std::random_device random;
        std::ostringstream name; name << std::hex;
        for (int i = 0; i < 4; ++i) name << random() << '-';
        token = name.str();
        listener = ::socket(AF_INET, SOCK_STREAM, 0);
        require(listener >= 0, "cannot create listener");
        try {
            require(::fcntl(listener, F_SETFD, FD_CLOEXEC) == 0 &&
                ::fcntl(listener, F_SETFL, O_NONBLOCK) == 0, "cannot protect listener descriptor");
            sockaddr_in address{}; address.sin_family = AF_INET; address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            require(::bind(listener, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == 0 && ::listen(listener, 16) == 0,
                "cannot bind loopback listener");
            socklen_t size = sizeof(address);
            require(::getsockname(listener, reinterpret_cast<sockaddr *>(&address), &size) == 0, "cannot resolve listener");
            port = ntohs(address.sin_port);
            thread = std::thread([this] { serve(); });
        } catch (...) { ::close(listener); listener = -1; throw; }
    }
    void stop() {
        stopped = true;
        reader.request_stop();
        metadata.request_stop();
        {
            std::lock_guard<std::mutex> lock(socket_mutex);
            if (active >= 0) ::shutdown(active, SHUT_RDWR);
            // Native HTTP reads may reconnect after a short body. shutdown on
            // a listening socket is not portable (macOS returns ENOTCONN).
            // Serialize close with accept so no reused descriptor is accepted.
            if (listener >= 0) { ::close(listener); listener = -1; }
        }
    }
    ~Impl() {
        stop();
        if (thread.joinable()) thread.join();
        if (listener >= 0) ::close(listener);
    }
    std::string read_metadata(const std::string &uri) {
        if (stopped) throw Cancelled();
        const auto before = stat(uri);
        require(before.bytes > 0 && before.bytes <= 8 * 1024 * 1024, "metadata size outside 1..8 MiB");
        auto data = reader.read_range(uri, 0, before.bytes);
        require(stat(uri) == before, "metadata changed while reading");
        if (stopped) throw Cancelled();
        return data;
    }
    std::string location(const std::string &uri) {
        if (stopped) throw Cancelled();
        const auto status = stat(uri);
        if (stopped) throw Cancelled();
        std::lock_guard<std::mutex> lock(routes_mutex);
        require(routes.size() < 10000, "too many registered files");
        const auto path = "/" + token + std::to_string(routes.size());
        routes.emplace(path, Entry{uri, status});
        return "http://127.0.0.1:" + std::to_string(port) + path;
    }
    void handle(int fd) {
        bool started = false;
        try {
            std::string raw;
            char buffer[2048];
            while (raw.find("\r\n\r\n") == std::string::npos) {
                const auto n = ::recv(fd, buffer, sizeof(buffer), 0);
                if (n < 0 && errno == EINTR) continue;
                require(n > 0 && raw.size() + static_cast<size_t>(n) <= 16384, "invalid HTTP request");
                raw.append(buffer, static_cast<size_t>(n));
            }
            std::istringstream input(raw);
            std::string method, path, version, line;
            require(bool(input >> method >> path >> version) && (method == "HEAD" || method == "GET") &&
                (version == "HTTP/1.1" || version == "HTTP/1.0"), "unsupported request");
            std::getline(input, line);
            std::string range; bool ranged = false;
            while (std::getline(input, line) && line != "\r") {
                const auto colon = line.find(':'); require(colon != std::string::npos, "invalid header");
                auto key = line.substr(0, colon);
                for (auto &c : key) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
                if (key == "range") {
                    require(!ranged, "duplicate range"); ranged = true;
                    auto first = line.find_first_not_of(" \t", colon + 1);
                    require(first != std::string::npos, "empty range");
                    range = line.substr(first); while (!range.empty() && (range.back() == '\r' || range.back() == ' ')) range.pop_back();
                }
            }
            Entry entry;
            { std::lock_guard<std::mutex> lock(routes_mutex); auto found = routes.find(path); require(found != routes.end(), "unknown file"); entry = found->second; }
            require(stat(entry.uri) == entry.status, "registered file changed");
            uint64_t begin = 0, length = entry.status.bytes;
            if (ranged) {
                require(range.rfind("bytes=", 0) == 0 && range.find(',') == std::string::npos && length > 0, "unsupported range");
                const auto dash = range.find('-', 6); require(dash != std::string::npos, "invalid range");
                const auto left = range.substr(6, dash - 6), right = range.substr(dash + 1);
                if (left.empty()) { const auto suffix = number(right); require(suffix > 0, "empty suffix"); begin = length - std::min(length, suffix); length -= begin; }
                else {
                    begin = number(left); require(begin < entry.status.bytes, "range beyond EOF");
                    const auto end = right.empty() ? entry.status.bytes - 1 : std::min(number(right), entry.status.bytes - 1);
                    require(end >= begin, "reversed range"); length = end - begin + 1;
                }
            }
            std::string header = std::string("HTTP/1.1 ") + (ranged ? "206 Partial Content\r\n" : "200 OK\r\n") +
                "Connection: close\r\nAccept-Ranges: bytes\r\nContent-Length: " + std::to_string(length) + "\r\n";
            if (ranged) header += "Content-Range: bytes " + std::to_string(begin) + '-' + std::to_string(begin + length - 1) + '/' + std::to_string(entry.status.bytes) + "\r\n";
            started = true; send_bytes(fd, header + "\r\n");
            if (method == "HEAD") return;
            while (length) {
                require(!stopped, "bridge stopped");
                const auto count = std::min<uint64_t>(length, 8388608);
                auto data = reader.read_range(entry.uri, begin, count);
                require(stat(entry.uri) == entry.status, "file changed during range read");
                send_bytes(fd, data); begin += count; length -= count;
            }
        } catch (...) {
            if (!started) { try { send_bytes(fd, "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"); } catch (...) {} }
            // An error after headers closes a short body; never append an error
            // page to Parquet bytes or report a completed response.
        }
    }
    void serve() noexcept {
        while (!stopped) {
            int listening;
            { std::lock_guard<std::mutex> lock(socket_mutex); if(stopped)break; listening=listener; }
            pollfd event{listening, POLLIN, 0};
            if (::poll(&event, 1, 100) <= 0) continue;
            int fd;
            {
                std::lock_guard<std::mutex> lock(socket_mutex);
                if(stopped)break;
                fd=::accept(listener, nullptr, nullptr);if(fd<0)continue;
                // Darwin inherits the listener's nonblocking flag; request
                // reads remain blocking with the existing socket deadlines.
                if(::fcntl(fd,F_SETFD,FD_CLOEXEC)!=0 || ::fcntl(fd,F_SETFL,0)!=0){::close(fd);continue;}
                active=fd;
            }
            timeval timeout{5, 0};
            ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
            ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
#ifdef SO_NOSIGPIPE
            int yes = 1; ::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
            handle(fd);
            { std::lock_guard<std::mutex> lock(socket_mutex); ::close(fd); active = -1; }
        }
    }
};
HdfsRangeBridge::HdfsRangeBridge(WebHdfsReader reader, const std::filesystem::path &temporary)
    : impl_(std::make_unique<Impl>(std::move(reader), temporary)) {}
HdfsRangeBridge::~HdfsRangeBridge() = default;
HdfsReadStats HdfsRangeBridge::stats() const noexcept { return impl_->reader.stats(); }
void HdfsRangeBridge::request_stop() { impl_->stop(); }
std::string HdfsRangeBridge::read_metadata(const std::string &uri) { return impl_->read_metadata(uri); }
std::string HdfsRangeBridge::location(const std::string &uri) { return impl_->location(uri); }
} // namespace cspark
