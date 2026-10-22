#include "cspark/runtime/network.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/immutable_file.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cctype>
#include <condition_variable>
#include <cstring>
#include <cstdlib>
#include <deque>
#include <fcntl.h>
#include <fstream>
#include <iomanip>
#include <map>
#include <mutex>
#include <netdb.h>
#include <poll.h>
#include <random>
#include <set>
#include <sstream>
#include <sys/socket.h>
#include <sys/resource.h>
#include <sys/file.h>
#include <thread>
#include <unistd.h>

namespace cspark {
namespace fs = std::filesystem;
namespace {
constexpr uint64_t metadata_limit = 8 * 1024 * 1024;
constexpr uint8_t health_command = 1, submit_command = 2, status_command = 3, file_command = 4, stats_command = 5, service_command = 6, capacity_command = 7, cancel_command = 8, close_query_command = 9, release_publication_command = 10, release_previous_command = 11, reconcile_publication_command = 12, reconcile_previous_command = 13, timings_command = 14, profile_command = 15, inventory_command = 16;

uint64_t elapsed_ns(std::chrono::steady_clock::time_point start) {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - start).count());
}
struct PhaseTimer {
    uint64_t &counter;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    ~PhaseTimer() { counter += elapsed_ns(start); }
};
struct AttemptMeasurement {
    WorkerTimings &destination;
    std::mutex &mutex;
    WorkerTimings value;
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    ~AttemptMeasurement() {
        value.total_ns = elapsed_ns(start);
        std::lock_guard<std::mutex> lock(mutex);
        ++destination.completed_attempts;
        destination.total_ns += value.total_ns;
        destination.input_fetch_ns += value.input_fetch_ns;
        destination.task_execute_ns += value.task_execute_ns;
        destination.publication_ns += value.publication_ns;
        destination.source_fetch_ns += value.source_fetch_ns;
        destination.exchange_fetch_ns += value.exchange_fetch_ns;
        destination.unknown_fetch_ns += value.unknown_fetch_ns;
        destination.source_bytes += value.source_bytes;
        destination.exchange_bytes += value.exchange_bytes;
        destination.unknown_bytes += value.unknown_bytes;
    }
};

std::string token() {
    std::random_device random;
    std::ostringstream out;
    for (int i = 0; i < 4; ++i) out << std::hex << std::setw(8) << std::setfill('0') << random();
    return out.str();
}

bool valid_key(const std::string &key) {
    if (key.empty() || key.size() > 240) return false;
    for (unsigned char c : key) if (!std::isalnum(c) && c != '-') return false;
    return true;
}

void require(bool condition, const std::string &detail) {
    if (!condition) throw std::runtime_error("network protocol: " + detail);
}

uint64_t integer(const std::string &value, uint64_t max) {
    uint64_t result = 0;
    auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && result <= max,
            "invalid integer");
    return result;
}

std::string quoted(std::istream &in) {
    in >> std::ws;
    require(in.peek() == '"', "expected quoted field");
    std::string result;
    require(bool(in >> std::quoted(result)) && result.find('\0') == std::string::npos, "invalid string");
    return result;
}

void finish(std::istream &in) {
    in >> std::ws;
    require(in.eof(), "trailing/malformed fields");
}

struct Socket {
    int fd = -1;
    explicit Socket(int value = -1) : fd(value) { if (fd >= 0) fcntl(fd, F_SETFD, FD_CLOEXEC); }
    ~Socket() { if (fd >= 0) close(fd); }
    Socket(const Socket &) = delete;
    Socket &operator=(const Socket &) = delete;
    Socket(Socket &&other) noexcept : fd(other.fd) { other.fd = -1; }
};

void configure(int fd, int timeout_ms) {
    timeval timeout{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
#ifdef SO_NOSIGPIPE
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &yes, sizeof(yes));
#endif
}

void send_all(int fd, const void *data, size_t size) {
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

void receive(int fd, void *data, size_t size) {
    auto bytes = static_cast<char *>(data);
    while (size) {
        auto count = recv(fd, bytes, size, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) throw NetworkError("socket read failed/timeout or peer closed");
        bytes += count;
        size -= static_cast<size_t>(count);
    }
}

void header(int fd, uint8_t code, uint64_t length) {
    unsigned char bytes[13] = {'C', 'S', 'P', '1', code};
    for (int i = 0; i < 8; ++i) bytes[5 + i] = static_cast<unsigned char>(length >> (56 - i * 8));
    send_all(fd, bytes, sizeof(bytes));
}

std::pair<uint8_t, uint64_t> read_header(int fd) {
    unsigned char bytes[13];
    receive(fd, bytes, sizeof(bytes));
    require(std::memcmp(bytes, "CSP1", 4) == 0, "unsupported frame");
    uint64_t size = 0;
    for (int i = 0; i < 8; ++i) size = (size << 8) | bytes[5 + i];
    return {bytes[4], size};
}

std::string body(int fd, uint64_t size) {
    require(size <= metadata_limit, "metadata too large");
    std::string value(static_cast<size_t>(size), '\0');
    receive(fd, value.data(), value.size());
    return value;
}

Socket connect_to(const Endpoint &endpoint, int timeout_ms) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo *addresses = nullptr;
    const auto port = std::to_string(endpoint.port);
    if (getaddrinfo(endpoint.host.c_str(), port.c_str(), &hints, &addresses)) throw NetworkError("cannot resolve " + endpoint.str());
    struct FreeAddress { addrinfo *ptr; ~FreeAddress() { freeaddrinfo(ptr); } } cleanup{addresses};
    for (auto address = addresses; address; address = address->ai_next) {
        Socket socket(::socket(address->ai_family, SOCK_STREAM, 0));
        if (socket.fd < 0) continue;
        fcntl(socket.fd, F_SETFL, O_NONBLOCK);
        int status = ::connect(socket.fd, address->ai_addr, address->ai_addrlen);
        if (status < 0 && errno == EINPROGRESS) {
            pollfd event{socket.fd, POLLOUT, 0};
            do { status = poll(&event, 1, timeout_ms); } while (status < 0 && errno == EINTR);
            if (status <= 0) continue;
            int error = 0;
            socklen_t length = sizeof(error);
            if (getsockopt(socket.fd, SOL_SOCKET, SO_ERROR, &error, &length) || error) continue;
        } else if (status < 0) continue;
        fcntl(socket.fd, F_SETFL, 0);
        configure(socket.fd, timeout_ms);
        return socket;
    }
    throw NetworkError("cannot connect to " + endpoint.str());
}

void request(int fd, uint8_t command, const std::string &value) {
    require(value.size() <= metadata_limit, "metadata too large");
    header(fd, command, value.size());
    send_all(fd, value.data(), value.size());
}

std::string rpc(const Endpoint &endpoint, int timeout_ms, uint8_t command, const std::string &value) {
    auto socket = connect_to(endpoint, timeout_ms);
    request(socket.fd, command, value);
    auto response = read_header(socket.fd);
    auto text = body(socket.fd, response.second);
    if (response.first == 2) throw NetworkError(text);
    if (response.first == 3) throw WorkerBusy(text);
    require(response.first == 0, text);
    return text;
}

class FetchFailure : public std::runtime_error {
public:
    uint32_t input;
    FetchFailure(uint32_t index, const std::string &message) : std::runtime_error(message), input(index) {}
};

std::string session_request(const std::string &session, const std::string &payload) {
    std::ostringstream out;
    out << std::quoted(session) << '\n' << payload;
    return out.str();
}
} // namespace

std::string Endpoint::str() const { return host + ":" + std::to_string(port); }
Endpoint Endpoint::parse(const std::string &value) {
    auto split = value.rfind(':');
    require(split != std::string::npos && split > 0, "expected HOST:PORT");
    auto host = value.substr(0, split);
    require(host.find_first_of(" \r\n\t/\\:") == std::string::npos && host.find('\0') == std::string::npos,
            "invalid host (IPv4/DNS only)");
    auto port = integer(value.substr(split + 1), 65535);
    require(port > 0, "port must be nonzero");
    return {host, static_cast<uint16_t>(port)};
}

std::string remote_task_key(const TaskIdentity &id) {
    require(!id.query_id.empty() && id.query_id.size() <= 80, "query id must be 1..80 bytes");
    std::ostringstream out;
    out << 'q' << std::hex << std::setfill('0');
    for (unsigned char c : id.query_id) out << std::setw(2) << static_cast<unsigned int>(c);
    out << '-' << task_name(id);
    return out.str();
}

std::string encode_remote_task(const RemoteTask &task) {
    require(task.files.size() == task.spec.inputs.size(), "input reference count mismatch");
    remote_task_key(task.spec.identity);
    std::ostringstream out;
    const bool classified = !task.registration.empty() || std::any_of(task.files.begin(), task.files.end(), [](const auto &file) { return file.origin != InputOrigin::Unknown; });
    const bool objects = classified || task.publication.has_value() || std::any_of(task.spec.inputs.begin(), task.spec.inputs.end(), [](const auto &input) { return !input.uri.empty() || input.empty; });
    out << "CSPARK_REMOTE " << (!task.registration.empty() ? 5 : (classified ? 4 : (task.publication ? 3 : (objects ? 2 : 1)))) << '\n' << std::quoted(encode_task_spec(task.spec)) << '\n' << task.files.size() << '\n';
    for (size_t i = 0; i < task.files.size(); ++i) {
        const auto &file = task.files[i];
        if (!task.spec.inputs[i].uri.empty() || task.spec.inputs[i].empty) {
            require(file.key.empty() && !file.owner.port && !file.bytes && file.fallback_key.empty() && !file.fallback.port && file.origin == InputOrigin::Unknown,
                    "object input cannot carry network source");
            out << (task.spec.inputs[i].empty ? "empty\n" : "object\n"); continue;
        }
        if (objects) out << "file ";
        require(file.origin == InputOrigin::Unknown || file.origin == InputOrigin::CoordinatorSource || file.origin == InputOrigin::ExchangeOutput,
            "invalid input origin");
        if (classified) out << (file.origin == InputOrigin::CoordinatorSource ? "source " :
            (file.origin == InputOrigin::ExchangeOutput ? "exchange " : "unknown "));
        require(valid_key(file.key) && file.owner.port && file.bytes == task.spec.inputs[i].bytes,
                "invalid remote input");
        require(file.fallback_key.empty() || (valid_key(file.fallback_key) && file.fallback.port), "invalid fallback");
        out << std::quoted(file.owner.str()) << ' ' << std::quoted(file.key) << ' ' << file.bytes << ' '
            << std::quoted(file.fallback_key.empty() ? "" : file.fallback.str()) << ' ' << std::quoted(file.fallback_key) << '\n';
    }
    if (classified) out << "has_publication " << (task.publication ? 1 : 0) << '\n';
    if (task.publication) {
        const auto &target = *task.publication;
        require(task.spec.operation == TaskOperation::WriteTable, "publication requires WriteTable");
        require(target.catalog.port && !target.request_id.empty() && target.request_id.size() <= 16384 &&
            target.request_id.find('\0') == std::string::npos, "invalid publication target");
        Endpoint::parse(target.catalog.str()); validate_s3_uri(target.uri);
        out << "publication " << std::quoted(target.catalog.str()) << ' ' << std::quoted(target.request_id) << ' '
            << std::quoted(target.uri) << '\n';
    }
    if (!task.registration.empty()) {
        require(valid_key(task.registration), "invalid cluster registration");
        out << "registration " << std::quoted(task.registration) << '\n';
    }
    return out.str();
}

RemoteTask decode_remote_task(const std::string &text) {
    std::istringstream in(text);
    std::string name, version, count;
    require(bool(in >> name >> version) && name == "CSPARK_REMOTE" && (version == "1" || version == "2" || version == "3" || version == "4" || version == "5"), "unsupported remote task");
    RemoteTask task;
    task.spec = decode_task_spec(quoted(in));
    require(bool(in >> count), "missing input count");
    auto size = integer(count, 10000);
    require(size == task.spec.inputs.size(), "input reference count mismatch");
    for (uint64_t i = 0; i < size; ++i) {
        if (version != "1") {
            std::string kind; in >> kind;
            if (kind == "object" || kind == "empty") {
                require(kind == "empty" ? task.spec.inputs[i].empty : !task.spec.inputs[i].uri.empty(), "source marker mismatch");
                task.files.push_back({}); continue;
            }
            require(kind == "file" && task.spec.inputs[i].uri.empty() && !task.spec.inputs[i].empty, "invalid file marker");
        } else require(task.spec.inputs[i].uri.empty() && !task.spec.inputs[i].empty, "object input requires remote v2");
        RemoteFile file;
        if (version == "4" || version == "5") {
            std::string origin; in >> origin;
            require(origin == "source" || origin == "exchange" || origin == "unknown", "invalid input origin");
            file.origin = origin == "source" ? InputOrigin::CoordinatorSource :
                (origin == "exchange" ? InputOrigin::ExchangeOutput : InputOrigin::Unknown);
        }
        file.owner = Endpoint::parse(quoted(in));
        file.key = quoted(in);
        std::string bytes;
        require(bool(in >> bytes), "missing input bytes");
        file.bytes = integer(bytes, UINT64_MAX);
        auto fallback = quoted(in);
        file.fallback_key = quoted(in);
        if (!fallback.empty()) file.fallback = Endpoint::parse(fallback);
        task.files.push_back(std::move(file));
    }
    bool has_publication = version == "3";
    if (version == "4" || version == "5") {
        std::string marker, flag; in >> marker >> flag;
        require(marker == "has_publication" && (flag == "0" || flag == "1"), "invalid publication flag");
        has_publication = flag == "1";
    }
    if (has_publication) {
        std::string marker; in >> marker; require(marker == "publication", "missing publication target");
        RemoteTableWrite target; target.catalog = Endpoint::parse(quoted(in));
        target.request_id = quoted(in); target.uri = quoted(in); task.publication = std::move(target);
    }
    if (version == "5") {
        std::string marker; in >> marker; require(marker == "registration", "missing cluster registration");
        task.registration = quoted(in); require(valid_key(task.registration), "invalid cluster registration");
    }
    finish(in);
    encode_remote_task(task);
    return task;
}

NetworkClient::NetworkClient(Endpoint endpoint, int timeout_ms) : endpoint_(std::move(endpoint)), timeout_ms_(timeout_ms) {
    require(timeout_ms > 0, "timeout must be positive");
}
std::string NetworkClient::health() { return rpc(endpoint_, timeout_ms_, health_command, ""); }
std::string NetworkClient::service(const std::string &value) { return rpc(endpoint_, timeout_ms_, service_command, value); }
WorkerCapacity NetworkClient::capacity(const std::string &incarnation) {
    std::istringstream in(rpc(endpoint_, timeout_ms_, capacity_command, session_request(incarnation, "")));
    std::string slots, running, queued;
    require(bool(in >> slots >> running >> queued), "missing worker capacity"); finish(in);
    WorkerCapacity result{static_cast<uint32_t>(integer(slots, 10000)), static_cast<uint32_t>(integer(running, 10000)),
                          static_cast<uint32_t>(integer(queued, 10000))};
    require(result.slots > 0 && result.running + result.queued <= result.slots, "invalid capacity");
    return result;
}
WorkerInventory NetworkClient::inventory(const std::string &incarnation) {
    std::istringstream in(rpc(endpoint_, timeout_ms_, inventory_command, session_request(incarnation, "")));
    std::string magic, version, protocol, slots, threads, memory, count;
    require(bool(in >> magic >> version) && magic == "CSPARK_WORKER_INVENTORY" && version == "1", "invalid inventory version");
    WorkerInventory result;
    result.worker_id = quoted(in); result.duckdb_version = quoted(in);
    require(bool(in >> protocol), "missing inventory protocol"); result.task_protocol = static_cast<uint32_t>(integer(protocol, UINT32_MAX));
    require(bool(in >> protocol), "missing remote protocol"); result.remote_protocol = static_cast<uint32_t>(integer(protocol, UINT32_MAX));
    result.hash_semantics = quoted(in);
    require(bool(in >> slots >> threads >> memory >> count), "missing inventory resources");
    result.slots = static_cast<uint32_t>(integer(slots, 10000));
    result.threads = integer(threads, UINT64_MAX); result.memory_bytes = integer(memory, UINT64_MAX);
    const auto size = integer(count, 4096);
    require(result.slots > 0 && result.threads > 0 && result.memory_bytes > 0, "invalid inventory capacity");
    std::set<std::string> keys;
    for (uint64_t i = 0; i < size; ++i) {
        auto key = quoted(in); require(valid_key(key) && keys.insert(key).second, "invalid active attempt");
        result.active_attempts.push_back(std::move(key));
    }
    finish(in); return result;
}
NetworkStats NetworkClient::stats() {
    std::istringstream in(rpc(endpoint_, timeout_ms_, stats_command, ""));
    std::string files, bytes, executions;
    require(bool(in >> files >> bytes >> executions), "bad stats response");
    NetworkStats stats{integer(files, UINT64_MAX), integer(bytes, UINT64_MAX), integer(executions, UINT64_MAX)};
    finish(in);
    return stats;
}
WorkerTimings NetworkClient::timings() {
    std::istringstream in(rpc(endpoint_, timeout_ms_, timings_command, ""));
    std::string magic, version, count, total, fetch, execute, publish;
    require(bool(in >> magic >> version >> count >> total >> fetch >> execute >> publish) &&
        magic == "CSPARK_WORKER_TIMINGS" && (version == "1" || version == "2" || version == "3"), "bad timings response");
    WorkerTimings result{integer(count, UINT64_MAX), integer(total, UINT64_MAX), integer(fetch, UINT64_MAX),
        integer(execute, UINT64_MAX), integer(publish, UINT64_MAX)};
    if (version == "2" || version == "3") {
        std::string source_ns, exchange_ns, unknown_ns, source_bytes, exchange_bytes, unknown_bytes;
        require(bool(in >> source_ns >> exchange_ns >> unknown_ns >> source_bytes >> exchange_bytes >> unknown_bytes), "missing classified timings");
        result.source_fetch_ns = integer(source_ns, UINT64_MAX); result.exchange_fetch_ns = integer(exchange_ns, UINT64_MAX);
        result.unknown_fetch_ns = integer(unknown_ns, UINT64_MAX); result.source_bytes = integer(source_bytes, UINT64_MAX);
        result.exchange_bytes = integer(exchange_bytes, UINT64_MAX); result.unknown_bytes = integer(unknown_bytes, UINT64_MAX);
    } else result.unknown_fetch_ns = result.input_fetch_ns;
    if (version == "3") {
        std::string user, system;
        require(bool(in >> user >> system), "missing process CPU counters");
        result.process_user_ns = integer(user, UINT64_MAX);
        result.process_system_ns = integer(system, UINT64_MAX);
        result.process_cpu_available = true;
    }
    finish(in);
    require(result.source_fetch_ns <= result.input_fetch_ns && result.exchange_fetch_ns <= result.input_fetch_ns - result.source_fetch_ns &&
        result.unknown_fetch_ns <= result.input_fetch_ns - result.source_fetch_ns - result.exchange_fetch_ns, "overlapping fetch timings");
    require(result.input_fetch_ns <= result.total_ns && result.task_execute_ns <= result.total_ns - result.input_fetch_ns &&
        result.publication_ns <= result.total_ns - result.input_fetch_ns - result.task_execute_ns, "overlapping timing totals");
    return result;
}
void NetworkClient::submit(const std::string &incarnation, const RemoteTask &task) {
    rpc(endpoint_, timeout_ms_, submit_command, session_request(incarnation, encode_remote_task(task)));
}
bool NetworkClient::close_query(const std::string &incarnation, const std::string &query_id) {
    remote_task_key({query_id, 0, 0, 0});
    std::ostringstream payload; payload << std::quoted(query_id);
    const auto value = rpc(endpoint_, timeout_ms_, close_query_command, session_request(incarnation, payload.str()));
    require(value == "closed" || value == "draining", "invalid close query response");
    return value == "closed";
}
void NetworkClient::release_publication(const std::string &incarnation, const TaskIdentity &id) {
    std::ostringstream payload; payload << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, release_publication_command, session_request(incarnation, payload.str())) == "released",
        "invalid publication release response");
}
void NetworkClient::release_previous_publication(const std::string &incarnation,
    const std::string &previous, const TaskIdentity &id) {
    require(valid_key(previous) && previous != incarnation, "invalid previous incarnation");
    std::ostringstream payload;
    payload << std::quoted(previous) << ' ' << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, release_previous_command, session_request(incarnation, payload.str())) == "released",
        "invalid previous publication release response");
}
void NetworkClient::reconcile_publication(const std::string &incarnation, const TaskIdentity &id) {
    std::ostringstream payload; payload << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, reconcile_publication_command, session_request(incarnation, payload.str())) == "reconciled",
        "invalid publication release response");
}
void NetworkClient::reconcile_previous_publication(const std::string &incarnation,
    const std::string &previous, const TaskIdentity &id) {
    require(valid_key(previous) && previous != incarnation, "invalid previous incarnation");
    std::ostringstream payload;
    payload << std::quoted(previous) << ' ' << std::quoted(id.query_id) << ' ' << std::quoted(remote_task_key(id));
    require(rpc(endpoint_, timeout_ms_, reconcile_previous_command, session_request(incarnation, payload.str())) == "reconciled",
        "invalid previous publication release response");
}
bool NetworkClient::cancel(const std::string &incarnation, const TaskIdentity &id) {
    const auto value = rpc(endpoint_, timeout_ms_, cancel_command, session_request(incarnation, remote_task_key(id)));
    require(value == "accepted" || value == "terminal", "invalid cancel response");
    return value == "accepted";
}
std::string NetworkClient::profile(const std::string &incarnation, const TaskIdentity &id) {
    return rpc(endpoint_, timeout_ms_, profile_command, session_request(incarnation, remote_task_key(id)));
}
RemoteStatus NetworkClient::status(const std::string &incarnation, const TaskIdentity &id) {
    auto response = rpc(endpoint_, timeout_ms_, status_command, session_request(incarnation, remote_task_key(id)));
    std::istringstream in(response);
    RemoteStatus status;
    std::string executions;
    require(bool(in >> status.state >> executions), "bad status response");
    status.executions = integer(executions, UINT64_MAX);
    status.detail = quoted(in);
    const auto result = quoted(in);
    if (!result.empty()) status.result = decode_result_manifest(result);
    if (status.state == "fetch_failed") {
        std::string index;
        require(bool(in >> index) && !status.result, "invalid fetch failure status");
        status.failed_input = static_cast<uint32_t>(integer(index, 9999));
    }
    finish(in);
    return status;
}
void NetworkClient::download(const std::string &key, uint64_t bytes, const fs::path &destination) {
    require(valid_key(key), "invalid artifact key");
    auto socket = connect_to(endpoint_, timeout_ms_);
    request(socket.fd, file_command, key);
    const auto response = read_header(socket.fd);
    if (response.first != 0) throw NetworkError(body(socket.fd, response.second));
    require(response.second == bytes, "artifact size mismatch");
    const fs::path temporary = destination.string() + ".download";
    require(!fs::exists(destination), "download destination exists");
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    require(bool(out), "cannot create download destination");
    try {
        char buffer[65536];
        uint64_t remaining = bytes;
        while (remaining) {
            const auto size = static_cast<size_t>(std::min<uint64_t>(remaining, sizeof(buffer)));
            receive(socket.fd, buffer, size);
            out.write(buffer, size);
            require(bool(out), "cannot write download");
            remaining -= size;
        }
        out.close();
        require(bool(out), "cannot finish download");
        fs::rename(temporary, destination);
    } catch (...) {
        out.close();
        fs::remove(temporary);
        throw;
    }
}

struct NetworkServer::Impl {
    struct Entry {
        RemoteTask request;
        std::string canonical;
        bool cancelled = false;
        std::atomic<bool> publication_stop{false};
        bool active = false;
        std::shared_ptr<DuckDBExecutor> executor;
        std::string state = "queued";
        uint64_t executions = 0;
        std::string detail;
        std::optional<ResultManifest> result;
        std::optional<uint32_t> failed_input;
    };
    Endpoint address;
    fs::path root, session_root;
    std::string session = token();
    std::string stable_worker_id, cluster_registration;
    bool cluster_managed = false;
    bool worker;
    static constexpr uint32_t execution_slots = 2;
    ExecutorResources task_resources;
    std::function<std::string(const std::string &)> service;
    TablePublisher publisher;
    TableReleaseCheck release_check, reconcile;
    std::mutex release_mutex;
    Socket root_lock;
    Socket listener;
    Socket stop_reader, stop_writer;
    std::atomic<bool> stopping{false};
    std::atomic<uint64_t> files_sent{0}, bytes_sent{0};
    std::mutex mutex;
    std::condition_variable rpc_ready, task_ready;
    std::deque<int> connections;
    std::deque<std::shared_ptr<Entry>> queue;
    std::map<std::string, std::shared_ptr<Entry>> entries;
    std::map<std::string, fs::path> objects;
    std::set<std::string> closed_queries;
    uint64_t total_executions = 0;
    WorkerTimings timing_totals;
    std::thread accept_thread;
    std::vector<std::thread> rpc_threads, execution_threads;

    Impl(Endpoint bind, const std::string &advertise, fs::path directory, bool execute, std::function<std::string(const std::string &)> handler, TablePublisher publish, TableReleaseCheck release, TableReleaseCheck recover)
        : root(fs::absolute(directory).lexically_normal()), worker(execute), service(std::move(handler)), publisher(std::move(publish)), release_check(std::move(release)), reconcile(std::move(recover)) {
        if (worker) {
            auto budget = [](const char *name, uint64_t fallback, uint64_t maximum) {
                const char *raw = std::getenv(name);
                if (!raw) return fallback;
                const std::string value(raw);
                uint64_t parsed = 0;
                const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
                require(!value.empty() && result.ec == std::errc{} && result.ptr == value.data() + value.size() &&
                        parsed >= execution_slots && parsed <= maximum,
                        std::string(name) + " requires an unsigned decimal budget in 2.." + std::to_string(maximum));
                return parsed;
            };
            task_resources.threads = budget("CSPARK_WORKER_THREADS", 4, uint64_t(INT32_MAX) * execution_slots) / execution_slots;
            task_resources.memory_bytes = budget("CSPARK_WORKER_MEMORY_BYTES", 512000000, UINT64_MAX - 1) / execution_slots;
            task_resources.validate();
        }
        fs::create_directories(root);
        if (worker) {
            root_lock.fd = ::open((root / "worker.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600);
            require(root_lock.fd >= 0 && ::flock(root_lock.fd, LOCK_EX | LOCK_NB) == 0, "Worker root is already in use or cannot be locked");
        }
        if (worker) {
            const auto identity = root / "worker.id";
            if (!fs::exists(identity)) {
                const auto temporary = root / ("worker-id-" + session + ".tmp");
                { std::ofstream out(temporary); out << token() << '\n'; require(bool(out), "cannot write Worker identity"); }
                publish_local_file(temporary, identity);
                fs::remove(temporary);
            }
            require(fs::is_regular_file(fs::symlink_status(identity)) && fs::file_size(identity) == 33,
                "invalid persistent Worker identity");
            std::ifstream in(identity); in >> stable_worker_id; in >> std::ws;
            require(in.eof() && stable_worker_id.size() == 32 &&
                stable_worker_id.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid persistent Worker identity");
        }
        session_root = root / ("session-" + session);
        fs::create_directories(session_root / "tasks");
        if (worker) {
            std::ofstream marker(session_root / "exclusive-root-v1");
            marker << session << '\n'; marker.close(); require(bool(marker), "cannot mark locked Worker session");
        }
        int stop_pair[2];
        require(::socketpair(AF_UNIX, SOCK_STREAM, 0, stop_pair) == 0, "cannot create server stop signal");
        stop_reader.fd = stop_pair[0]; stop_writer.fd = stop_pair[1];
        require(fcntl(stop_reader.fd, F_SETFD, FD_CLOEXEC) == 0 &&
                fcntl(stop_writer.fd, F_SETFD, FD_CLOEXEC) == 0, "cannot protect server stop descriptors");
        listener.fd = ::socket(AF_INET, SOCK_STREAM, 0);
        require(listener.fd >= 0, "cannot create listening socket");
        fcntl(listener.fd, F_SETFD, FD_CLOEXEC);
        int yes = 1;
        setsockopt(listener.fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_port = htons(bind.port);
        require(inet_pton(AF_INET, bind.host.c_str(), &local.sin_addr) == 1, "bind host must be IPv4");
        require(::bind(listener.fd, reinterpret_cast<sockaddr *>(&local), sizeof(local)) == 0, "cannot bind socket");
        require(listen(listener.fd, 32) == 0, "cannot listen");
        const int listener_flags = fcntl(listener.fd, F_GETFL, 0);
        require(listener_flags >= 0 && fcntl(listener.fd, F_SETFL, listener_flags | O_NONBLOCK) == 0,
                "cannot make listener nonblocking");
        socklen_t length = sizeof(local);
        getsockname(listener.fd, reinterpret_cast<sockaddr *>(&local), &length);
        address = {advertise, ntohs(local.sin_port)};
        Endpoint::parse(address.str());
    }

    void reply(int fd, uint8_t status, const std::string &message) {
        header(fd, status, message.size());
        send_all(fd, message.data(), message.size());
    }

    // Caller holds mutex. Active threads own their directories until unwind ends.
    bool reap_query(const std::string &query) {
        bool drained = true;
        for (auto it = entries.begin(); it != entries.end();) {
            auto &entry = *it->second;
            if (entry.request.spec.identity.query_id != query) { ++it; continue; }
            if (entry.active) { drained = false; ++it; continue; }
            const auto prefix = it->first + "-part-";
            for (auto object = objects.begin(); object != objects.end();) {
                if (object->first.compare(0, prefix.size(), prefix) == 0) object = objects.erase(object);
                else ++object;
            }
            // On failure preserve the entry and the query fence for an explicit retry.
            fs::remove_all(session_root / "tasks" / it->first);
            it = entries.erase(it);
        }
        return drained;
    }

    void handle(int fd) {
        const auto packet = read_header(fd);
        const auto payload = body(fd, packet.second);
        if (packet.first == health_command) { reply(fd, 0, session); return; }
        if (packet.first == service_command) {
            require(bool(service), "service endpoint unavailable");
            reply(fd, 0, service(payload)); return;
        }
        if (packet.first == timings_command) {
            require(worker && payload.empty(), "Worker timing endpoint required");
            WorkerTimings snapshot;
            { std::lock_guard<std::mutex> lock(mutex); snapshot = timing_totals; }
            struct rusage usage{};
            require(getrusage(RUSAGE_SELF, &usage) == 0, "cannot read Worker process CPU counters");
            const auto cpu_ns = [](const timeval &value) {
                return static_cast<uint64_t>(value.tv_sec) * 1000000000ULL +
                    static_cast<uint64_t>(value.tv_usec) * 1000ULL;
            };
            reply(fd, 0, "CSPARK_WORKER_TIMINGS 3 " + std::to_string(snapshot.completed_attempts) + " " +
                std::to_string(snapshot.total_ns) + " " + std::to_string(snapshot.input_fetch_ns) + " " +
                std::to_string(snapshot.task_execute_ns) + " " + std::to_string(snapshot.publication_ns) + " " +
                std::to_string(snapshot.source_fetch_ns) + " " + std::to_string(snapshot.exchange_fetch_ns) + " " +
                std::to_string(snapshot.unknown_fetch_ns) + " " + std::to_string(snapshot.source_bytes) + " " +
                std::to_string(snapshot.exchange_bytes) + " " + std::to_string(snapshot.unknown_bytes) + " " +
                std::to_string(cpu_ns(usage.ru_utime)) + " " + std::to_string(cpu_ns(usage.ru_stime)));
            return;
        }
        if (packet.first == stats_command) {
            uint64_t executions = 0;
            { std::lock_guard<std::mutex> lock(mutex); executions = total_executions; }
            reply(fd, 0, std::to_string(files_sent.load()) + " " + std::to_string(bytes_sent.load()) + " " + std::to_string(executions));
            return;
        }
        if (packet.first == file_command) {
            fs::path file;
            {
                std::lock_guard<std::mutex> lock(mutex);
                auto found = objects.find(payload);
                require(found != objects.end(), "unknown artifact");
                file = found->second;
            }
            std::ifstream source(file, std::ios::binary);
            require(bool(source), "artifact unavailable");
            auto remaining = fs::file_size(file);
            const auto total = remaining;
            header(fd, 0, remaining);
            char buffer[65536];
            while (remaining) {
                auto size = static_cast<std::streamsize>(std::min<uint64_t>(remaining, sizeof(buffer)));
                source.read(buffer, size);
                if (source.gcount() != size) throw NetworkError("artifact changed during download");
                send_all(fd, buffer, static_cast<size_t>(size));
                remaining -= static_cast<uint64_t>(size);
            }
            files_sent.fetch_add(1); bytes_sent.fetch_add(total);
            return;
        }
        require(worker, "artifact depot does not execute tasks");
        std::istringstream in(payload);
        if (quoted(in) != session) { reply(fd, 2, "worker incarnation changed"); return; }
        in >> std::ws;
        std::string rest((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        if (packet.first == inventory_command) {
            require(rest.empty(), "inventory request has trailing data");
            std::ostringstream out;
            out << "CSPARK_WORKER_INVENTORY 1 " << std::quoted(stable_worker_id) << ' '
                << std::quoted(DuckDBExecutor::version()) << " 1 5 \"duckdb_hash_1_4_3\" "
                << execution_slots << ' ' << task_resources.threads * execution_slots << ' '
                << task_resources.memory_bytes * execution_slots;
            std::lock_guard<std::mutex> lock(mutex);
            std::vector<std::string> active;
            for (const auto &item : entries)
                if (item.second->active || item.second->state == "queued") active.push_back(item.first);
            out << ' ' << active.size();
            for (const auto &key : active) out << ' ' << std::quoted(key);
            reply(fd, 0, out.str()); return;
        }
        if (packet.first == capacity_command) {
            require(rest.empty(), "capacity request has trailing data");
            std::lock_guard<std::mutex> lock(mutex);
            uint32_t running = 0;
            for (const auto &entry : entries) running += entry.second->state == "running";
            reply(fd, 0, std::to_string(execution_slots) + " " + std::to_string(running) + " " + std::to_string(queue.size()));
            return;
        }
        if (packet.first == close_query_command) {
            std::istringstream query_input(rest);
            const auto query = quoted(query_input); finish(query_input);
            remote_task_key({query, 0, 0, 0});
            std::lock_guard<std::mutex> lock(mutex);
            closed_queries.insert(query);
            for (auto &item : entries) {
                auto &entry = *item.second;
                if (entry.request.spec.identity.query_id != query) continue;
                entry.cancelled = true;
                entry.publication_stop = true;
                if (entry.executor) entry.executor->request_stop();
                if (entry.state == "queued") entry.state = "cancelled";
            }
            queue.erase(std::remove_if(queue.begin(), queue.end(), [&](const auto &entry) {
                return entry->request.spec.identity.query_id == query;
            }), queue.end());
            reply(fd, 0, reap_query(query) ? "closed" : "draining"); return;
        }
        if (packet.first == release_publication_command || packet.first == release_previous_command ||
            packet.first == reconcile_publication_command || packet.first == reconcile_previous_command) {
            const bool recovering = packet.first == reconcile_publication_command || packet.first == reconcile_previous_command;
            require(recovering ? bool(reconcile) : bool(release_check), "publication lifecycle handler unavailable");
            std::istringstream input(rest);
            const bool previous = packet.first == release_previous_command || packet.first == reconcile_previous_command;
            const auto target_session = previous ? quoted(input) : session;
            require(valid_key(target_session) && (!previous || target_session != session), "invalid previous incarnation");
            const auto query = quoted(input), key = quoted(input); finish(input);
            remote_task_key({query, 0, 0, 0}); require(valid_key(key), "invalid release key");
            std::lock_guard<std::mutex> release_lock(release_mutex);
            const auto release_root = root / ("session-" + target_session);
            if (previous) {
                std::ifstream marker(release_root / "exclusive-root-v1");
                std::string owner; marker >> owner;
                require(owner == target_session && root_lock.fd >= 0, "previous session lacks exclusive-root provenance");
            } else {
                std::lock_guard<std::mutex> lock(mutex);
                require(closed_queries.count(query) && reap_query(query), "query must be closed and drained");
            }
            const auto recovery = release_root / "publications" / key;
            const auto garbage = release_root / "publications" / ("released-" + key);
            require(!recovering || fs::exists(recovery), "publication recovery evidence missing");
            if (fs::exists(recovery)) {
                const auto request_path = recovery / "request.remote";
                require(fs::file_size(request_path) <= 1048576, "publication request too large");
                std::ifstream saved(request_path);
                const std::string canonical((std::istreambuf_iterator<char>(saved)), {});
                const auto task = decode_remote_task(canonical);
                require(task.publication && task.spec.identity.query_id == query &&
                    remote_task_key(task.spec.identity) == key, "publication release identity mismatch");
                if (recovering) {
                    reconcile(recovery / "data.parquet", *task.publication);
                    reply(fd, 0, "reconciled"); return;
                }
                release_check(recovery / "data.parquet", *task.publication);
                require(!fs::exists(garbage), "publication release marker conflict");
                fs::rename(recovery, garbage);
            }
            // Renamed directories were already authorized; retries finish partial deletion.
            fs::remove_all(garbage);
            reply(fd, 0, "released"); return;
        }
        if (packet.first == submit_command) {
            auto request = decode_remote_task(rest);
            require(!request.publication || bool(publisher), "table publisher unavailable");
            auto canonical = encode_remote_task(request);
            const auto key = remote_task_key(request.spec.identity);
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (cluster_managed && cluster_registration.empty()) { reply(fd, 3, "worker registration pending"); return; }
                if (cluster_managed && request.registration != cluster_registration) { reply(fd, 2, "cluster registration changed"); return; }
                require(!closed_queries.count(request.spec.identity.query_id), "query is closed");
                const auto existing = entries.find(key);
                if (existing != entries.end()) {
                    require(existing->second->canonical == canonical, "same attempt submitted with different payload");
                } else {
                    uint32_t running = 0;
                    for (const auto &item : entries) running += item.second->state == "running";
                    if (running + queue.size() >= execution_slots) { reply(fd, 3, "worker execution capacity busy"); return; }
                    require(entries.size() < 4096, "worker attempt registry full; cleanup required");
                    auto entry = std::make_shared<Entry>();
                    entry->request = std::move(request);
                    entry->canonical = std::move(canonical);
                    entries[key] = entry;
                    queue.push_back(entry);
                    task_ready.notify_one();
                }
            }
            reply(fd, 0, "accepted");
            return;
        }
        if (packet.first == cancel_command) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = entries.find(rest);
            if (found == entries.end()) { reply(fd, 2, "unknown task attempt"); return; }
            auto &entry = *found->second;
            if (entry.cancelled) { reply(fd, 0, "accepted"); return; }
            if (entry.state != "queued" && entry.state != "running") { reply(fd, 0, "terminal"); return; }
            entry.cancelled = true;
            entry.publication_stop = true;
            if (entry.executor) entry.executor->request_stop();
            if (entry.state == "queued") {
                queue.erase(std::remove(queue.begin(), queue.end(), found->second), queue.end());
                entry.state = "cancelled";
            }
            reply(fd, 0, "accepted"); return;
        }
        if (packet.first == profile_command) {
            std::string data;
            {
                // Keep cleanup from removing the file during this bounded read.
                std::lock_guard<std::mutex> lock(mutex);
                const auto found = entries.find(rest);
                require(found != entries.end() && found->second->state == "succeeded", "profile attempt unavailable");
                const auto path = session_root / "tasks" / remote_task_key(found->second->request.spec.identity) /
                    "output" / "compute-profile.json";
                if (fs::exists(path)) {
                    require(fs::is_regular_file(fs::symlink_status(path)), "invalid profile file");
                    const auto size = fs::file_size(path);
                    require(size > 0 && size <= metadata_limit, "profile exceeds metadata limit");
                    data.resize(static_cast<size_t>(size));
                    std::ifstream source(path, std::ios::binary);
                    source.read(data.data(), static_cast<std::streamsize>(size));
                    require(bool(source) && source.peek() == EOF, "profile file changed");
                }
            }
            reply(fd, 0, data);
            return;
        }
        if (packet.first == status_command) {
            std::lock_guard<std::mutex> lock(mutex);
            const auto found = entries.find(rest);
            if (found == entries.end()) { reply(fd, 2, "unknown task attempt"); return; }
            const auto &entry = *found->second;
            std::ostringstream out;
            out << entry.state << ' ' << entry.executions << ' ' << std::quoted(entry.detail) << ' '
                << std::quoted(entry.result ? encode_result_manifest(*entry.result) : "");
            if (entry.state == "fetch_failed") out << ' ' << *entry.failed_input;
            reply(fd, 0, out.str());
            return;
        }
        throw std::runtime_error("unknown RPC command");
    }

    void execute(const std::shared_ptr<Entry> &entry) {
        AttemptMeasurement measurement{timing_totals, mutex, {}};
        auto check_cancel = [&] {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
        };
        check_cancel();
        const auto key = remote_task_key(entry->request.spec.identity);
        const auto folder = session_root / "tasks" / key;
        fs::create_directories(folder / "inputs");
        auto spec = entry->request.spec;
        spec.output_directory = folder / "output";
        {
            PhaseTimer phase{measurement.value.input_fetch_ns};
            for (size_t i = 0; i < entry->request.files.size(); ++i) {
                check_cancel();
                if (!spec.inputs[i].uri.empty() || spec.inputs[i].empty) continue;
                const auto &file = entry->request.files[i];
                auto &fetch_ns = file.origin == InputOrigin::CoordinatorSource ? measurement.value.source_fetch_ns :
                    (file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_fetch_ns : measurement.value.unknown_fetch_ns);
                auto &fetch_bytes = file.origin == InputOrigin::CoordinatorSource ? measurement.value.source_bytes :
                    (file.origin == InputOrigin::ExchangeOutput ? measurement.value.exchange_bytes : measurement.value.unknown_bytes);
                PhaseTimer input_timer{fetch_ns};
                const auto destination = folder / "inputs" / (std::to_string(i) + ".parquet");
                try {
                    try { NetworkClient(file.owner, 3000).download(file.key, file.bytes, destination); }
                    catch (const NetworkError &) {
                        check_cancel();
                        if (file.fallback_key.empty()) throw;
                        NetworkClient(file.fallback, 3000).download(file.fallback_key, file.bytes, destination);
                    }
                } catch (const NetworkError &error) {
                    throw FetchFailure(static_cast<uint32_t>(i), error.what());
                }
                fetch_bytes += file.bytes; // Completed logical fetch only, not failed partial transfers.
                spec.inputs[i].path = destination;
            }
        }
        write_task_spec(folder / "execution.task", spec);
        auto executor = std::make_shared<DuckDBExecutor>((folder / "spill").string(), task_resources);
        // Local diagnostics validate the settings of the actual task-owned instance.
        // No resource metadata is added to the public RPC/task protocol.
        const auto verified = executor->query("SELECT 1 WHERE current_setting('threads') = " +
            std::to_string(task_resources.threads) + " AND current_setting('memory_limit') = " +
            "format_bytes(" + std::to_string(task_resources.memory_bytes) + ")");
        require(verified.rows == 1, "task DuckDB resource setting mismatch");
        std::ofstream resource_record(folder / "resources.txt");
        resource_record << "threads " << task_resources.threads << "\nmemory_bytes "
                        << task_resources.memory_bytes << "\n";
        resource_record.close();
        require(bool(resource_record), "cannot record task resource settings");
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            entry->executor = executor;
        }
        {
            PhaseTimer phase{measurement.value.task_execute_ns};
            execute_task(spec, executor.get());
        }
        auto result = accept_result(spec);
        if (entry->request.publication) {
            PhaseTimer phase{measurement.value.publication_ns};
            check_cancel();
            require(result.outputs.size() == 1, "table publication requires one output");
            // Keep recovery bytes outside ephemeral task cleanup, including on cancellation.
            const auto recovery = session_root / "publications" / key;
            fs::create_directories(recovery);
            const auto source = recovery / "data.parquet";
            publish_local_file(result.outputs[0].path, source);
            const auto request_staging = recovery / "request.remote.tmp";
            { std::ofstream out(request_staging); out << entry->canonical; out.close();
              require(bool(out), "cannot stage publication request"); }
            publish_local_file(request_staging, recovery / "request.remote");
            check_cancel();
            publisher(source, *entry->request.publication, &entry->publication_stop);
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (entry->cancelled) throw Cancelled();
            for (auto &file : result.outputs) {
                const auto object = key + "-part-" + std::to_string(file.partition);
                objects[object] = file.path;
                file.path = fs::path("/objects") / object;
            }
            entry->result = std::move(result);
            entry->state = "succeeded";
        }
    }

    void start() {
        for (int i = 0; i < 6; ++i) rpc_threads.emplace_back([this] {
            while (true) {
                int fd;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    rpc_ready.wait(lock, [&] { return stopping || !connections.empty(); });
                    if (stopping && connections.empty()) return;
                    fd = connections.front(); connections.pop_front();
                }
                Socket socket(fd);
                configure(fd, 3000);
                try { handle(fd); }
                catch (const NetworkError &) {} // A broken stream must close, never append an error frame to file bytes.
                catch (const std::exception &error) { try { reply(fd, 1, error.what()); } catch (...) {} }
            }
        });
        if (worker) for (uint32_t i = 0; i < execution_slots; ++i) execution_threads.emplace_back([this] {
            while (true) {
                std::shared_ptr<Entry> entry;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    task_ready.wait(lock, [&] { return stopping || !queue.empty(); });
                    if (stopping) return;
                    entry = queue.front(); queue.pop_front();
                    entry->state = "running"; entry->active = true; ++entry->executions; ++total_executions;
                }
                try { execute(entry); }
                catch (const FetchFailure &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "fetch_failed";
                    entry->failed_input = error.input; entry->detail = error.what();
                } catch (const NetworkError &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "lost"; entry->detail = error.what();
                } catch (const std::exception &error) {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->state = entry->cancelled ? "cancelled" : "failed"; entry->detail = error.what();
                }
                // Release DuckDB before removing this attempt's private files.
                // Keep the deduplication entry so a delayed submit cannot restart it.
                bool cancelled;
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->executor.reset();
                    cancelled = entry->cancelled;
                }
                if (cancelled) {
                    std::error_code ignored;
                    fs::remove_all(session_root / "tasks" / remote_task_key(entry->request.spec.identity), ignored);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    entry->active = false;
                    const auto &query = entry->request.spec.identity.query_id;
                    if (closed_queries.count(query)) {
                        try { reap_query(query); }
                        catch (const fs::filesystem_error &error) {
                            entry->detail = std::string("query cleanup failed: ") + error.what();
                        }
                    }
                }
            }
        });
        accept_thread = std::thread([this] {
            while (!stopping) {
                pollfd events[2]{{listener.fd, POLLIN, 0}, {stop_reader.fd, POLLIN, 0}};
                if (poll(events, 2, 100) <= 0) continue;
                if (stopping || events[1].revents) break;
                if (!(events[0].revents & POLLIN)) continue;
                const int fd = accept(listener.fd, nullptr, nullptr);
                if (fd < 0) continue;
                // BSD may inherit O_NONBLOCK; RPC handlers use blocking timed I/O.
                const int flags = fcntl(fd, F_GETFL, 0);
                if (flags < 0 || fcntl(fd, F_SETFL, flags & ~O_NONBLOCK) < 0 ||
                    fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) { close(fd); continue; }
                std::lock_guard<std::mutex> lock(mutex);
                if (stopping || connections.size() >= 32) close(fd);
                else { connections.push_back(fd); rpc_ready.notify_one(); }
            }
        });
        const auto temporary = root / "endpoint.tmp";
        { std::ofstream out(temporary); out << address.str() << ' ' << session << '\n'; }
        fs::rename(temporary, root / "endpoint");
    }

    ~Impl() {
        {
            // Serialize the predicate update with condition-variable waiters so
            // notification cannot fall between their check and wait registration.
            std::lock_guard<std::mutex> lock(mutex);
            stopping.store(true);
        }
        // EOF wakes poll immediately without closing a descriptor used by another thread.
        ::shutdown(stop_writer.fd, SHUT_WR);
        rpc_ready.notify_all(); task_ready.notify_all();
        if (accept_thread.joinable()) accept_thread.join();
        for (auto &thread : rpc_threads) if (thread.joinable()) thread.join();
        for (auto &thread : execution_threads) if (thread.joinable()) thread.join();
        for (int fd : connections) close(fd);
    }
};

NetworkServer::NetworkServer(Endpoint bind, std::string host, fs::path root, bool worker, std::function<std::string(const std::string &)> service, TablePublisher publisher, TableReleaseCheck release_check, TableReleaseCheck reconcile)
    : impl_(std::make_unique<Impl>(bind, host, std::move(root), worker, std::move(service), std::move(publisher), std::move(release_check), std::move(reconcile))) {}
NetworkServer::~NetworkServer() = default;
Endpoint NetworkServer::endpoint() const { return impl_->address; }
std::string NetworkServer::incarnation() const { return impl_->session; }
std::string NetworkServer::worker_id() const { return impl_->stable_worker_id; }
void NetworkServer::set_cluster_registration(const std::string &registration) {
    require(registration.empty() || valid_key(registration), "invalid cluster registration");
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->cluster_managed = true; impl_->cluster_registration = registration;
}
void NetworkServer::publish(const std::string &key, const fs::path &file) {
    require(valid_key(key) && fs::is_regular_file(file), "invalid published file");
    std::lock_guard<std::mutex> lock(impl_->mutex);
    require(impl_->objects.emplace(key, file).second, "artifact key already registered");
}
void NetworkServer::start() { impl_->start(); }
void NetworkServer::wait() { if (impl_->accept_thread.joinable()) impl_->accept_thread.join(); }
} // namespace cspark
