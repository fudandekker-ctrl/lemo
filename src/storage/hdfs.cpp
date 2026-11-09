#include "cspark/storage/hdfs.hpp"
#include <mutex>
#include <thread>
#include <chrono>
#include "cspark/common/cancellation.hpp"
#include <curl/curl.h>
#include <charconv>
#include <limits>
#include <stdexcept>
#include <utility>

namespace cspark {
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::invalid_argument(std::string("WebHDFS: ") + message); }
void authority(const std::string &value) {
    require(!value.empty(), "empty authority");
    const auto colon = value.find(':');
    const auto host = value.substr(0, colon);
    require(!host.empty() && host.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789.-") == std::string::npos &&
        host.front() != '.' && host.back() != '.' && host.front() != '-' && host.back() != '-', "invalid authority host");
    if (colon != std::string::npos) {
        const auto port = value.substr(colon + 1);
        unsigned number = 0;
        const auto parsed = std::from_chars(port.data(), port.data() + port.size(), number);
        require(parsed.ec == std::errc{} && parsed.ptr == port.data() + port.size() && number > 0 && number <= 65535 &&
            port == std::to_string(number), "invalid authority port");
    }
}
std::string encode(const std::string &value, bool path) {
    constexpr char digits[] = "0123456789ABCDEF";
    std::string result;
    for (unsigned char c : value) {
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
            c == '-' || c == '_' || c == '.' || c == '~' || (path && c == '/')) result += static_cast<char>(c);
        else { result += '%'; result += digits[c >> 4]; result += digits[c & 15]; }
    }
    return result;
}
struct Response {
    std::string bytes;
    size_t limit;
    static size_t append(char *data, size_t size, size_t count, void *opaque) noexcept {
        auto &self = *static_cast<Response *>(opaque);
        if (size && count > SIZE_MAX / size) return 0;
        const auto length = size * count;
        if (length > self.limit - self.bytes.size()) return 0;
        try { self.bytes.append(data, length); } catch (...) { return 0; }
        return length;
    }
};
struct Curl {
    CURL *handle;
    Curl() {
        static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
        require(initialized == CURLE_OK, "curl initialization failed");
        handle = curl_easy_init(); require(handle, "curl handle unavailable");
    }
    ~Curl() { curl_easy_cleanup(handle); }
    template<class T> void set(CURLoption option, T value) {
        require(curl_easy_setopt(handle, option, value) == CURLE_OK, "curl option failed");
    }
};
int progress(void *state, curl_off_t, curl_off_t, curl_off_t, curl_off_t) noexcept {
    return static_cast<const std::atomic<bool> *>(state)->load() ? 1 : 0;
}
std::string get(Curl &request, const std::string &url, size_t limit, bool secure, const std::atomic<bool> &stopped) {
    if (stopped.load()) throw Cancelled();
    curl_easy_reset(request.handle); // Reset request options, retain this session's connection cache.
    Response response{{}, limit};
    request.set(CURLOPT_URL, url.c_str());
    request.set(CURLOPT_NOPROGRESS, 0L);
    request.set(CURLOPT_XFERINFOFUNCTION, &progress);
    request.set(CURLOPT_XFERINFODATA, &stopped);
    request.set(CURLOPT_PROTOCOLS, CURLPROTO_HTTP | CURLPROTO_HTTPS);
    request.set(CURLOPT_REDIR_PROTOCOLS, secure ? CURLPROTO_HTTPS : CURLPROTO_HTTP | CURLPROTO_HTTPS);
    request.set(CURLOPT_FOLLOWLOCATION, 1L);
    request.set(CURLOPT_MAXREDIRS, 3L);
    request.set(CURLOPT_CONNECTTIMEOUT, 10L);
    request.set(CURLOPT_TIMEOUT, 60L);
    request.set(CURLOPT_NOSIGNAL, 1L);
    request.set(CURLOPT_PATH_AS_IS, 1L);
    request.set(CURLOPT_ACCEPT_ENCODING, "identity");
    request.set(CURLOPT_WRITEFUNCTION, &Response::append);
    request.set(CURLOPT_WRITEDATA, &response);
    const auto code = curl_easy_perform(request.handle);
    if (stopped.load()) throw Cancelled();
    long status = 0;
    require(curl_easy_getinfo(request.handle, CURLINFO_RESPONSE_CODE, &status) == CURLE_OK, "HTTP status unavailable");
    // Never include server bodies, redirects, URLs or user names in errors.
    if (code != CURLE_OK) throw std::runtime_error("WebHDFS: read failed or response exceeded limit");
    if (status != 200) throw std::runtime_error("WebHDFS: unexpected HTTP status " + std::to_string(status));
    return response.bytes;
}
}
struct WebHdfsReader::ReadSession {
    std::mutex mutex;
    Curl request;
};
void validate_hdfs_uri(const std::string &uri) {
    require(uri.rfind("hdfs://", 0) == 0 && uri.size() <= 16384 && uri.find('\0') == std::string::npos &&
        uri.find_first_of("?#[*\\\r\n") == std::string::npos, "expected exact hdfs URI without query or glob");
    const auto slash = uri.find('/', 7);
    require(slash != std::string::npos && slash + 1 < uri.size() && uri.back() != '/', "expected absolute file path");
    authority(uri.substr(7, slash - 7));
    size_t start = slash + 1;
    while (start < uri.size()) {
        const auto end = uri.find('/', start);
        const auto part = uri.substr(start, end == std::string::npos ? end : end - start);
        require(!part.empty() && part != "." && part != "..", "noncanonical HDFS path");
        if (end == std::string::npos) break;
        start = end + 1;
    }
}
WebHdfsReader::WebHdfsReader(std::string endpoint, std::string logical, std::string user)
    : session_(std::make_shared<ReadSession>()), endpoint_(std::move(endpoint)), authority_(std::move(logical)), user_(std::move(user)) {
    authority(authority_);
    const auto scheme = endpoint_.rfind("https://", 0) == 0 ? 8u : (endpoint_.rfind("http://", 0) == 0 ? 7u : 0u);
    require(scheme && endpoint_.size() <= 1024, "expected HTTP(S) endpoint without path");
    authority(endpoint_.substr(scheme));
    require(user_.size() <= 256 && user_.find('\0') == std::string::npos && user_.find_first_of("\r\n") == std::string::npos,
        "invalid simple user");
}
std::string WebHdfsReader::url(const std::string &uri, const std::string &operation) const {
    validate_hdfs_uri(uri);
    const auto slash = uri.find('/', 7);
    require(uri.substr(7, slash - 7) == authority_, "URI authority differs from configured namespace");
    return endpoint_ + "/webhdfs/v1" + encode(uri.substr(slash), true) + "?op=" + operation +
        (user_.empty() ? "" : "&user.name=" + encode(user_, false));
}
void WebHdfsReader::request_stop() const noexcept { stopped_->store(true); }
HdfsReadStats WebHdfsReader::stats() const noexcept {
    return {counters_->status_requests.load(), counters_->range_requests.load(), counters_->failed_requests.load(),
        counters_->status_ns.load(), counters_->range_ns.load(), counters_->range_bytes.load()};
}
std::string WebHdfsReader::measured_get(const std::string &location, uint64_t length, bool range) const {
    auto &count = range ? counters_->range_requests : counters_->status_requests;
    auto &elapsed = range ? counters_->range_ns : counters_->status_ns;
    ++count;
    struct Timer {
        std::atomic<uint64_t> &elapsed;
        std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
        ~Timer() { elapsed.fetch_add(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - start).count())); }
    } timer{elapsed};
    try {
        std::unique_lock<std::mutex> lock(session_->mutex, std::defer_lock);
        while (!lock.try_lock()) {
            if (stopped_->load()) throw Cancelled();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        auto data = get(session_->request, location, static_cast<size_t>(length), endpoint_.rfind("https://", 0) == 0, *stopped_);
        if (range) {
            require(data.size() == length, "short range read");
            counters_->range_bytes.fetch_add(data.size());
        }
        return data;
    } catch (...) { ++counters_->failed_requests; throw; }
}
std::string WebHdfsReader::status_json(const std::string &uri) const {
    return measured_get(url(uri, "GETFILESTATUS"), 1048576, false);
}
std::string WebHdfsReader::read_range(const std::string &uri, uint64_t offset, uint64_t length) const {
    require(length > 0 && length <= 8388608 && offset <= INT64_MAX && length <= static_cast<uint64_t>(INT64_MAX) - offset,
        "invalid range (max 8 MiB)");
    return measured_get(url(uri, "OPEN") + "&offset=" + std::to_string(offset) + "&length=" + std::to_string(length),
        length, true);
}
} // namespace cspark
