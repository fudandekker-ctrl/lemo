#include "lemo/common/environment.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/uri.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/common/detail/sha256.hpp"
#include <curl/curl.h>
#include <array>
#include <charconv>
#include <optional>
#include <cctype>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

namespace lemo {
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("S3 publication: ") + message); }
std::string env(const char *name) { const auto p = lemo::get_environment(name); return p ? p : ""; }
void require_conditional_delete() {
    const auto capability = env("LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED");
    require(capability.empty() || capability == "true" || capability == "false",
        "LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED must be true or false");
    // The built-in endpoint uses the AWS contract. Custom services must be
    // qualified explicitly: some accept If-Match but delete unconditionally.
    require(capability == "true" || (capability.empty() && env("LEMO_STORAGE_S3_ENDPOINT").empty()),
        "conditional DELETE support is not enabled; qualify the backend before setting LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED=true");
}
bool clean(const std::string &s) { return s.find_first_of("\r\n") == std::string::npos; }
struct CurlGlobal {
    CurlGlobal() { require(curl_global_init(CURL_GLOBAL_DEFAULT) == CURLE_OK, "curl initialization failed"); }
    ~CurlGlobal() { curl_global_cleanup(); }
};
struct Source {
    FILE *file = nullptr;
    explicit Source(const std::filesystem::path &path) {
        int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
        require(fd >= 0, "cannot open source");
        struct stat info {};
        if (::fstat(fd, &info) != 0 || !S_ISREG(info.st_mode)) { ::close(fd); throw std::runtime_error("S3 publication: source must be regular"); }
        file = ::fdopen(fd, "rb");
        if (!file) { ::close(fd); throw std::runtime_error("S3 publication: cannot read source"); }
    }
    ~Source() { if (file) std::fclose(file); }
};
std::string encode_path(const std::string &raw) {
    static const char hex[] = "0123456789ABCDEF";
    std::string result;
    for (unsigned char c : raw) {
        if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
            c == '-' || c == '_' || c == '.' || c == '~' || c == '/') result += static_cast<char>(c);
        else { result += '%'; result += hex[c >> 4]; result += hex[c & 15]; }
    }
    return result;
}
size_t discard(char *, size_t size, size_t count, void *) { return size * count; }
size_t read_source(char *data, size_t size, size_t count, void *opaque) {
    auto file = static_cast<FILE *>(opaque);
    const auto n = std::fread(data, 1, size * count, file);
    return std::ferror(file) ? CURL_READFUNC_ABORT : n;
}
struct Request {
    CURL *handle = nullptr;
    curl_slist *headers = nullptr;
    Request() {
        static CurlGlobal global;
        require(curl_version_info(CURLVERSION_NOW)->version_num >= 0x074b00, "libcurl >= 7.75 required");
        handle = curl_easy_init(); require(handle, "curl handle unavailable");
    }
    ~Request() { curl_easy_cleanup(handle); curl_slist_free_all(headers); }
    template <class T> void option(CURLoption key, T value) {
        require(curl_easy_setopt(handle, key, value) == CURLE_OK, "curl configuration failed");
    }
    void header(const std::string &value) {
        require(clean(value), "invalid header value");
        auto next = curl_slist_append(headers, value.c_str()); require(next, "header allocation failed"); headers = next;
    }
    void configure(const std::string &uri) {
        validate_s3_uri(uri);
        const auto slash = uri.find('/', 5);
        const auto bucket = uri.substr(5, slash - 5);
        auto endpoint = env("LEMO_STORAGE_S3_ENDPOINT"), region = env("AWS_REGION"), style = env("LEMO_STORAGE_S3_URL_STYLE"), ssl = env("LEMO_STORAGE_S3_SSL_ENABLED");
        if (region.empty()) region = "us-east-1";
        if (style.empty()) style = "vhost";
        if (ssl.empty()) ssl = "true";
        require(region.find_first_not_of("abcdefghijklmnopqrstuvwxyz0123456789-") == std::string::npos, "invalid region");
        require((style == "vhost" || style == "path") && (ssl == "true" || ssl == "false"), "invalid endpoint style/SSL");
        if (endpoint.empty()) endpoint = "s3." + region + ".amazonaws.com";
        require(endpoint.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-:") == std::string::npos,
            "endpoint must be a hostname with optional port");
        const auto key = env("AWS_ACCESS_KEY_ID"), secret = env("AWS_SECRET_ACCESS_KEY"), token = env("AWS_SESSION_TOKEN");
        require(!key.empty() && !secret.empty() && clean(key) && clean(secret) && clean(token), "credential pair required");
        const auto url = std::string(ssl == "true" ? "https://" : "http://") +
            (style == "vhost" ? bucket + "." : "") + endpoint +
            (style == "path" ? "/" + bucket : "") + encode_path(uri.substr(slash));
        option(CURLOPT_URL, url.c_str());
        option(CURLOPT_PATH_AS_IS, 1L);
        option(CURLOPT_FOLLOWLOCATION, 0L);
        option(CURLOPT_NOSIGNAL, 1L);
        option(CURLOPT_CONNECTTIMEOUT, 10L); option(CURLOPT_TIMEOUT, 300L);
        option(CURLOPT_USERNAME, key.c_str()); option(CURLOPT_PASSWORD, secret.c_str());
        const auto signing = "aws:amz:" + region + ":s3";
        option(CURLOPT_AWS_SIGV4, signing.c_str());
        option(CURLOPT_WRITEFUNCTION, discard);
        if (!token.empty()) header("x-amz-security-token: " + token);
    }
    std::pair<CURLcode, long> perform(const std::atomic<bool> *stop = nullptr, bool *dispatched = nullptr) {
        if (stop) {
            if (stop->load()) throw Cancelled();
            option(CURLOPT_NOPROGRESS, 0L);
            option(CURLOPT_XFERINFOFUNCTION, +[](void *opaque, curl_off_t, curl_off_t, curl_off_t, curl_off_t) -> int {
                return static_cast<const std::atomic<bool> *>(opaque)->load() ? 1 : 0;
            });
            option(CURLOPT_XFERINFODATA, stop);
        }
        option(CURLOPT_HTTPHEADER, headers);
        if(dispatched)*dispatched=true;
        const auto code = curl_easy_perform(handle);
        long status = 0; curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &status);
        return {code, status};
    }
};
struct Comparison {
    FILE *file;
    uint64_t expected, received = 0;
    bool equal = true;
};
size_t compare(char *data, size_t size, size_t count, void *opaque) {
    auto &state = *static_cast<Comparison *>(opaque);
    const auto length = size * count;
    if (length > state.expected - state.received) { state.equal = false; return 0; }
    std::array<char, 65536> buffer{};
    size_t offset = 0;
    while (offset < length) {
        const auto n = std::min(buffer.size(), length - offset);
        if (std::fread(buffer.data(), 1, n, state.file) != n || std::memcmp(buffer.data(), data + offset, n)) {
            state.equal = false; return 0;
        }
        offset += n;
    }
    state.received += length;
    return length;
}
struct ObjectHeaders {
    std::string etag, publication_token, content_range;
    std::optional<uint64_t> content_length;
    bool versioned = false;
    bool object_response = false;
    size_t bytes = 0;
};
size_t object_header(char *data, size_t size, size_t count, void *opaque) {
    auto &headers = *static_cast<ObjectHeaders *>(opaque);
    const auto length = size * count;
    if (length > 8192 || headers.bytes > 65536 - length) return 0;
    headers.bytes += length;
    try {
        std::string line(data, length);
        if (line.rfind("HTTP/", 0) == 0) {
            headers.etag.clear(); headers.publication_token.clear(); headers.content_range.clear();
            headers.content_length.reset(); headers.versioned = false;
            const auto space = line.find(' ');
            headers.object_response = space != std::string::npos && line.substr(space + 1, 3) == "200";
        }
        const auto colon = line.find(':');
        if (colon != std::string::npos) {
            auto name = line.substr(0, colon);
            for (auto &c : name) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            if (name == "x-amz-version-id") headers.versioned = true;
            if (name == "content-range" || name == "content-length") {
                const auto first = line.find_first_not_of(" \t", colon + 1);
                const auto last = line.find_last_not_of(" \t\r\n");
                if (first == std::string::npos || last < first) return 0;
                const auto value = line.substr(first, last - first + 1);
                if (name == "content-range") {
                    if (!headers.content_range.empty()) return 0;
                    headers.content_range = value;
                } else {
                    if (headers.content_length) return 0;
                    uint64_t length = 0;
                    const auto parsed = std::from_chars(value.data(),value.data()+value.size(),length);
                    if (parsed.ec != std::errc{} || parsed.ptr != value.data()+value.size()) return 0;
                    headers.content_length = length;
                }
            }

            if (name == "x-amz-meta-lemo-publication") {
                if (!headers.publication_token.empty()) return 0;
                const auto first = line.find_first_not_of(" \t", colon + 1);
                const auto last = line.find_last_not_of(" \t\r\n");
                if (first == std::string::npos || last < first) return 0;
                headers.publication_token = line.substr(first, last - first + 1);
            }
            if (name == "etag") {
                if (!headers.etag.empty()) return 0;
                const auto first = line.find_first_not_of(" \t", colon + 1);
                const auto last = line.find_last_not_of(" \t\r\n");
                if (first == std::string::npos || last < first) return 0;
                headers.etag = line.substr(first, last - first + 1);
            }
        }
    } catch (...) { return 0; }
    return length;
}
struct RemovalRead {
    Comparison comparison;
    ObjectHeaders headers;
};
size_t removal_body(char *data, size_t size, size_t count, void *opaque) {
    auto &state = *static_cast<RemovalRead *>(opaque);
    if (!state.headers.object_response) return size * count;
    return compare(data, size, count, &state.comparison);
}
S3Removal delete_verified_object(const std::string &uri, const ObjectHeaders &headers) {
    require(!headers.versioned, "versioned object reclamation unsupported");
    require(headers.etag.size() >= 3 && headers.etag.size() <= 1024 &&
        headers.etag.front() == '"' && headers.etag.back() == '"', "missing/invalid object ETag");
    for (size_t i = 1; i + 1 < headers.etag.size(); ++i) {
        const auto c = static_cast<unsigned char>(headers.etag[i]);
        require(c >= 0x21 && c <= 0x7e && c != '"' && c != '\\', "invalid object ETag");
    }
    Request remove; remove.configure(uri);
    remove.option(CURLOPT_CUSTOMREQUEST, "DELETE");
    remove.header("If-Match: " + headers.etag);
    const auto [removed, response] = remove.perform();
    if (removed == CURLE_OK && response == 204) return S3Removal::Removed;
    if (removed == CURLE_OK && response == 404) return S3Removal::AlreadyAbsent;
    if (removed == CURLE_OK && response == 412) throw std::runtime_error("S3 reclamation: object changed before deletion");
    throw PublicationUncertain("S3 deletion outcome uncertain; retry fenced reclamation (HTTP " + std::to_string(response) + ")");
}
void unchanged(const std::filesystem::path &path, const FileFingerprint &before) {
    const auto after = fingerprint_local_file(path);
    require(after.bytes == before.bytes && after.sha256 == before.sha256, "source changed during request");
}
}
S3ObjectIdentity inspect_s3_object(const std::string &uri) {
    Request request; request.configure(uri);
    ObjectHeaders headers;
    request.option(CURLOPT_NOBODY,1L);
    request.option(CURLOPT_HEADERFUNCTION,object_header);
    request.option(CURLOPT_HEADERDATA,&headers);
    const auto [code,status]=request.perform();
    require(code==CURLE_OK,"warehouse HEAD transport failed");
    require(!headers.versioned,"versioned S3 warehouse unsupported");
    if(status==404)throw S3ObjectNotFound("S3 warehouse object not found");
    require(status==200 && headers.content_length.has_value(),"warehouse HEAD failed or length missing");
    require(headers.etag.size()>=3 && headers.etag.size()<=1024 &&
        headers.etag.front()=='"' && headers.etag.back()=='"',"missing/invalid warehouse ETag");
    for(size_t i=1;i+1<headers.etag.size();++i) {
        const auto c=static_cast<unsigned char>(headers.etag[i]);
        require(c>=0x21 && c<=0x7e && c!='"' && c!='\\',"invalid warehouse ETag");
    }
    return {*headers.content_length,headers.etag};
}
std::string read_s3_object_range(const std::string &uri,const S3ObjectIdentity &identity,
    uint64_t offset,uint64_t length) {
    require(length>0 && length<=8*1024*1024 && offset<=identity.bytes &&
        length<=identity.bytes-offset,"invalid S3 warehouse range");
    Request request;request.configure(uri);
    request.header("If-Match: "+identity.etag);
    request.header("Range: bytes="+std::to_string(offset)+"-"+std::to_string(offset+length-1));
    ObjectHeaders headers;
    struct Read {std::string bytes;uint64_t limit;};
    Read output{{},length};output.bytes.reserve(length);
    request.option(CURLOPT_HEADERFUNCTION,object_header);request.option(CURLOPT_HEADERDATA,&headers);
    request.option(CURLOPT_WRITEFUNCTION,+[](char *data,size_t size,size_t count,void *opaque)->size_t {
        auto &output=*static_cast<Read *>(opaque);
        if(count && size>SIZE_MAX/count)return 0;
        const auto bytes=size*count;
        if(bytes>output.limit-output.bytes.size())return 0;
        try {output.bytes.append(data,bytes);}catch (...) {return 0;}
        return bytes;
    });
    request.option(CURLOPT_WRITEDATA,&output);
    const auto [code,status]=request.perform();
    require(code==CURLE_OK && status==206 && !headers.versioned && headers.etag==identity.etag &&
        output.bytes.size()==length && headers.content_range=="bytes "+std::to_string(offset)+"-"+
        std::to_string(offset+length-1)+"/"+std::to_string(identity.bytes),
        "S3 warehouse range changed or incomplete");
    return output.bytes;
}
S3Removal remove_s3_object_identity(const std::string &uri,const S3ObjectIdentity &identity) {
    require_conditional_delete();
    try {
        const auto current=inspect_s3_object(uri);
        require(current.bytes==identity.bytes && current.etag==identity.etag,"S3 warehouse identity changed before deletion");
    } catch(const S3ObjectNotFound &) {return S3Removal::AlreadyAbsent;}
    ObjectHeaders headers;headers.etag=identity.etag;
    return delete_verified_object(uri,headers);
}
S3FileReceipt publish_s3_file(const std::filesystem::path &source, const std::string &uri,
    const std::atomic<bool> *stop, const std::string &publication_token, bool *dispatched) {
    if(dispatched)*dispatched=false;
    if (stop && stop->load()) throw Cancelled();
    const auto fingerprint = fingerprint_local_file(source);
    require(fingerprint.bytes <= 5ULL * 1024 * 1024 * 1024, "single PUT exceeds 5 GiB");
    Source input(source);
    Request request; request.configure(uri);
    request.header("If-None-Match: *");
    if (!publication_token.empty()) {
        require(publication_token.size() == 64 && publication_token.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid publication token");
        request.header("x-amz-meta-lemo-publication: " + publication_token);
    }
    request.header("x-amz-content-sha256: " + fingerprint.sha256);
    request.option(CURLOPT_UPLOAD, 1L);
    request.option(CURLOPT_READFUNCTION, read_source);
    request.option(CURLOPT_READDATA, input.file);
    request.option(CURLOPT_INFILESIZE_LARGE, static_cast<curl_off_t>(fingerprint.bytes));
    const auto [code, status] = request.perform(stop,dispatched);
    if (stop && stop->load()) throw PublicationUncertain("S3 publication cancelled after dispatch; inspect reserved object");
    if (code == CURLE_OK && status == 412) throw S3ObjectExists("S3 publication: destination exists");
    if (code != CURLE_OK || status != 200)
        throw PublicationUncertain("S3 publication outcome uncertain; inspect reserved object (HTTP " + std::to_string(status) + ")");
    try { unchanged(source, fingerprint); }
    catch (...) { throw PublicationUncertain("S3 publication source changed; inspect reserved object"); }
    if (stop && stop->load()) throw PublicationUncertain("S3 publication cancelled after dispatch; inspect reserved object");
    return {uri, fingerprint.bytes, fingerprint.sha256};
}
bool verify_s3_file(const std::filesystem::path &source, const std::string &uri) {
    const auto fingerprint = fingerprint_local_file(source);
    Source input(source);
    Request request; request.configure(uri);
    Comparison comparison{input.file, fingerprint.bytes};
    request.option(CURLOPT_WRITEFUNCTION, compare); request.option(CURLOPT_WRITEDATA, &comparison);
    const auto [code, status] = request.perform();
    unchanged(source, fingerprint);
    if (status == 404) return false;
    require(status == 200, "object verification HTTP failure");
    if (!comparison.equal) { require(!std::ferror(input.file), "source read failed"); return false; }
    require(code == CURLE_OK, "object verification transport failure");
    return comparison.received == fingerprint.bytes;
}
bool verify_s3_receipt(const std::string &uri, const FileFingerprint &expected, const std::string &publication_token,
                       const std::atomic<bool> *stop) {
    require(expected.bytes <= 5ULL * 1024 * 1024 * 1024 && expected.sha256.size() == 64 &&
        expected.sha256.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid expected receipt");
    struct Read {
        detail::Sha256 digest;
        uint64_t expected, received = 0;
        bool oversized = false, failed = false;
        explicit Read(uint64_t size) : expected(size) {}
    } state(expected.bytes);
    Request get; get.configure(uri);
    get.option(CURLOPT_WRITEFUNCTION, +[](char *data, size_t size, size_t count, void *opaque) -> size_t {
        auto &state = *static_cast<Read *>(opaque);
        const auto length = size * count;
        if (length > state.expected - state.received) { state.oversized = true; return 0; }
        try { state.digest.update(data, length); state.received += length; }
        catch (...) { state.failed = true; return 0; }
        return length;
    });
    get.option(CURLOPT_WRITEDATA, &state);
    ObjectHeaders headers;
    get.option(CURLOPT_HEADERFUNCTION, object_header); get.option(CURLOPT_HEADERDATA, &headers);
    const auto [code, status] = get.perform(stop);
    if(stop && stop->load())throw Cancelled();
    if (status == 404) return false;
    require(status == 200, "receipt verification HTTP failure");
    require(!state.failed, "receipt digest failed");
    if (state.oversized) return false;
    require(code == CURLE_OK, "receipt verification transport failure");
    return (publication_token.empty() || headers.publication_token == publication_token) &&
        state.received == expected.bytes && detail::finish_hex(state.digest) == expected.sha256;
}
bool s3_object_absent(const std::string &uri) {
    Request head; head.configure(uri);
    ObjectHeaders headers;
    head.option(CURLOPT_NOBODY, 1L);
    head.option(CURLOPT_HEADERFUNCTION, object_header); head.option(CURLOPT_HEADERDATA, &headers);
    const auto [code, status] = head.perform();
    require(code == CURLE_OK && (status == 200 || status == 404), "object absence check failed");
    require(!headers.versioned, "versioned object absence unsupported");
    return status == 404;
}
S3Removal remove_s3_receipt(const std::string &uri, const FileFingerprint &expected) {
    require_conditional_delete();
    require(expected.bytes <= 5ULL * 1024 * 1024 * 1024 && expected.sha256.size() == 64 &&
        expected.sha256.find_first_not_of("0123456789abcdef") == std::string::npos, "invalid expected receipt");
    struct Read {
        detail::Sha256 digest;
        ObjectHeaders headers;
        uint64_t expected, received = 0;
        explicit Read(uint64_t bytes) : expected(bytes) {}
    } state(expected.bytes);
    Request get; get.configure(uri);
    get.option(CURLOPT_HEADERFUNCTION, object_header); get.option(CURLOPT_HEADERDATA, &state.headers);
    get.option(CURLOPT_WRITEFUNCTION, +[](char *data, size_t size, size_t count, void *opaque) -> size_t {
        auto &state = *static_cast<Read *>(opaque);
        const auto length = size * count;
        if (!state.headers.object_response) return length;
        if (length > state.expected - state.received) return 0;
        try { state.digest.update(data, length); state.received += length; }
        catch (...) { return 0; }
        return length;
    });
    get.option(CURLOPT_WRITEDATA, &state);
    const auto [code, status] = get.perform();
    if (code == CURLE_OK && status == 404) return S3Removal::AlreadyAbsent;
    require(status == 200 && code == CURLE_OK, "reclamation receipt GET failed or incomplete");
    require(state.received == expected.bytes && detail::finish_hex(state.digest) == expected.sha256,
        "reclamation content differs from acknowledgement");
    return delete_verified_object(uri, state.headers);
}
S3Removal remove_s3_file(const std::filesystem::path &source, const std::string &uri,
    const FileFingerprint &expected) {
    require_conditional_delete();
    unchanged(source, expected);
    Source input(source);
    Request get; get.configure(uri);
    RemovalRead state{{input.file, expected.bytes}, {}};
    auto &comparison = state.comparison; auto &headers = state.headers;
    get.option(CURLOPT_WRITEFUNCTION, removal_body); get.option(CURLOPT_WRITEDATA, &state);
    get.option(CURLOPT_HEADERFUNCTION, object_header); get.option(CURLOPT_HEADERDATA, &headers);
    const auto [code, status] = get.perform();
    unchanged(source, expected);
    if (status == 404 && code == CURLE_OK) return S3Removal::AlreadyAbsent;
    // A bounded comparison may stop on an error body; never interpret that as
    // object identity evidence, nor delete after an incomplete GET.
    require(status == 200, "reclamation GET failed");
    require(comparison.equal && comparison.received == expected.bytes, "reclamation content differs from acknowledgement");
    require(code == CURLE_OK, "reclamation GET incomplete");
    return delete_verified_object(uri, headers);
}
} // namespace lemo
