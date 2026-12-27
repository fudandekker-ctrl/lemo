#include "lemo/common/environment.hpp"
#include "warehouse.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include "lemo/common/durable_metadata.hpp"
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>
#include <algorithm>
#include <charconv>
#include "lemo/storage/uri.hpp"
#include <cerrno>
#include <csignal>
#include <spawn.h>
#include <sys/wait.h>
#include <thread>
#include <random>
#include <cmath>
#include <cstdlib>
#include <fstream>
extern char **environ;

namespace lemo::metadata {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) { if (!ok) throw MetadataError(MetadataErrorCode::IO, message); }
std::string env(const char *name) { const auto value = lemo::get_environment(name); return value ? value : ""; }
bool namespace_token(std::string_view token) {
    return token.size() == 64 && token.find_first_not_of("0123456789abcdef") == token.npos;
}
bool generated_cache_name(std::string_view name) {
    // publish_local_file/bytes can leave their private staging link on a crash.
    if (name.starts_with(".lemo-publish-")) {
        name.remove_prefix(std::string_view(".lemo-publish-").size());
        const auto split = name.find('-');
        const auto generated_number = [](std::string_view value) {
            unsigned result;
            if (value.empty() || (value.size() > 1 && value.front() == '0')) return false;
            const auto end = value.data() + value.size();
            const auto parsed = std::from_chars(value.data(), end, result);
            return parsed.ec == std::errc{} && parsed.ptr == end;
        };
        return split != name.npos && generated_number(name.substr(0, split)) && generated_number(name.substr(split + 1));
    }
    if (name.ends_with(".download")) name.remove_suffix(9);
    else if (name.ends_with(".publish")) name.remove_suffix(8);
    return namespace_token(name);
}
void check_cache_paths(const fs::path &path) {
    for (const auto &parent : {path.parent_path().parent_path(), path.parent_path()})
        if (!fs::is_directory(fs::symlink_status(parent)))
            throw std::system_error(std::make_error_code(std::errc::not_a_directory), "invalid warehouse cache root");
    for (const auto suffix : {"", ".download", ".publish"}) {
        const auto status = fs::symlink_status(path.string() + suffix);
        if (fs::exists(status) && !fs::is_regular_file(status))
            throw std::system_error(std::make_error_code(std::errc::invalid_argument), "invalid warehouse cache file");
    }
}
std::string inode_alias(const std::string &uri, std::string_view inode) {
    require(!inode.empty() && inode.find_first_not_of("0123456789") == inode.npos, "invalid HDFS inode");
    return uri.substr(0, uri.find('/', 7)) + "/.reserved/.inodes/" + std::string(inode);
}
}
WarehouseCache::WarehouseCache(const fs::path &root) : directory_(root / "tmp") {
    // The Catalog service owns service.lock before constructing its warehouse.
    fs::create_directory(directory_);
    require(fs::is_directory(fs::symlink_status(directory_)), "invalid Catalog temporary directory");
    for (const auto name : {"warehouse-cache", "maintenance-cache"}) {
        fs::create_directory(directory_ / name);
        const auto dir = directory_ / name;
        require(fs::is_directory(fs::symlink_status(dir)), "invalid warehouse cache directory");
        for (const auto &file : fs::directory_iterator(dir)) {
            if (generated_cache_name(file.path().filename().string()) && fs::is_regular_file(file.symlink_status()))
                fs::remove(file.path());
        }
    }
}

WarehouseCache::File WarehouseCache::pin(bool maintenance, const std::string &uri) {
    const auto path = directory_ / (maintenance ? "maintenance-cache" : "warehouse-cache") /
                      fingerprint_bytes(uri).sha256;
    std::lock_guard guard(mutex_);
    check_cache_paths(path);
    auto found = files_.find(path);
    if (found == files_.end())
        found = files_.emplace(path, Entry{std::make_shared<const fs::path>(path), Clock::now()}).first;
    else found->second.accessed = Clock::now();
    return found->second.path;
}

void WarehouseCache::sweep(Clock::time_point now, uint64_t budget) {
    struct Candidate {
        fs::path path;
        Clock::time_point accessed;
        uint64_t bytes = 0;
    };
    std::vector<Candidate> idle;
    {
        std::lock_guard guard(mutex_);
        for (const auto &[path, entry] : files_)
            if (entry.path.use_count() == 1) idle.push_back({path, entry.accessed});
    }
    // Never count active I/O against the idle cache budget or hold the index
    // lock for a directory scan, sorting, or remote reads.
    uint64_t total = 0;
    std::error_code failure;
    for (auto &entry : idle) {
        try {
            check_cache_paths(entry.path);
            if (fs::is_regular_file(fs::symlink_status(entry.path))) entry.bytes = fs::file_size(entry.path);
            total += entry.bytes;
        } catch (const std::system_error &error) {
            failure = error.code();
            entry.path.clear();
        }
    }
    std::sort(idle.begin(), idle.end(), [](const auto &a, const auto &b) { return a.accessed < b.accessed; });
    for (const auto &entry : idle) {
        if (entry.path.empty()) continue;
        const bool evict = total > budget || !entry.bytes || now - entry.accessed >= std::chrono::minutes(10);
        std::lock_guard guard(mutex_);
        auto found = files_.find(entry.path);
        if (found == files_.end() || found->second.accessed != entry.accessed ||
            found->second.path.use_count() != 1) continue;
        // Keep failed deletes indexed so the next sweep can retry them.
        try { check_cache_paths(entry.path); }
        catch (const std::system_error &error) { failure = error.code(); continue; }
        std::error_code error;
        fs::remove(entry.path.string() + ".download", error);
        if (!error) fs::remove(entry.path.string() + ".publish", error);
        if (!error && evict) fs::remove(entry.path, error);
        if (error) failure = error;
        else if (evict) {
            total -= entry.bytes;
            files_.erase(found);
        }
    }
    if (failure) throw std::system_error(failure, "clean warehouse cache");
}

void Warehouse::sweep_cache() const {
    if (cache_) cache_->sweep(WarehouseCache::Clock::now());
}

Warehouse::Warehouse(const fs::path &root, bool existing_catalog, const fs::path &instance) : root_(root) {
    const auto configured = env("LEMO_METADATA_WAREHOUSE_URI");
    require(configured.starts_with("hdfs://") || configured.starts_with("s3://"), "remote warehouse required");
    const auto record = root_ / "warehouse.txt";
    if (fs::exists(record)) {
        std::ifstream in(record);
        std::getline(in, location_);
        require(in.good() && configured == location_, "warehouse configuration changed");
    } else {
        require(!existing_catalog, "missing warehouse binding for existing Catalog");
        location_ = configured;
    }
    if (location_.rfind("hdfs://", 0) == 0) {
        validate_hdfs_uri(location_);
        require(location_.back() != '/', "warehouse URI must not end in slash");
        authority_ = env("LEMO_STORAGE_HDFS_AUTHORITY");
        user_ = env("LEMO_STORAGE_HDFS_USER");
        const auto slash = location_.find('/', 7);
        require(location_.substr(7, slash - 7) == authority_, "warehouse authority mismatch");
        if (hdfs_backend_uses_webhdfs()) {
            hdfs_ = std::make_unique<WebHdfsReader>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"), authority_, user_);
        } else {
            require(native_hdfs_writer_available(), "native HDFS warehouse writer was not built");
            rpc_endpoint_ = env("LEMO_STORAGE_HDFS_RPC_ENDPOINT");
            hadoop_conf_ = env("HADOOP_CONF_DIR");
            native_hdfs_ = native_hdfs_backend(rpc_endpoint_, authority_, user_, HdfsNativeScope::Warehouse);
        }
    } else {
        validate_s3_uri(location_);
        require(location_.back()!='/',"warehouse URI must not end in slash");
        s3_=true;
    }
    cache_ = std::make_shared<WarehouseCache>(instance.empty() ? root_ : instance);
    if (!fs::exists(record)) publish_local_bytes(location_ + "\n", record);
}
std::shared_ptr<Warehouse> Warehouse::independent_reader(bool maintenance_cache) const {
    auto result=std::shared_ptr<Warehouse>(new Warehouse);
    result->root_=root_;result->location_=location_;result->s3_=s3_;
    result->gc_namespace_mutex_=gc_namespace_mutex_;
    result->cache_ = cache_;
    result->maintenance_cache_ = maintenance_cache || maintenance_cache_;
    if(!maintenance_cache)result->cache_locks_=cache_locks_;
    if (maintenance_cache && remote() && !s3_) {
        result->lease_client_ = env("LEMO_METADATA_HDFS_LEASE_CLIENT_PATH");
        if (!result->lease_client_.empty()) {
            result->lease_rpc_ = env("LEMO_STORAGE_HDFS_RPC_ENDPOINT");
            require(fs::path(result->lease_client_).is_absolute() && fs::is_regular_file(result->lease_client_),
                    "HDFS lease recovery requires an absolute Hadoop hdfs executable");
            require(!result->lease_rpc_.empty() && result->lease_rpc_.find(':') != std::string::npos &&
                    result->lease_rpc_.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-:[]") == std::string::npos,
                    "HDFS lease recovery requires a native NameNode RPC host:port for this warehouse");
        }
    }
    if (hdfs_) result->hdfs_ = std::make_unique<WebHdfsReader>(hdfs_->independent_reader());
    if (native_hdfs_) {
        result->rpc_endpoint_ = rpc_endpoint_;
        result->authority_ = authority_;
        result->user_ = user_;
        result->hadoop_conf_ = hadoop_conf_;
        result->native_hdfs_ = native_hdfs_backend(rpc_endpoint_, authority_, user_, HdfsNativeScope::Warehouse);
    }
    return result;
}
void Warehouse::require_gc_namespace(std::string_view token) const {
    require(remote() && namespace_token(token), "invalid HDFS GC namespace identity");
    const auto marker = location_ + "/.lemo-gc-namespace-" + std::string(token);
    require(range(marker, 0, token.size()) == token, "HDFS GC namespace marker differs");
}
std::string Warehouse::gc_namespace() const {
    require(remote(), "GC namespace identity requires HDFS");
    std::lock_guard lock(*gc_namespace_mutex_);
    const auto record = root_ / (s3_ ? "s3-gc-namespace" : "hdfs-gc-namespace");
    const auto pending = root_ / (s3_ ? "s3-gc-namespace.pending" : "hdfs-gc-namespace.pending");
    if (fs::exists(record)) {
        const auto token = durable_metadata::read(record);
        require_gc_namespace(token);
        return token;
    }
    if (!fs::exists(pending)) {
        std::random_device random;
        std::string entropy;
        for (int i = 0; i < 8; ++i) entropy += std::to_string(random()) + ":";
        durable_metadata::write(pending, fingerprint_bytes(entropy).sha256);
    }
    auto token = durable_metadata::read(pending);
    require(namespace_token(token), "invalid pending HDFS GC namespace identity");
    const auto marker = location_ + "/.lemo-gc-namespace-" + token;
    const auto source = root_ / (s3_ ? "s3-gc-namespace.payload" : "hdfs-gc-namespace.payload");
    if (!exists(marker)) {
        // A prior interrupted bootstrap can leave this private staging file.
        fs::remove(source);
        publish_local_bytes(token, source);
        publish(marker, source);
    }
    require_gc_namespace(token);
    fs::remove(source);
    fs::rename(pending, record);
    durable_metadata::sync_directory(root_);
    return token;
}
void Warehouse::check(const std::string &uri) const {
    if (remote()) {
        if(s3_)validate_s3_uri(uri);
        else validate_hdfs_uri(uri);
        require(uri.rfind(location_ + "/", 0) == 0, "object outside managed HDFS warehouse");
    } else {
        const fs::path p(uri);
        require(p.is_absolute() && p.lexically_normal() == p && !fs::is_symlink(p), "invalid local warehouse object");
        const auto relative = fs::weakly_canonical(p.parent_path()).lexically_relative(root_);
        require(!relative.empty() && *relative.begin() != "..", "object outside managed warehouse");
    }
}
std::pair<uint64_t, std::string> Warehouse::status(const std::string &uri) const {
    check(uri);
    if(s3_) {
        const auto info=inspect_s3_object(uri);
        return {info.bytes,info.etag};
    }
    std::string json;
    try {
        if (native_hdfs_) {
            const auto info = native_hdfs_->stat(uri);
            require(!info.file_id.empty() && info.file_id != "0", "missing native HDFS file identity");
            return {info.bytes, std::to_string(info.modified) + ":" + info.file_id};
        }
        json = hdfs_->status_json(uri);
    }
    catch (const HdfsObjectNotFound &) { throw; }
    catch (const std::exception &error) { throw MetadataError(MetadataErrorCode::IO, error.what()); }
    google::protobuf::Struct document;
    require(google::protobuf::util::JsonStringToMessage(json, &document).ok(), "invalid HDFS FileStatus JSON");
    const auto entry = document.fields().find("FileStatus");
    require(entry != document.fields().end() && entry->second.has_struct_value(), "missing HDFS FileStatus");
    const auto &fields = entry->second.struct_value().fields();
    const auto type = fields.find("type");
    require(type != fields.end() && type->second.string_value() == "FILE", "HDFS object is not a file");
    const auto number = [&](const char *key) {
        const auto value = fields.find(key);
        require(value != fields.end() && value->second.has_number_value(), "missing HDFS status integer");
        const auto n = value->second.number_value();
        // Struct uses doubles: reject values outside its exact integer domain.
        require(std::isfinite(n) && n >= 0 && n <= 9007199254740991.0 && std::floor(n) == n,
                "HDFS status integer outside exact supported range");
        return static_cast<uint64_t>(n);
    };
    const auto bytes = number("length"), modified = number("modificationTime");
    const auto id = fields.contains("fileId") ? std::to_string(number("fileId")) : "";
    return {bytes, std::to_string(modified) + ":" + id};
}
bool Warehouse::exists(const std::string &uri) const {
    check(uri);
    if (!remote()) return fs::exists(uri);
    try { (void)status(uri); return true; } catch (const HdfsObjectNotFound &) { return false; } catch(const S3ObjectNotFound &) {return false;}
}
WarehouseCache::File Warehouse::stage(const std::string &uri) const {
    check(uri);
    if (!remote()) return std::make_shared<const fs::path>(uri);
    return cache_->pin(maintenance_cache_, uri);
}
WarehouseIdentity Warehouse::inspect(const std::string &uri) const {
    check(uri);require(remote(),"identity requires remote warehouse");const auto value=status(uri);
    return {value.first,std::to_string(value.first)+":"+value.second};
}
bool Warehouse::closed(const std::string &uri) const {
    check(uri);
    if(s3_) {(void)inspect_s3_object(uri);return true;}
    return hdfs_closed(uri);
}
bool Warehouse::hdfs_closed(const std::string &uri) const {
    require(hdfs(),"close status requires HDFS");
    if (native_hdfs_) return native_hdfs_->closed(uri);
    google::protobuf::Struct response;
    require(google::protobuf::util::JsonStringToMessage(hdfs_->located_blocks_json(uri),&response).ok(),
            "invalid HDFS LocatedBlocks JSON");
    const auto blocks=response.fields().find("LocatedBlocks");
    require(blocks!=response.fields().end() && blocks->second.has_struct_value(),"missing HDFS LocatedBlocks");
    const auto &fields=blocks->second.struct_value().fields();
    const auto open=fields.find("isUnderConstruction");
    require(open!=fields.end() && open->second.has_bool_value(),"missing HDFS construction state");
    return !open->second.bool_value();
}
std::string Warehouse::identity(const std::string &uri) const {return inspect(uri).token;}
uint64_t Warehouse::size(const std::string &uri) const {check(uri);return remote()?status(uri).first:fs::file_size(uri);}
std::string Warehouse::range(const std::string &uri,uint64_t offset,uint64_t length) const {
    check(uri);
    require(remote(), "range requires remote warehouse");
    if(s3_)return read_s3_object_range(uri,inspect_s3_object(uri),offset,length);
    if (hdfs_) return hdfs_->read_range(uri, offset, length);
    require(length > 0 && length <= 8 * 1024 * 1024, "invalid HDFS read range");
    std::string data(length, '\0');
    native_hdfs_->read_range(uri, offset, data.data(), length);
    return data;
}
FileFingerprint Warehouse::remote_fingerprint(const std::string &uri, uint64_t bytes) const {
    if (hdfs_) return hdfs_->fingerprint_result(uri, bytes, [] {});
    FingerprintStream digest;
    for (uint64_t offset = 0; offset < bytes;) {
        const auto data = range(uri, offset, std::min<uint64_t>(8 * 1024 * 1024, bytes - offset));
        digest.append(data.data(), data.size());
        offset += data.size();
    }
    return digest.finish();
}
FileFingerprint Warehouse::fingerprint(const std::string &uri, uint64_t bytes) const {
    check(uri);
    if (!remote()) return fingerprint_local_file(uri);
    const auto before = status(uri);
    require(before.first == bytes, "HDFS object length changed");
    auto result = remote_fingerprint(uri, bytes);
    require(status(uri) == before, "HDFS object changed during verification");
    return result;
}
WarehouseCache::File Warehouse::read(const std::string &uri, uint64_t limit) const {
    const auto file = stage(uri);
    if (!remote()) return file;
    // Serialize the full cold download/publication, not just individual HTTPs.
    // Independent readers of one cache share stripes; maintenance owns its pool.
    std::lock_guard cache_guard((*cache_locks_)[std::hash<std::string>{}(uri)%cache_locks_->size()]);
    const auto before = status(uri);
    require(before.first <= limit, "HDFS object exceeds read limit");
    const auto &path = *file;
    if (fs::exists(path)) {
        const auto local = fingerprint_local_file(path);
        // Reuse the already captured identity/size. Calling fingerprint() here
        // would repeat its initial status lookup for the same immutable read.
        const auto remote = remote_fingerprint(uri, before.first);
        require(status(uri)==before, "HDFS object changed during cache verification");
        require(local.bytes == remote.bytes && local.sha256 == remote.sha256, "cached immutable HDFS object changed");
        return file;
    }
    const auto temporary = path.string() + ".download";
    std::ofstream out(temporary, std::ios::binary | std::ios::trunc);
    require(bool(out), "cannot stage HDFS object");
    for (uint64_t offset = 0; offset < before.first;) {
        const auto data = range(uri, offset, std::min<uint64_t>(8 * 1024 * 1024, before.first - offset));
        out.write(data.data(), data.size());
        require(bool(out), "cannot write HDFS staging file");
        offset += data.size();
    }
    out.close(); require(!out.fail(), "cannot close HDFS staging file");
    require(status(uri) == before, "HDFS object changed during download");
    publish_local_file(temporary, path);
    fs::remove(temporary);
    return file;
}
void Warehouse::publish(const std::string &uri, const fs::path &source) const {
    check(uri);
    if (!remote()) { publish_local_file(source, uri); return; }
    if(s3_) {(void)publish_s3_file(source,uri);return;}
    // Match HadoopOutputFile: exclusive CREATE + successful stream close is the
    // storage completion boundary. WebHDFS returns 201 only after out.close().
    // Exclusive CREATE remains authoritative even when a client probes first.
    // Never reopen our own closed output or replay an unknown CREATE.
    if (hdfs_) {
        hdfs_->create_result(uri, source);
        return;
    }
    std::ifstream in(source, std::ios::binary);
    require(bool(in), "cannot open native HDFS warehouse output");
    NativeHdfsWriter writer("hdfs://" + rpc_endpoint_, hadoop_conf_, user_, uri.substr(uri.find('/', 7)));
    writer.ready();
    std::array<char, 65536> buffer;
    while (in.read(buffer.data(), buffer.size()) || in.gcount())
        writer.append(buffer.data(), static_cast<uint64_t>(in.gcount()));
    require(!in.bad() && in.eof(), "cannot read native HDFS warehouse output");
    writer.close();
}
void Warehouse::publish_bytes(const std::string &uri, std::string_view bytes) const {
    check(uri);
    if (!remote()) {
        publish_local_bytes(bytes, uri);
        return;
    }

    // Use a separate staging name so a concurrent reader of a newly
    // committed URI cannot confuse publication staging with its read cache.
    const auto file = stage(uri);
    const auto staging = fs::path(file->string() + ".publish");
    publish_local_bytes(bytes, staging);
    try {
        publish(uri, staging);
    } catch (...) {
        std::error_code ignored;
        fs::remove(staging, ignored);
        throw;
    }
    std::error_code ignored;
    fs::remove(staging, ignored);
}
int Warehouse::run_lease_client(std::vector<std::string> args) const {
    using namespace std::chrono;
    args.insert(args.begin(), lease_client_);
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    posix_spawnattr_t attributes;
    require(posix_spawnattr_init(&attributes) == 0, "initialize HDFS lease client");
    int code = posix_spawnattr_setpgroup(&attributes, 0);
    if (!code) code = posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETPGROUP);
    pid_t child = -1;
    if (!code) code = posix_spawn(&child, lease_client_.c_str(), nullptr, &attributes, argv.data(), environ);
    posix_spawnattr_destroy(&attributes);
    require(code == 0, "start HDFS lease client");
    const auto deadline = steady_clock::now() + seconds(10);
    int status = 0;
    for (;;) {
        const auto waited = waitpid(child, &status, WNOHANG);
        // Hadoop may return before asynchronous block recovery completes.
        // Only a later storage probe authorizes deleting the file.
        if (waited == child) return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
        require(waited >= 0 || errno == EINTR, "wait for HDFS lease client");
        if (steady_clock::now() >= deadline) {
            kill(-child, SIGKILL);
            while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
            throw MetadataError(MetadataErrorCode::IO, "HDFS lease client timed out");
        }
        std::this_thread::sleep_for(milliseconds(25));
    }
}
void Warehouse::cleanup_lease_probe() const {
    if (!remote() || s3_) return;
    const auto probe_record = root_ / "hdfs-lease-probe";
    if (fs::exists(probe_record)) {
        const auto previous = durable_metadata::read(probe_record);
        require(previous.starts_with(location_ + "/.lease-check-") &&
                previous.substr((location_ + "/.lease-check-").size()).find_first_not_of("0123456789-") == std::string::npos,
                "invalid stored HDFS lease probe");
        remove(previous);
        durable_metadata::erase(probe_record);
    }
}
void Warehouse::recover_upload_lease(const std::string &alias) {
    using namespace std::chrono;
    const auto now = steady_clock::now();
    if (lease_client_.empty()) return;
    std::erase_if(lease_retry_, [now](const auto &entry) { return entry.second <= now; });
    if (lease_retry_.contains(alias)) return;
    std::erase_if(lease_waiters_, [now](const auto &entry) { return entry.second.second <= now; });
    auto [waiter, inserted] = lease_waiters_.try_emplace(alias, 0, now);
    if (inserted) waiter->second.first = ++lease_ticket_;
    waiter->second.second = now + seconds(30);
    if (now < next_lease_recovery_) return;
    const auto oldest = std::min_element(lease_waiters_.begin(), lease_waiters_.end(),
        [](const auto &left, const auto &right) { return left.second.first < right.second.first; });
    if (oldest != waiter) return;
    lease_waiters_.erase(waiter);
    next_lease_recovery_ = now + seconds(5);
    lease_retry_[alias] = now + seconds(60);

    // A fresh, unpredictable marker created in the warehouse proves that the
    // configured RPC endpoint sees the same namespace before mutating an inode.
    std::random_device random;
    std::string nonce;
    for (int i = 0; i < 8; ++i) nonce += "-" + std::to_string(random());
    const auto marker = location_ + "/.lease-check" + nonce;
    const auto rpc_uri = [&](const std::string &uri) {
        return "hdfs://" + lease_rpc_ + uri.substr(uri.find('/', 7));
    };
    const auto probe_record = root_ / "hdfs-lease-probe";
    cleanup_lease_probe();
    durable_metadata::write(probe_record, marker);
    publish(marker, root_ / "warehouse.txt");
    const auto verified = run_lease_client({"dfs", "-test", "-e", rpc_uri(marker)});
    remove(marker);
    durable_metadata::erase(probe_record);
    require(verified == 0, "HDFS lease RPC endpoint cannot see the warehouse marker");
    if (!hdfs_closed(alias)) {
        next_lease_recovery_ = steady_clock::now() + seconds(5);
        lease_retry_[alias] = steady_clock::now() + seconds(60);
        // The CLI can report failure while asynchronous block recovery is in
        // progress. A subsequent storage probe must confirm closure.
        (void)run_lease_client({"debug", "recoverLease", "-path", rpc_uri(alias), "-retries", "1"});
    }
}
bool Warehouse::remove_closed_upload_inode(const std::string &uri, const std::string &inode) {
    check(uri);
    require(hdfs() && !inode.empty() && inode.find_first_not_of("0123456789")==std::string::npos,
            "invalid HDFS upload inode");
    const auto alias=inode_alias(uri,inode);
    try {
        if (native_hdfs_) (void)native_hdfs_->stat(alias);
        else (void)hdfs_->status_json(alias);
    } catch(const HdfsObjectNotFound &) {
        lease_waiters_.erase(alias);
        return true;
    }
    const auto original_path_matches = [&] {
        try {
            return status(uri).second.ends_with(":" + inode);
        } catch (const HdfsObjectNotFound &) {
            return false;
        }
    };
    if (lease_client_.empty() && !original_path_matches()) return false;
    if (!hdfs_closed(alias)) {
        recover_upload_lease(alias);
        return false;
    }
    lease_waiters_.erase(alias);
    if (!lease_client_.empty() && !original_path_matches()) return false;
    remove_remote(alias);
    return true;
}
void Warehouse::remove_committed_identity(const std::string &uri, std::string_view binding) const {
    check(uri);
    const auto delimiter = binding.find('/');
    require(delimiter != binding.npos, "invalid committed HDFS binding");
    require_gc_namespace(binding.substr(0, delimiter));
    const auto expected = binding.substr(delimiter + 1);
    if(s3_) {
        const auto separator=expected.find(':');
        require(separator!=expected.npos,"invalid committed S3 identity");
        uint64_t bytes=0;
        const auto parsed=std::from_chars(expected.data(),expected.data()+separator,bytes);
        require(parsed.ec==std::errc{} && parsed.ptr==expected.data()+separator,"invalid committed S3 length");
        (void)remove_s3_object_identity(uri,{bytes,std::string(expected.substr(separator+1))});
        return;
    }
    const auto inode_delimiter = expected.rfind(':');
    require(inode_delimiter != expected.npos, "missing committed HDFS inode");
    const auto alias = inode_alias(uri, expected.substr(inode_delimiter + 1));
    const auto inode_absent = [&] {
        if (native_hdfs_) {
            try { (void)native_hdfs_->stat(alias); }
            catch (const HdfsObjectNotFound &) { return true; }
            return false;
        }
        std::string not_found;
        if (!hdfs_->status_json(alias, &not_found).empty()) return false;
        google::protobuf::Struct response;
        require(google::protobuf::util::JsonStringToMessage(not_found, &response).ok(),
                "unconfirmed HDFS inode absence");
        const auto error = response.fields().find("RemoteException");
        require(error != response.fields().end() && error->second.has_struct_value(), "unconfirmed HDFS inode absence");
        const auto &fields = error->second.struct_value().fields();
        const auto type = fields.find("javaClassName");
        require(type != fields.end() && type->second.string_value() == "java.io.FileNotFoundException",
                "unconfirmed HDFS inode absence");
        return true;
    };
    if (inode_absent()) return;
    require(identity(uri) == expected, "committed HDFS object identity changed");
    require(hdfs_closed(alias), "committed HDFS inode is under construction");
    remove_remote(alias);
    require(inode_absent(), "committed HDFS inode still exists after delete");
}
void Warehouse::remove_remote(const std::string &uri) const {
    if (native_hdfs_) native_hdfs_->remove(uri);
    else hdfs_->delete_result(uri);
}
void Warehouse::remove_verified(const std::string &uri,const FileFingerprint &expected) const {
    check(uri);
    if(!s3_) {remove(uri);return;}
    S3ObjectIdentity before;
    try {before=inspect_s3_object(uri);}catch(const S3ObjectNotFound &) {return;}
    require(before.bytes==expected.bytes,"S3 reclamation size changed");
    const auto actual=fingerprint(uri,expected.bytes);
    require(actual.bytes==expected.bytes && actual.sha256==expected.sha256,"S3 reclamation content changed");
    (void)remove_s3_object_identity(uri,before);
}
void Warehouse::remove(const std::string &uri) const {
    check(uri);
    require(!s3_,"S3 removal requires a fenced fingerprint or committed identity");
    if (remote()) remove_remote(uri);
    else { require(fs::remove(uri), "local removal failed"); durable_metadata::sync_directory(fs::path(uri).parent_path()); }
}
}
