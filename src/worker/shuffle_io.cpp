#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/client.hpp"
#include <algorithm>
#include <atomic>
#include <thread>
#include <chrono>
#include <map>
#include <deque>
#include <sstream>
#include <iomanip>
#include "cspark/common/cancellation.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
namespace {
struct ReadLease {
    std::function<void()> release;
    bool active = false;
    ~ReadLease() { if (active) release(); }
};
}
struct BroadcastInputCache::Impl {
    struct Entry {
        std::string query;
        std::filesystem::path path;
        uint64_t bytes = 0;
        bool loading = true, ready = false;
        std::condition_variable changed;
    };
    std::filesystem::path root;
    uint64_t capacity, used = 0, next = 0;
    std::mutex mutex;
    std::map<std::string, std::shared_ptr<Entry>> entries;
    Impl(std::filesystem::path directory, uint64_t bytes) : root(std::filesystem::absolute(directory).lexically_normal()), capacity(bytes) {
        std::filesystem::create_directories(root.parent_path());
        if (!std::filesystem::create_directory(root)) throw std::invalid_argument("broadcast cache requires a new private directory");
    }
    ~Impl() { std::error_code ignored; std::filesystem::remove_all(root, ignored); }
};
BroadcastInputCache::BroadcastInputCache(std::filesystem::path root, uint64_t bytes)
    : impl_(std::make_unique<Impl>(std::move(root), bytes)) {}
BroadcastInputCache::~BroadcastInputCache() = default;
std::optional<BroadcastInputLease> BroadcastInputCache::acquire(const std::string &query, const ShuffleReadRequest &request,
    ShuffleReadBudget &budget, const std::function<void()> &check_cancelled) {
    return acquire_impl(query,request,budget,check_cancelled,false);
}
std::optional<BroadcastInputLease> BroadcastInputCache::acquire_source(const std::string &query, const ShuffleReadRequest &request,
    ShuffleReadBudget &budget, const std::function<void()> &check_cancelled) {
    return acquire_impl(query,request,budget,check_cancelled,true);
}
std::optional<BroadcastInputLease> BroadcastInputCache::acquire_impl(const std::string &query, const ShuffleReadRequest &request,
    ShuffleReadBudget &budget, const std::function<void()> &check_cancelled, bool source) {
    check_cancelled();
    const bool valid=source ? request.source.origin==InputOrigin::CoordinatorSource && request.expected_sha256.empty() :
        request.source.origin==InputOrigin::ExchangeOutput && request.expected_sha256.size()==64 &&
        request.expected_sha256.find_first_not_of("0123456789abcdef")==std::string::npos;
    if (query.empty() || !valid)throw std::invalid_argument("input cache requires fixed source identity or selected block proof");
    std::ostringstream identity;
    identity << source << ' ' << std::quoted(query) << ' ' << std::quoted(request.source.owner.str()) << ' ' << std::quoted(request.source.key)
        << ' ' << request.source.bytes << ' ' << request.expected_sha256;
    const auto key = identity.str();
    std::shared_ptr<Impl::Entry> entry;
    {
        std::unique_lock<std::mutex> lock(impl_->mutex);
        const auto existing = impl_->entries.find(key);
        if (existing != impl_->entries.end()) {
            entry = existing->second;
            while (entry->loading) {
                lock.unlock(); check_cancelled(); lock.lock();
                if (entry->loading) entry->changed.wait_for(lock, std::chrono::milliseconds(50));
            }
            lock.unlock(); check_cancelled();
            if (!entry->ready) return {};
            return BroadcastInputLease{entry->path, entry, false};
        }
        // Bypass instead of waiting while queries retain other cache entries.
        if (!impl_->capacity || request.source.bytes > impl_->capacity - impl_->used || impl_->entries.size() >= 4096 || impl_->next == UINT64_MAX) return {};
        entry = std::make_shared<Impl::Entry>(); entry->query = query; entry->bytes = request.source.bytes;
        entry->path = impl_->root / std::to_string(impl_->next++) / "data.parquet";
        impl_->entries.emplace(key, entry); impl_->used += entry->bytes;
    }
    try {
        std::filesystem::create_directories(entry->path.parent_path());
        if (std::filesystem::space(impl_->root).available < entry->bytes) throw std::runtime_error("insufficient disk for broadcast cache");
        auto permit = ShuffleReader{}.fetch(request.input, request.source, entry->path, check_cancelled, &budget);
        check_cancelled();
        const auto actual = fingerprint_local_file(entry->path, check_cancelled);
        check_cancelled();
        if (actual.bytes != entry->bytes || (!source && actual.sha256 != request.expected_sha256))
            throw ShuffleFetchFailure(request.input, "broadcast cache digest differs from selected output");
    } catch (...) {
        std::error_code error; std::filesystem::remove_all(entry->path.parent_path(), error);
        {
            std::lock_guard<std::mutex> lock(impl_->mutex);
            entry->loading = false;
            if (!error) { impl_->used -= entry->bytes; impl_->entries.erase(key); }
        }
        entry->changed.notify_all();
        throw;
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mutex); entry->loading = false; entry->ready = true;
    }
    entry->changed.notify_all();
    return BroadcastInputLease{entry->path, entry, true};
}
bool BroadcastInputCache::release_query(const std::string &query) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    bool released = true;
    for (auto it = impl_->entries.begin(); it != impl_->entries.end();) {
        const auto &entry = it->second;
        if (entry->query != query) { ++it; continue; }
        if (entry->loading || entry.use_count() != 1) { released = false; ++it; continue; }
        std::error_code error; std::filesystem::remove_all(entry->path.parent_path(), error);
        if (error) { released = false; ++it; continue; }
        impl_->used -= entry->bytes; it = impl_->entries.erase(it);
    }
    return released;
}
ShuffleReadBudget::ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads, uint32_t reads_per_owner)
    : staging_limit_(staging_bytes), read_limit_(concurrent_reads), owner_limit_(std::min(reads_per_owner,concurrent_reads)) {
    if (!staging_bytes || !concurrent_reads || concurrent_reads > 64 || !reads_per_owner || reads_per_owner > 64)
        throw std::invalid_argument("invalid Shuffle read budget");
}
std::shared_ptr<void> ShuffleReadBudget::reserve_staging(uint64_t bytes, const std::function<void()> &check_cancelled) {
    if (bytes > staging_limit_) throw std::runtime_error("task inputs exceed Worker Shuffle staging budget");
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this, bytes] {
        { std::lock_guard<std::mutex> guard(mutex_); staged_ -= bytes; }
        changed_.notify_all();
    };
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        lock.unlock(); check_cancelled(); lock.lock();
        if (bytes <= staging_limit_ - staged_) break;
        changed_.wait_for(lock, std::chrono::milliseconds(50));
    }
    staged_ += bytes;
    lease->active = true;
    return lease;
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const std::function<void()> &check_cancelled) {
    return reserve_read_for({},check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read(const Endpoint &owner, const std::function<void()> &check_cancelled) {
    if (owner.host.empty() || !owner.port) throw std::invalid_argument("missing Shuffle read owner");
    return reserve_read_for(owner.str(),check_cancelled);
}
std::shared_ptr<void> ShuffleReadBudget::reserve_read_for(std::string owner, const std::function<void()> &check_cancelled) {
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this, owner] {
        {
            std::lock_guard<std::mutex> guard(mutex_); --reading_;
            if (!owner.empty()) { auto entry = owner_reads_.find(owner); if (!--entry->second) owner_reads_.erase(entry); }
        }
        changed_.notify_all();
    };
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        lock.unlock(); check_cancelled(); lock.lock();
        const auto found = owner_reads_.find(owner);
        if (reading_ < read_limit_ && (owner.empty() || found == owner_reads_.end() || found->second < owner_limit_)) break;
        changed_.wait_for(lock, std::chrono::milliseconds(50));
    }
    if (!owner.empty()) ++owner_reads_[owner];
    ++reading_;
    lease->active = true;
    return lease;
}
std::shared_ptr<void> ShuffleReader::fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
    const std::function<void()> &check_cancelled, ShuffleReadBudget *budget) const {
    check_cancelled();
    const auto download = [&](const Endpoint &owner, const std::string &key) {
        auto lease = budget ? budget->reserve_read(owner,check_cancelled) : std::shared_ptr<void>{};
        RpcClient(owner,3000).download(key,source.bytes,destination,check_cancelled);
        return lease;
    };
    try {
        try { return download(source.owner,source.key); }
        catch (const NetworkError &) {
            check_cancelled();
            if (source.fallback_key.empty()) throw;
            return download(source.fallback,source.fallback_key);
        }
    } catch (const NetworkError &error) {
        check_cancelled();
        throw ShuffleFetchFailure(input,error.what());
    }
}
void ShuffleReader::fetch_many(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
    const std::function<void()> &check_cancelled, const std::function<void(uint32_t, uint64_t, bool)> &finished) const {
    std::atomic<size_t> next{0};
    std::atomic<bool> stopped{false};
    std::mutex failure_mutex;
    std::exception_ptr failure;
    const auto check = [&] { check_cancelled(); if (stopped.load()) throw Cancelled(); };
    const auto run = [&] {
        try {
            while (true) {
                check();
                const auto index = next.fetch_add(1);
                if (index >= requests.size()) return;
                const auto &request = requests[index];
                const auto start = std::chrono::steady_clock::now();
                const auto elapsed = [&] {
                    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
                };
                try {
                    auto lease = fetch(request.input, request.source, request.destination, check, &budget);
                    if (!request.expected_sha256.empty()) {
                        check();
                        const auto actual = fingerprint_local_file(request.destination, check);
                        check();
                        if (actual.bytes != request.source.bytes || actual.sha256 != request.expected_sha256)
                            throw ShuffleFetchFailure(request.input, "broadcast input digest differs from selected output");
                    }
                }
                catch (...) { finished(request.input, elapsed(), false); throw; }
                finished(request.input, elapsed(), true);
            }
        } catch (...) {
            std::lock_guard<std::mutex> lock(failure_mutex);
            if (!failure) failure = std::current_exception();
            stopped.store(true);
        }
    };
    std::vector<std::thread> readers;
    try {
        for (size_t i = 0; i < std::min<size_t>(4, requests.size()); ++i) readers.emplace_back(run);
    } catch (...) {
        { std::lock_guard<std::mutex> lock(failure_mutex); if (!failure) failure = std::current_exception(); }
        stopped.store(true);
    }
    for (auto &reader : readers) reader.join();
    if (failure) std::rethrow_exception(failure);
    check_cancelled();
}
void ShuffleReader::fetch_pipeline(const std::vector<ShuffleReadRequest> &requests, ShuffleReadBudget &budget,
    const std::function<void()> &check_cancelled,
    const std::function<void(uint32_t, uint64_t, bool)> &finished,
    const std::function<void(uint32_t)> &consume) const {
    struct Slot { size_t index; bool acknowledged = false; };
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<std::shared_ptr<Slot>> ready;
    std::exception_ptr failure;
    std::atomic<bool> stopped{false};
    std::atomic<size_t> next{0};
    size_t active = 0;
    const auto fail = [&] {
        std::lock_guard<std::mutex> lock(mutex);
        if (!failure) failure = std::current_exception();
        stopped.store(true);
        changed.notify_all();
    };
    const auto check = [&] { check_cancelled(); if (stopped.load()) throw Cancelled(); };
    const auto run = [&] {
        try {
            while (true) {
                check();
                const auto index = next.fetch_add(1);
                if (index >= requests.size()) break;
                const auto &request = requests[index];
                const auto start = std::chrono::steady_clock::now();
                const auto elapsed = [&] { return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now()-start).count()); };
                try {
                    auto lease = fetch(request.input, request.source, request.destination, check, &budget);
                    if (!request.expected_sha256.empty()) {
                        const auto actual = fingerprint_local_file(request.destination, check);
                        check();
                        if (actual.bytes != request.source.bytes || actual.sha256 != request.expected_sha256)
                            throw ShuffleFetchFailure(request.input, "pipeline input digest differs from selected output");
                    }
                } catch (...) { finished(request.input, elapsed(), false); throw; }
                finished(request.input, elapsed(), true);
                auto slot = std::make_shared<Slot>(); slot->index = index;
                std::unique_lock<std::mutex> lock(mutex);
                ready.push_back(slot); changed.notify_all();
                while (!slot->acknowledged && !stopped.load()) {
                    changed.wait_for(lock, std::chrono::milliseconds(50));
                    lock.unlock(); check(); lock.lock();
                }
            }
        } catch (...) { fail(); }
        std::lock_guard<std::mutex> lock(mutex);
        --active; changed.notify_all();
    };
    std::vector<std::thread> readers;
    try {
        for (size_t i = 0; i < std::min<size_t>(4, requests.size()); ++i) {
            // Keep registration atomic with the producer's completion.
            std::lock_guard<std::mutex> lock(mutex);
            readers.emplace_back(run); ++active;
        }
        while (true) {
            check();
            std::shared_ptr<Slot> slot;
            {
                std::unique_lock<std::mutex> lock(mutex);
                changed.wait_for(lock, std::chrono::milliseconds(50), [&] { return stopped.load() || !ready.empty() || !active; });
                if (stopped.load()) break;
                if (!ready.empty()) { slot = ready.front(); ready.pop_front(); }
                else if (!active) break;
            }
            if (!slot) continue;
            const auto &request = requests[slot->index];
            consume(request.input);
            check();
            if (!std::filesystem::remove(request.destination))
                throw std::runtime_error("pipeline consumed input disappeared");
            std::lock_guard<std::mutex> lock(mutex);
            slot->acknowledged = true; changed.notify_all();
        }
    } catch (...) { fail(); }
    for (auto &reader : readers) reader.join();
    if (failure) std::rethrow_exception(failure);
    check_cancelled();
}
ShuffleWriter::ShuffleWriter(DuckDBExecutor &executor, const Schema &schema, TaskOutputPort port,
    const std::filesystem::path &temporary, const std::filesystem::path &committed, bool field_ids)
    : port_(port), committed_(committed) {
    if ((port.layout != OutputLayout::Single && !partitioned_output(port.layout)) || !port.buckets ||
        port.buckets > 10000 || port.partition >= port.buckets ||
        (port.layout == OutputLayout::Single && port.key_field != 0) ||
        (partitioned_output(port.layout) && port.partition != 0))
        throw std::invalid_argument("shuffle writer: invalid output layout");
    const auto count = partitioned_output(port.layout) ? port.buckets : 1;
    std::optional<size_t> key;
    if (partitioned_output(port.layout)) {
        const auto field = std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id == port.key_field;});
        if (field == schema.end()) throw std::invalid_argument("shuffle writer: unknown key field");
        key = static_cast<size_t>(field-schema.begin());
    }
    for (uint32_t bucket = 0; bucket < count; ++bucket) {
        const auto partition = partitioned_output(port.layout) ? bucket : port.partition;
        files_.push_back(temporary / output_file_name(TaskOperation::LocalPlan,port.port,partition));
    }
    writer_ = std::make_unique<ParquetOutputWriter>(executor,schema,files_,key,field_ids,port.layout==OutputLayout::Range);
}
void ShuffleWriter::append(duckdb_data_chunk chunk) { writer_->append(chunk); }
std::vector<OutputFile> ShuffleWriter::finish() {
    const auto written = writer_->finish();
    std::vector<OutputFile> result;
    for (size_t i = 0; i < written.size(); ++i) {
        const auto partition = partitioned_output(port_.layout) ? static_cast<uint32_t>(i) : port_.partition;
        result.push_back({partition,committed_ / files_[i].filename(),written[i].rows,written[i].bytes,port_.port});
    }
    return result;
}
void ShuffleWriter::request_stop() { writer_->request_stop(); }
} // namespace cspark
