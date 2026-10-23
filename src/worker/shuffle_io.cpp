#include "cspark/worker/shuffle_io.hpp"
#include "cspark/transport/client.hpp"
#include <algorithm>
#include <atomic>
#include <thread>
#include <chrono>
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
ShuffleReadBudget::ShuffleReadBudget(uint64_t staging_bytes, uint32_t concurrent_reads)
    : staging_limit_(staging_bytes), read_limit_(concurrent_reads) {
    if (!staging_bytes || !concurrent_reads || concurrent_reads > 64)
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
    auto lease = std::make_shared<ReadLease>();
    lease->release = [this] {
        { std::lock_guard<std::mutex> guard(mutex_); --reading_; }
        changed_.notify_all();
    };
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        lock.unlock(); check_cancelled(); lock.lock();
        if (reading_ < read_limit_) break;
        changed_.wait_for(lock, std::chrono::milliseconds(50));
    }
    ++reading_;
    lease->active = true;
    return lease;
}
void ShuffleReader::fetch(uint32_t input, const RemoteFile &source, const std::filesystem::path &destination,
    const std::function<void()> &check_cancelled) const {
    check_cancelled();
    try {
        try { RpcClient(source.owner,3000).download(source.key,source.bytes,destination,check_cancelled); }
        catch (const NetworkError &) {
            check_cancelled();
            if (source.fallback_key.empty()) throw;
            RpcClient(source.fallback,3000).download(source.fallback_key,source.bytes,destination,check_cancelled);
        }
    } catch (const NetworkError &error) {
        check_cancelled();
        throw ShuffleFetchFailure(input,error.what());
    }
    // The caller accounts a completed fetch before its next task cancellation
    // fence, preserving the existing completed-logical-bytes metric.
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
                auto lease = budget.reserve_read(check);
                const auto &request = requests[index];
                const auto start = std::chrono::steady_clock::now();
                const auto elapsed = [&] {
                    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-start).count());
                };
                try {
                    fetch(request.input, request.source, request.destination, check);
                    if (!request.expected_sha256.empty()) {
                        check();
                        const auto actual = fingerprint_local_file(request.destination);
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
ShuffleWriter::ShuffleWriter(DuckDBExecutor &executor, const Schema &schema, TaskOutputPort port,
    const std::filesystem::path &temporary, const std::filesystem::path &committed)
    : port_(port), committed_(committed) {
    if ((port.layout != OutputLayout::Single && port.layout != OutputLayout::Hash) || !port.buckets ||
        port.buckets > 10000 || port.partition >= port.buckets ||
        (port.layout == OutputLayout::Single && port.key_field != 0) ||
        (port.layout == OutputLayout::Hash && port.partition != 0))
        throw std::invalid_argument("shuffle writer: invalid output layout");
    const auto count = port.layout == OutputLayout::Hash ? port.buckets : 1;
    std::optional<size_t> key;
    if (port.layout == OutputLayout::Hash) {
        const auto field = std::find_if(schema.begin(),schema.end(),[&](const auto &f){return f.id == port.key_field;});
        if (field == schema.end()) throw std::invalid_argument("shuffle writer: unknown key field");
        key = static_cast<size_t>(field-schema.begin());
    }
    for (uint32_t bucket = 0; bucket < count; ++bucket) {
        const auto partition = port.layout == OutputLayout::Hash ? bucket : port.partition;
        files_.push_back(temporary / output_file_name(TaskOperation::LocalPlan,port.port,partition));
    }
    writer_ = std::make_unique<ParquetOutputWriter>(executor,schema,files_,key);
}
void ShuffleWriter::append(duckdb_data_chunk chunk) { writer_->append(chunk); }
std::vector<OutputFile> ShuffleWriter::finish() {
    const auto written = writer_->finish();
    std::vector<OutputFile> result;
    for (size_t i = 0; i < written.size(); ++i) {
        const auto partition = port_.layout == OutputLayout::Hash ? static_cast<uint32_t>(i) : port_.partition;
        result.push_back({partition,committed_ / files_[i].filename(),written[i].rows,written[i].bytes,port_.port});
    }
    return result;
}
void ShuffleWriter::request_stop() { writer_->request_stop(); }
} // namespace cspark
