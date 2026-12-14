#include "../src/disk_cache_partitions.hpp"
#include <fstream>
#include <stdexcept>

namespace lemo::test::worker_contracts {
namespace {
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
}
void disk_cache_partitions_contract(const std::filesystem::path &root) {
    using worker_detail::DiskCachePartitions;
    namespace fs = std::filesystem;
    const auto file = root / "native-cache-fixture.parquet";
    { std::ofstream output(file); output << "closed native file fixture"; }
    const auto digest = fingerprint_local_file(file);
    DiskCachePartitions cache(root / "cache-generation", 2, 2 * digest.bytes);
    DiskCachePartitions other(root / "other-cache-generation", 1, digest.bytes);
    const TaskIdentity attempt{"cache-job", 2, 0, 1};
    const TaskIdentity replacement{"cache-job", 2, 0, 2};
    const auto first = cache.ticket(0, attempt);
    const auto delayed = cache.ticket(1, attempt);
    check(delayed && cache.invalidate(*delayed, attempt) &&
        !cache.publish_selected(*delayed, attempt, file, digest),
        "invalidation before a publisher starts must revoke the selected ticket");
    const auto second = cache.ticket(1, replacement);
    check(first && second && !cache.read(0), "cold partition starts absent");
    check(!other.publish_selected(*first, attempt, file, digest), "ticket leaked across cache generations");
    bool rejected = false;
    try { cache.publish_selected(*first, attempt, file, {digest.bytes, std::string(64, '0')}); }
    catch (const std::invalid_argument &error) { rejected = std::string(error.what()) == "selected cache file fingerprint differs"; }
    check(rejected && !cache.read(0) && cache.charged_bytes() == 0,
        "fingerprint failure became visible or retained quota");
    const MemoryManagedBuffer buffer("closed native file fixture");
    const MemoryManagedBuffer corrupt("Closed native file fixture");
    rejected = false;
    try { cache.publish_selected(*first, attempt, corrupt, digest); }
    catch (const std::runtime_error &error) { rejected = std::string(error.what()) == "published cache file fingerprint differs"; }
    check(rejected && !cache.read(0) && cache.charged_bytes() == 0,
        "equal-length buffer with a different digest became visible or retained quota");

    check(cache.publish_selected(*first, attempt, file, digest) &&
        cache.publish_selected(*first, attempt, file, digest), "selected publication was not idempotent");
    auto old = cache.read(0);
    check(old && old->fingerprint().sha256 == digest.sha256 && cache.charged_bytes() == digest.bytes,
        "warm lease must read only the selected immutable file");
    const auto old_path = old->path();
    check(!cache.invalidate(*first, replacement) && cache.invalidate(*first, attempt),
        "invalidation must match the selected attempt");
    check(!cache.read(0) && fs::exists(old_path) && cache.charged_bytes() == digest.bytes,
        "invalidation removed a file held by an in-flight reader");
    check(!cache.publish_selected(*first, attempt, file, digest), "old ticket resurrected an invalidated attempt");

    const auto next = cache.ticket(0, replacement);
    check(next && cache.publish_selected(*next, replacement, file, digest), "missing partition could not refill");
    auto fresh = cache.read(0);
    check(fresh && fresh->path() != old_path && !cache.publish_selected(*second, replacement, file, digest),
        "replacement reused an old file or quota ignored its live reader");
    check(!cache.invalidate(*old) && cache.read(0),
        "late read failure invalidated the replacement partition");
    old.reset();
    check(!fs::exists(old_path) && cache.charged_bytes() == digest.bytes, "last reader failed to release old disk charge");
    check(cache.publish_selected(*second, replacement, buffer, digest), "freed disk quota was not reusable for a buffer");

    auto missing = cache.read(1);
    check(missing && fs::remove(missing->path()), "could not inject loss of the cached file");
    check(!other.invalidate(*missing) && cache.invalidate(*missing) && !cache.read(1),
        "read failure must revoke the exact publication on its own cache");
    missing.reset();
    const auto retry = cache.ticket(1, attempt);
    check(retry && cache.publish_selected(*retry, attempt, file, digest),
        "read-side invalidation did not admit a selected refill");
    check(!cache.invalidate(*second, replacement) && cache.read(1),
        "stale producer invalidation discarded the refill");

    check(!cache.retire() && !cache.read(0) && !cache.ticket(1, replacement) && fs::exists(fresh->path()),
        "retirement must refuse new readers while preserving existing leases");
    fresh.reset();
    check(cache.retire() && cache.charged_bytes() == 0, "cache did not drain after its last reader");
    check(!cache.publish_selected(*next, replacement, file, digest) && fs::exists(file),
        "retirement resurrected a partition or removed a Task-owned file");
}
} // namespace lemo::test::worker_contracts
