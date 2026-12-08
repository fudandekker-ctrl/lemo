#include "native_disk_cache_runtime.hpp"

#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <list>
#include <map>
#include <mutex>
#include <thread>

namespace lemo {
namespace {
namespace e = execution;
namespace c = catalyst;

class CacheReleaseQueue {
public:
    ~CacheReleaseQueue() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        ready_.notify_one();
        if (worker_.joinable()) worker_.join();
    }

    void enqueue(const std::shared_ptr<DiskCacheGeneration> &generation) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!worker_.joinable()) worker_ = std::thread([this] { drain(); });
        pending_.push_back(generation);
        ready_.notify_one();
    }

private:
    void drain() {
        std::unique_lock<std::mutex> lock(mutex_);
        for (;;) {
            ready_.wait(lock, [&] { return stopping_ || !pending_.empty(); });
            if (stopping_) return;
            std::list<std::shared_ptr<DiskCacheGeneration>> pending;
            pending.swap(pending_);
            lock.unlock();
            pending.remove_if([](const auto &generation) {
                try { return generation->release(); }
                catch (...) { return false; }
            });
            const bool retry = !pending.empty();
            lock.lock();
            pending_.splice(pending_.end(), pending);
            if (retry)
                ready_.wait_for(lock, std::chrono::milliseconds(250), [&] { return stopping_; });
        }
    }

    std::mutex mutex_;
    std::condition_variable ready_;
    bool stopping_ = false;
    std::list<std::shared_ptr<DiskCacheGeneration>> pending_;
    std::thread worker_;
};

class NativeDiskCacheRuntime final : public e::columnar::CacheRuntime {
    struct GCArgs {};
    friend struct c::NodeFactory<NativeDiskCacheRuntime>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }

public:
    NativeDiskCacheRuntime(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CacheRuntime(access) {}

    e::PlanningRDD::Ptr encode(e::PlanningRDD::Ptr input, const Attributes &, storage::StorageLevel::Ptr level,
            const sql::internal::SQLConf &, bool columnar) const override {
        require_disk_only(level);
        if (columnar || !e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(input))
            throw e::UnsupportedQueryExecutionPath("DISK_ONLY caching requires native DuckDB rows");
        // Cold materialization lowers this exact batch RDD. The Worker writes
        // its ordinary Parquet output before the cache claims the selected file.
        return input;
    }

    e::PlanningRDD::Ptr filter(e::PlanningRDD::Ptr input,
            const std::vector<e::columnar::CacheBatchFilter::Ptr> &, const Attributes &) const override {
        // Cache metadata has no sound min/max witness. Keep every partition.
        return input;
    }

    e::PlanningRDD::Ptr decode(e::PlanningRDD::Ptr input, const Attributes &, const Attributes &,
            const sql::internal::SQLConf &, bool, e::SparkPlan::Ptr scan) const override {
        auto access = e::CurrentAccess::get();
        const auto actual = access.cast<const e::columnar::InMemoryTableScanExec>(scan);
        const auto backend = actual ? access.cast<const NativeSparkPlanRDDBackend>(actual->session()->native_rdd_backend()) : nullptr;
        const auto entry = find(input);
        const auto schema = entry ? entry->generation->sealed_storage_schema() : std::nullopt;
        if (!backend) throw e::UnsupportedQueryExecutionPath("native cache scan requires its native backend");
        if (!schema) throw NativeCacheReadMiss();
        return backend->cached_data_source(actual, *schema, entry->generation->identity(), entry->generation->partition_count());
    }

    e::PlanningRDD::Ptr persist(e::PlanningRDD::Ptr rdd, storage::StorageLevel::Ptr level,
            const std::string &name, const e::columnar::CacheStatisticsCounters &) const override {
        require_disk_only(level);
        auto core = rdd ? rdd->core() : nullptr;
        if (!core || core->get_num_partitions() <= 0 || core->get_num_partitions() > 4096)
            throw e::UnsupportedQueryExecutionPath("native cache partition domain is outside Worker admission");
        auto generation = std::make_shared<DiskCacheGeneration>(static_cast<uint32_t>(core->get_num_partitions()));
        core->set_name(name);
        if (!entries_.emplace(core->id(), Entry{core, std::move(generation)}).second)
            throw std::logic_error("native cache RDD is already registered");
        return rdd;
    }

    void unpersist(e::PlanningRDD::Ptr rdd, bool blocking) const override {
        const auto entry = find(rdd);
        if (!entry) return;
        const auto id = rdd->core()->id();
        entry->generation->retire();
        if (!blocking || !entry->generation->release()) releases_.enqueue(entry->generation);
        entries_.erase(id);
    }

    bool supports_disk_fill() const override { return true; }

    std::shared_ptr<DiskCacheGeneration> disk_generation(e::PlanningRDD::Ptr rdd) const override {
        const auto entry = find(rdd);
        if (!entry) return {};
        if (entry->generation->retired()) {
            auto replacement = std::make_shared<DiskCacheGeneration>(entry->generation->partition_count());
            releases_.enqueue(entry->generation);
            entry->generation = std::move(replacement);
        }
        return entry->generation;
    }

    std::shared_ptr<const DiskCacheGeneration> retain_disk_generation(e::PlanningRDD::Ptr rdd,
            uint64_t identity, uint32_t partitions) const override {
        const auto entry = find(rdd);
        if (!entry || entry->generation->identity() != identity ||
            entry->generation->partition_count() != partitions) return {};
        return entry->generation;
    }

    bool disk_fill_completed(e::PlanningRDD::Ptr rdd, const DiskCacheGeneration &generation) const override {
        const auto entry = find(rdd);
        return entry && entry->generation.get() == &generation && bool(generation.statistics());
    }

    std::optional<DiskStatistics> disk_cache_statistics(e::PlanningRDD::Ptr rdd) const override {
        const auto entry = find(rdd);
        const auto stats = entry ? entry->generation->statistics() : std::nullopt;
        if (!stats) return {};
        return DiskStatistics{stats->bytes,stats->rows};
    }

    e::PlanningRDD::Ptr with_scan_metrics(e::PlanningRDD::Ptr rdd, const e::columnar::CacheScanCounters &,
            bool) const override {
        return rdd;
    }

private:
    using Core = e::PlanningRDD::BatchRDDPtr::element_type;
    struct Entry {
        std::weak_ptr<Core> rdd;
        std::shared_ptr<DiskCacheGeneration> generation;
    };

    static void require_disk_only(const storage::StorageLevel::Ptr &level) {
        if (!level || !level->equals(*storage::StorageLevel::disk_only()))
            throw e::UnsupportedQueryExecutionPath("native cache requires single-replica DISK_ONLY");
    }

    Entry *find(e::PlanningRDD::Ptr rdd) const {
        const auto core = rdd ? rdd->core() : nullptr;
        if (!core) return nullptr;
        const auto found = entries_.find(core->id());
        if (found == entries_.end() || found->second.rdd.lock() != core) return nullptr;
        return &found->second;
    }

    mutable std::map<int32_t,Entry> entries_;
    mutable CacheReleaseQueue releases_;
};
} // namespace

e::columnar::CacheRuntime::Ptr make_native_disk_cache_runtime(e::PlanningOwnerAccess &access) {
    return access.host_service<NativeDiskCacheRuntime>("native-disk-cache-runtime", [](e::PlanningOwnerAccess &owner) {
        return c::NodeFactory<NativeDiskCacheRuntime>::make(owner);
    });
}
} // namespace lemo
