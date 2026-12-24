#include "disk_cache_fill.hpp"
#include "lemo/worker/client.hpp"
#include <atomic>
#include <limits>
#include <map>
#include <mutex>
#include <stdexcept>
#include <tuple>

namespace lemo {
namespace {
uint64_t next_cache_id() {
    static std::atomic<uint64_t> value{1};
    auto current = value.load(std::memory_order_relaxed);
    do {
        if (current == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("Master cache identity exhausted");
    } while (!value.compare_exchange_weak(current,current+1,std::memory_order_relaxed));
    return current;
}
}

struct DiskCacheGeneration::State {
    enum class Phase { New, Filling, Ready, Retired, RetiredReady };
    struct Target {
        SchedulingWorker worker;
        CacheControlRequest request;
        uint64_t epoch = 0;
    };
    explicit State(uint32_t count) : partitions(count), id(next_cache_id()) {}
    std::vector<std::optional<Partition>> partitions;
    Statistics statistics;
    StorageSchema storage_schema;
    const uint64_t id;
    std::vector<Target> retained;
    int timeout_ms = 500;
    std::mutex operation;
    std::atomic<Phase> phase{Phase::New};
};

DiskCacheGeneration::DiskCacheGeneration(uint32_t partitions) {
    if (partitions > 4096) throw std::invalid_argument("cache partition domain exceeds Worker admission");
    state_ = std::make_unique<State>(partitions);
}

DiskCacheGeneration::~DiskCacheGeneration() {
    try { (void)release(); } catch (...) {}
}

std::optional<DiskCacheGeneration::Partition> DiskCacheGeneration::partition(uint32_t index) const {
    if (state_->phase.load() != State::Phase::Ready) return {};
    return state_->partitions.at(index);
}
uint64_t DiskCacheGeneration::identity() const { return state_->id; }
uint32_t DiskCacheGeneration::partition_count() const { return static_cast<uint32_t>(state_->partitions.size()); }

std::optional<DiskCacheGeneration::Statistics> DiskCacheGeneration::statistics() const {
    if (state_->phase.load() != State::Phase::Ready) return {};
    return state_->statistics;
}

std::optional<StorageSchema> DiskCacheGeneration::storage_schema() const {
    if (state_->phase.load() != State::Phase::Ready) return {};
    return state_->storage_schema;
}

std::optional<StorageSchema> DiskCacheGeneration::sealed_storage_schema() const {
    const auto phase = state_->phase.load();
    if (phase != State::Phase::Ready && phase != State::Phase::RetiredReady) return {};
    return state_->storage_schema;
}

bool DiskCacheGeneration::retired() const noexcept {
    const auto phase = state_->phase.load();
    return phase == State::Phase::Retired || phase == State::Phase::RetiredReady;
}

void DiskCacheGeneration::retire_failed_read() const noexcept {
    auto expected = State::Phase::Ready;
    state_->phase.compare_exchange_strong(expected,State::Phase::RetiredReady);
}

bool DiskCacheGeneration::release() {
    retire();
    std::unique_lock<std::mutex> operation(state_->operation,std::try_to_lock);
    if (!operation) return false;
    for (auto it = state_->retained.begin(); it != state_->retained.end();) {
        bool done = false;
        try {
            NetworkClient client(it->worker.endpoint,state_->timeout_ms);
            if (client.health() != it->worker.incarnation) {
                it = state_->retained.erase(it);
                continue;
            }
            if (!it->epoch) {
                // Unknown registration acknowledgement. Reconcile the same
                // id and exact parameters before releasing it.
                const auto registered = client.control_cache(it->worker.incarnation,it->request);
                it->epoch = registered.registration_epoch;
                done = registered.state == "unsupported" || registered.state == "rejected";
                if (registered.state == "missing") {
                    // An installed replacement fences this old registration
                    // even when the cache registration acknowledgement was lost.
                    // Worker retirement owns draining any files from that epoch.
                    const auto inventory = client.inventory(it->worker.incarnation);
                    done = inventory.registration_protocol && !inventory.installed_registration.empty() &&
                        inventory.installed_registration != it->request.registration;
                }
            }
            if (it->epoch) {
                auto request = it->request;
                request.action = CacheControlAction::Release;
                request.registration_epoch = it->epoch;
                const auto result = client.control_cache(it->worker.incarnation,request);
                done = result.state == "closed" || result.state == "missing";
            }
        } catch (const std::exception &) {
            // Preserve the registration until a subsequent cleanup turn.
        }
        if (done) it = state_->retained.erase(it);
        else ++it;
    }
    return state_->retained.empty();
}

void DiskCacheGeneration::retire() noexcept {
    using Phase = State::Phase;
    auto phase = state_->phase.load();
    while (phase != Phase::Retired && phase != Phase::RetiredReady) {
        const auto retired = phase == Phase::Ready ? Phase::RetiredReady : Phase::Retired;
        if (state_->phase.compare_exchange_weak(phase,retired)) return;
    }
}

namespace master_detail {
DiskCacheFill::DiskCacheFill(DiskCacheGeneration &cache,const PlanStage &stage,uint32_t port,int timeout_ms)
    : cache_(cache),stage_(stage),port_(port),timeout_ms_(timeout_ms) {}

bool DiskCacheFill::begin() {
    auto &state = *cache_.state_;
    if (stage_.table_output || !stage_.exchanges.empty() || stage_.tasks.size() != state.partitions.size())
        return false;
    using Phase = DiskCacheGeneration::State::Phase;
    auto expected = Phase::New;
    return state.phase.compare_exchange_strong(expected,Phase::Filling);
}

bool DiskCacheFill::publish(const std::vector<SelectedStageOutput> &selected,const CancellationContext &stop) {
    if (selected.size() != stage_.tasks.size()) return false;
    auto &state = *cache_.state_;
    using Phase = DiskCacheGeneration::State::Phase;
    std::unique_lock<std::mutex> operation(state.operation,std::try_to_lock);
    if (!operation || state.phase.load() != Phase::Filling) return false;
    auto storage_schema = stage_output_schema(stage_,port_);
    state.timeout_ms = timeout_ms_;
    struct File {
        CacheControlRequest request;
        size_t target;
    };
    using WorkerKey = std::tuple<std::string,std::string,std::string>;
    std::map<WorkerKey,size_t> workers;
    // Match native ResultStage output IDs: the position in the validated
    // Result task list, even when a task retains its parent RDD partition ID.
    std::map<uint32_t,uint32_t> output_positions;
    for (uint32_t index = 0; index < stage_.tasks.size(); ++index)
        if (!output_positions.emplace(stage_.tasks[index].id,index).second) return false;
    std::vector<DiskCacheGeneration::State::Target> targets;
    std::vector<File> files;
    std::vector<bool> mapped(state.partitions.size());
    DiskCacheGeneration::Statistics statistics;
    files.reserve(selected.size());
    for (const auto &result : selected) {
        const auto &identity = result.local.identity;
        const auto &worker = result.worker;
        const auto position = output_positions.find(identity.task_id);
        if (identity.stage_id != stage_.id || position == output_positions.end() || result.local.table_output ||
            result.local.outputs.size() != 1 || result.sha256.size() != 1 || worker.incarnation.empty()) return false;
        const auto partition = position->second;
        if (mapped[partition]) return false;
        mapped[partition] = true;
        const auto &file = result.local.outputs.front();
        if (file.port != port_ || file.partition || !file.uri.empty() || !file.bytes ||
            file.format != ShuffleFormat::Parquet || !file.parquet_parts.empty() || result.sha256.front().size() != 64)
            return false;
        if (file.bytes > std::numeric_limits<uint64_t>::max()-statistics.bytes ||
            file.rows > std::numeric_limits<uint64_t>::max()-statistics.rows) return false;
        statistics.bytes += file.bytes;
        statistics.rows += file.rows;
        const auto key = std::make_tuple(worker.endpoint.str(),worker.incarnation,worker.registration);
        const auto target = workers.emplace(key, targets.size());
        if (target.second) {
            CacheControlRequest request{CacheControlAction::Register};
            request.registration = worker.registration;
            request.cache_id = state.id;
            request.partition_count = uint32_t(state.partitions.size());
            targets.push_back({worker,std::move(request)});
        }
        auto &registration = targets.at(target.first->second).request;
        registration.bytes += file.bytes;
        CacheControlRequest publication{CacheControlAction::Publish};
        publication.registration = registration.registration;
        publication.cache_id = registration.cache_id;
        publication.partition_version = 1;
        publication.partition = partition;
        publication.bytes = file.bytes;
        publication.attempt = identity;
        publication.output_port = file.port;
        publication.output_partition = file.partition;
        publication.sha256 = result.sha256.front();
        files.push_back({std::move(publication),target.first->second});
    }
    state.retained.reserve(targets.size());
    try {
        for (auto &target : targets) {
            stop();
            if (state.phase.load() == Phase::Retired) return false;
            NetworkClient client(target.worker.endpoint,timeout_ms_);
            const auto inventory = client.inventory(target.worker.incarnation);
            if (inventory.registration_protocol) {
                if (!inventory.registration_ready || inventory.installed_registration != target.worker.registration)
                    return false;
            } else {
                target.request.registration.clear();
            }
            state.retained.push_back(std::move(target));
            auto &owned = state.retained.back();
            const auto reply = client.control_cache(owned.worker.incarnation,owned.request,stop);
            if (reply.state != "registered") {
                state.retained.pop_back();
                return false;
            }
            owned.epoch = reply.registration_epoch;
        }
        for (auto &file : files) {
            stop();
            if (state.phase.load() == Phase::Retired) return false;
            const auto &target = state.retained.at(file.target);
            file.request.registration_epoch = target.epoch;
            file.request.registration = target.request.registration;
            const auto reply = NetworkClient(target.worker.endpoint,timeout_ms_).control_cache(
                target.worker.incarnation,file.request,stop);
            if (reply.state != "published") return false;
            state.partitions.at(file.request.partition) = DiskCacheGeneration::Partition{
                RemoteFile{target.worker.endpoint,reply.artifact_key,file.request.bytes},
                FileFingerprint{file.request.bytes,std::move(file.request.sha256)},std::move(file.request.attempt)};
        }
    } catch (const NetworkError &) {
        stop();
        return false;
    } catch (const WorkerBusy &) {
        stop();
        return false;
    }
    state.statistics = statistics;
    state.storage_schema = std::move(storage_schema);
    return true;
}

bool DiskCacheFill::complete() {
    using Phase = DiskCacheGeneration::State::Phase;
    auto expected = Phase::Filling;
    return cache_.state_->phase.compare_exchange_strong(expected,Phase::Ready);
}
} // namespace master_detail
} // namespace lemo
