#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/cluster/resources.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/wire_text.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "read_poll_schedule.hpp"
#include <condition_variable>
#include <array>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <thread>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
namespace lemo {
namespace fs=std::filesystem;
namespace {
void require(bool ok,const char *message) {if(!ok)throw std::runtime_error(message);}
std::string token() {
    std::random_device random;std::ostringstream out;
    for(int i=0;i<4;++i)out<<std::hex<<std::setw(8)<<std::setfill('0')<<random();
    return out.str();
}
std::string worker_key(const SchedulingWorker &w) {return w.endpoint.str()+"|"+w.incarnation;}
struct ReadEntry {MetadataTable table;std::string id;int64_t revision=0;std::string table_id;};
struct Participant {SchedulingWorker worker;bool closed=false;};
struct ReadState {
    std::string id,endpoint,query;
    int desired=-1; // -1 executing, 0 abort/cancel acquisition, 1 commit read
    bool local_drained=true;
    std::vector<ReadEntry> reads;
    std::map<std::string,Participant> workers;
};
std::string encode(const ReadState &s) {
    std::ostringstream out;out<<"LEMO_READ_SCOPE 4 "<<std::quoted(s.id)<<' '<<std::quoted(s.endpoint)<<' '
        <<std::quoted(s.query)<<' '<<s.desired<<' '<<s.local_drained<<' '<<s.reads.size()<<'\n';
    for(const auto &r:s.reads) {metadata_table(out,r.table);out<<std::quoted(r.id)<<' '<<r.revision<<' '<<std::quoted(r.table_id)<<'\n';}
    out<<s.workers.size()<<'\n';
    for(const auto &item:s.workers) {const auto &p=item.second;out<<std::quoted(p.worker.endpoint.str())<<' '
        <<std::quoted(p.worker.incarnation)<<' '<<std::quoted(p.worker.registration)<<' '<<p.closed<<' '
        <<std::quoted(p.worker.worker_id)<<' '<<std::quoted(p.worker.root_lock_identity)<<' '
        <<std::quoted(p.worker.boot_sequence_id)<<' '<<p.worker.boot_generation<<'\n';}
    return out.str();
}
ReadState decode(const std::string &bytes) {
    std::istringstream in(bytes);ReadState s;std::string tag;int version=0;size_t count=0;
    require(bool(in>>tag>>version>>std::quoted(s.id)>>std::quoted(s.endpoint)>>std::quoted(s.query)
        >>s.desired>>s.local_drained>>count) && tag=="LEMO_READ_SCOPE" && (version>=1 && version<=4) &&
        s.id.size()==32 && s.id.find_first_not_of("0123456789abcdef")==s.id.npos &&
        s.desired>=-1 && s.desired<=1 && count<=65536,"invalid read scope journal");
    for(size_t i=0;i<count;++i) {ReadEntry r;r.table=metadata_table(in);
        require(bool(in>>std::quoted(r.id)>>r.revision) && r.revision>=0 && r.id=="read-"+s.id+"-"+std::to_string(i),"invalid read scope identity");
        if(version>=2)require(bool(in>>std::quoted(r.table_id)),"missing read source identity");
        s.reads.push_back(std::move(r));}
    require(bool(in>>count) && count<=65536,"invalid read participant count");
    for(size_t i=0;i<count;++i) {std::string endpoint;Participant p;
        require(bool(in>>std::quoted(endpoint)>>std::quoted(p.worker.incarnation)>>std::quoted(p.worker.registration)>>p.closed)
            && !p.worker.incarnation.empty() && !s.query.empty(),"invalid read participant");
        if (version >= 3)
            require(bool(in >> std::quoted(p.worker.worker_id) >> std::quoted(p.worker.root_lock_identity)),
                "missing read participant root identity");
        if (version >= 4) {
            std::string generation;
            require(bool(in >> std::quoted(p.worker.boot_sequence_id) >> generation),
                "missing read participant boot generation");
            p.worker.boot_generation = wire_text::integer(generation, UINT64_MAX);
            require(p.worker.boot_sequence_id.empty() == (p.worker.boot_generation == 0) &&
                (!p.worker.boot_generation || (!p.worker.root_lock_identity.empty() && !p.worker.worker_id.empty())),
                "invalid read participant boot sequence");
        }
        p.worker.endpoint=Endpoint::parse(endpoint);
        require(s.workers.emplace(worker_key(p.worker),std::move(p)).second,"duplicate read participant");}
    in>>std::ws;require(in.eof(),"trailing read scope journal data");return s;
}
void deferred(const std::exception &e) noexcept {capture_log([&] {log_stderr("master","metadata_read","WARN","read_scope_pending",e.what());});}
bool same_version(const SourceSnapshot &a, const SourceSnapshot &b) {
    return a.table_id == b.table_id && a.catalog_revision == b.catalog_revision &&
        a.metadata_uri == b.metadata_uri && a.snapshot_id == b.snapshot_id;
}

// The SQL domain reports local drain after all shared Jobs detach. Each
// preparation guard finishes its own action, never the parent transaction.
class PreparationRead final : public ExecutionLifecycle {
    std::shared_ptr<MetadataReadScope> owner_;
public:
    explicit PreparationRead(std::shared_ptr<MetadataReadScope> owner) : owner_(std::move(owner)) {}
    void bind(const std::string &query) override { owner_->bind(query); }
    void before_dispatch(const SchedulingWorker &worker) override { owner_->before_dispatch(worker); }
    void execution_started() override { owner_->execution_started(); }
    void local_drained() noexcept override { owner_->local_drained(); }
    void finish(bool) noexcept override {}
};
class Scope final : public MetadataReadScope, public std::enable_shared_from_this<Scope> {
public:
    std::mutex mutex;
    ReadState state;
    // Recovery only closes reads and never lends them to a new execution.
    std::vector<MetadataReadJobVersion> acquired;
    bool covers(const MetadataReadJobVersion &version) {
        std::lock_guard<std::mutex> guard(mutex);
        return requested_end < 0 && state.desired < 0 &&
            std::any_of(acquired.begin(), acquired.end(), [&](const auto &entry) {
                return entry.table.catalog == version.table.catalog && entry.table.ns == version.table.ns &&
                    entry.table.name == version.table.name && same_version(entry.snapshot, version.snapshot) &&
                    entry.schema == version.schema;
            });
    }
    fs::path path;
    std::set<std::string> watching;
    bool journaled=false;
    bool done=false;
    int requested_end=-1;
    bool local_exit_seen=false;
    // Protected by the manager mutex, independently of the durable scope state.
    read_detail::ReadPollSchedule schedule;
    // Never enter the manager while holding the scope lock (query_drained
    // and poll completion acquire these locks in the opposite order).
    std::function<void(Scope &, bool)> notify;
    bool workers_closed() const {
        return std::all_of(state.workers.begin(), state.workers.end(),
            [](const auto &item) { return item.second.closed; });
    }
    Scope(ReadState value,fs::path file):state(std::move(value)),path(std::move(file)) {}
    void save(ReadState next) {
        durable_metadata::write(path, encode(next));
        journaled = true;
        state = std::move(next);
    }
    // A restart already proves local exit. Until finish chooses an outcome,
    // keep the durable state conservative, even across a background poll.
    bool end_update_pending() const {
        return requested_end >= 0 && (state.desired < 0 || (local_exit_seen && !state.local_drained));
    }
    ReadState end_state() const {
        auto next = state;
        next.desired = requested_end;
        if (local_exit_seen) next.local_drained = true;
        return next;
    }
    MetadataRead acquire(const MetadataTable &table,int64_t revision,const std::string &expected_id,
                         std::optional<MetadataIntegerEquality> equality, bool snapshot_only,
                         const CancellationContext &cancelled) override {
        cancelled();
        // The service validates the full mount-scoped identity. No managed
        // acquisition, release or recovery intent is needed for external files.
        if (is_external_table_id(expected_id)) {
            std::string address;
            {
                std::lock_guard<std::mutex> guard(mutex);
                require(state.desired == -1 && requested_end < 0, "read scope already closing");
                address = state.endpoint;
            }
            const auto request = token();
            auto read = MetadataClient(Endpoint::parse(address)).begin_read_transaction(
                table, request, revision, expected_id, {}, false, cancelled);
            require(read.transaction_id == request && read.table_id == expected_id &&
                    read.revision == revision && read.table.catalog == table.catalog &&
                    read.table.ns == table.ns && read.table.name == table.name &&
                    read.pinned_iceberg_uuid.empty(), "external scan differs from requested identity/version");
            std::lock_guard<std::mutex> guard(mutex);
            require(state.desired == -1 && requested_end < 0, "read scope already closing");
            acquired.push_back({table, {read.table_id, read.revision, read.metadata, read.snapshot}, read.schema});
            return read;
        }
        std::string id,endpoint,scope_id;
        {std::lock_guard<std::mutex> guard(mutex);require(state.desired==-1,"read scope already closing");
            if (lemo_query_trace_enabled()) capture_log([&] { scope_id = state.id; });
            auto next=state;id="read-"+state.id+"-"+std::to_string(next.reads.size());
            require(!expected_id.empty(),"read requires fixed table identity");
            next.reads.push_back({table,id,revision,expected_id});save(std::move(next));endpoint=state.endpoint;}
        auto read = MetadataClient(Endpoint::parse(endpoint)).begin_read_transaction(
            table, id, revision, expected_id, equality, snapshot_only, cancelled);
        const bool matched = read.transaction_id == id && read.table_id == expected_id &&
            read.table.catalog == table.catalog && read.table.ns == table.ns && read.table.name == table.name &&
            (!revision || read.revision == revision);
        // Observe the returned version, not just the requested revision. A later bind
        // supplies the actual execution identity, which need not exist at acquisition.
        log_planning_decision("metadata_read", "read_acquisition_shadow", [&](LogRecord &record) {
            std::ostringstream identity, schema;
            metadata_table(identity, table);
            identity << std::quoted(read.table_id);
            metadata_schema(schema, read.schema);
            if (!read.storage_schema.empty()) metadata_schema(schema, logical_scalar_schema(read.storage_schema));
            record.field("scope_id", scope_id).field("table_sha256", fingerprint_bytes(identity.str()).sha256)
                .field("metadata_sha256", fingerprint_bytes(read.metadata).sha256)
                .field("revision", uint64_t(read.revision)).field("snapshot_id", uint64_t(read.snapshot))
                .field("schema_id", uint64_t(read.schema_id)).field("schema_sha256", fingerprint_bytes(schema.str()).sha256)
                .field("request_matched", uint64_t(matched)).field("snapshot_only", uint64_t(snapshot_only))
                .field("has_predicate", uint64_t(equality.has_value()));
        });
        require(matched, "metadata read differs from requested identity/version");
        if (!equality) {
            std::lock_guard<std::mutex> guard(mutex);
            acquired.push_back({table, {read.table_id, read.revision, read.metadata, read.snapshot}, read.schema});
        }
        return read;
    }
    void bind(const std::string &query) override {
        std::lock_guard<std::mutex> guard(mutex);require(state.query.empty() || state.query==query,"read scope rebound");
        require(!query.empty() && requested_end < 0 && state.desired < 0, "invalid read scope binding");
        if (state.query == query) return;
        auto next=state;next.query=query;save(std::move(next));
        log_planning_decision("metadata_read", "read_scope_bound", [&](LogRecord &record) {
            record.field("scope_id", state.id).field("query_id", query).field("read_count", uint64_t(state.reads.size()));
        });
    }
    void before_dispatch(const SchedulingWorker &worker) override {
        std::lock_guard<std::mutex> guard(mutex);require(state.desired==-1 && requested_end < 0 && !state.query.empty() && !worker.incarnation.empty(),"read dispatch after scope closing");
        if(state.reads.empty())return;
        const auto key=worker_key(worker);if(state.workers.count(key))return;
        auto next=state;next.workers.emplace(key,Participant{worker,false});save(std::move(next));
    }
    void execution_started() override {
        std::lock_guard<std::mutex> guard(mutex);require(state.desired==-1 && requested_end < 0,"read execution already closing");
        local_exit_seen = false;
        if (!state.local_drained) return;
        auto next=state;
        next.local_drained=false;save(std::move(next));
    }
    void local_drained() noexcept override {
        try {
            // Emit after unlocking, and only for an attempted journal update.
            std::optional<StartupTrace> timing;
            std::unique_lock<std::mutex> guard(mutex);local_exit_seen=true;
            if (!end_update_pending()) return;
            auto next = end_state();
            timing.emplace("master", "read_scope.save_local_drained");
            save(std::move(next));
            const bool awaiting_workers = !state.workers.empty();
            guard.unlock();
            timing.reset();
            notify(*this, awaiting_workers);
        } catch(const std::exception &e) {deferred(e);}
    }
    void finish(bool success) noexcept override {
        try {
            std::optional<StartupTrace> timing;
            std::unique_lock<std::mutex> guard(mutex);
            if(state.desired!=-1 || requested_end!=-1)return;
            requested_end=success?1:0;
            // No successful save means no acquisition RPC or execution handoff.
            // Retire locally even if the journal directory is still unwritable.
            // Recovery always saves the restored state before registering it.
            if (!journaled) {
                state.desired = requested_end;
                done = true;
            } else {
                auto next = end_state();
                timing.emplace("master", "read_scope.save_finish");
                save(std::move(next));
                if (!state.local_drained) return;
            }
            const bool awaiting_workers = !state.workers.empty();
            guard.unlock();
            timing.reset();
            notify(*this, awaiting_workers);
        } catch(const std::exception &e) {deferred(e);}
    }
    void poll(const MetadataReadManager::DrainObserver &observe, const CancellationContext &stopped) {
        stopped();
        std::vector<std::pair<std::string,SchedulingWorker>> targets;ReadState snapshot;
        {std::lock_guard<std::mutex> guard(mutex);if(done)return;
            if (end_update_pending()) save(end_state());
            if(state.desired<0 || !state.local_drained)return;
            snapshot=state;
            for(const auto &p:state.workers)if(!p.second.closed && !watching.count(p.first))targets.emplace_back(p.first,p.second.worker);}
        for(const auto &p:targets) {
            stopped();
            std::weak_ptr<Scope> weak=shared_from_this();
            observe(p.second,snapshot.query,[weak,key=p.first] {
                if (auto scope = weak.lock()) {
                    std::unique_lock<std::mutex> guard(scope->mutex);
                    if (scope->done || scope->state.workers.at(key).closed) return;
                    auto next = scope->state;
                    next.workers.at(key).closed = true;
                    scope->save(std::move(next));
                    if (!scope->workers_closed()) return;
                    guard.unlock();
                    scope->notify(*scope, false);
                }
            });
            std::lock_guard<std::mutex> guard(mutex);watching.insert(p.first);
        }
        {std::lock_guard<std::mutex> guard(mutex);
            if (!workers_closed()) return;
            snapshot=state;}
        MetadataClient client(Endpoint::parse(snapshot.endpoint));
        for(const auto &r:snapshot.reads) {
            if(snapshot.desired==1)client.commit_read_transaction(r.table,r.id,stopped);
            else client.cancel_read_acquisition(r.table,r.id,stopped);
        }
        stopped();
        std::lock_guard<std::mutex> guard(mutex);
        durable_metadata::erase(path);done=true;
    }
};
}
struct MetadataReadManager::Impl : std::enable_shared_from_this<MetadataReadManager::Impl> {
    Endpoint endpoint;fs::path root;
    std::mutex mutex,stop_mutex;std::condition_variable wake;
    bool stopping=false,active=false;int lock=-1;
    DrainObserver observe;std::array<std::thread,2> threads;
    CancellationSource stop_source;
    std::string last_polled;
    std::map<std::string,std::shared_ptr<Scope>> scopes;
    Impl(Endpoint e,fs::path p):endpoint(std::move(e)),root(fs::absolute(p).lexically_normal()) {}
    ~Impl() {stop();if(lock>=0)::close(lock);}
    void track(const std::shared_ptr<Scope> &scope) {
        scope->notify = [weak = weak_from_this()](Scope &changed, bool awaiting_workers) {
            if (auto owner = weak.lock()) {
                std::lock_guard<std::mutex> guard(owner->mutex);
                if (owner->stopping) return;
                changed.schedule.notify(std::chrono::steady_clock::now(), awaiting_workers);
                owner->wake.notify_one();
            }
        };
        scopes.emplace(scope->state.id, scope);
    }
    void stop() {
        std::lock_guard<std::mutex> stopping_guard(stop_mutex);
        {std::lock_guard<std::mutex> guard(mutex);stopping=true;wake.notify_all();}
        // Cancelling this wait says nothing about the remote transaction. Its
        // durable desired outcome remains available for same-identity replay.
        stop_source.cancel();
        for(auto &thread:threads)if(thread.joinable())thread.join();
        std::lock_guard<std::mutex> guard(mutex);observe={};
    }
    void run() {
        const auto stopped=CancellationContext{}.with(stop_source.token());
        std::unique_lock<std::mutex> guard(mutex);
        while(!stopping) {
            auto selected=scopes.end();
            const auto now=std::chrono::steady_clock::now();
            auto next_poll=now+std::chrono::milliseconds(250);
            auto it=scopes.upper_bound(last_polled);
            for(size_t remaining=scopes.size();remaining;--remaining) {
                if(it==scopes.end())it=scopes.begin();
                const auto due = it->second->schedule.due();
                if (due <= now) {selected=it;break;}
                next_poll = std::min(next_poll, due);
                ++it;
            }
            if(selected==scopes.end()) {wake.wait_until(guard,next_poll);continue;}
            const auto id=selected->first;
            const auto scope=selected->second;
            last_polled=id;scope->schedule.begin();
            const auto observer=observe;guard.unlock();
            bool failed = false;
            try {scope->poll(observer,stopped);}
            catch(const Cancelled &) { failed = true; /* Stop retains pending state, not a remote rollback. */ }
            catch(const std::exception &e) {failed = true; deferred(e);}
            guard.lock();
            scope->schedule.complete(std::chrono::steady_clock::now(), failed);
            {
                std::lock_guard<std::mutex> state_guard(scope->mutex);
                if(scope->done)scopes.erase(id);
            }
            wake.notify_all();
        }
    }
};
MetadataReadManager::MetadataReadManager(Endpoint endpoint,fs::path root):impl_(std::make_shared<Impl>(std::move(endpoint),std::move(root))) {}
MetadataReadManager::~MetadataReadManager() {impl_->stop();}
void MetadataReadManager::activate(DrainObserver observe) {
    auto &p=*impl_;std::unique_lock<std::mutex> guard(p.mutex);
    require(!p.active && !p.stopping,"read manager already active or stopped");
    fs::create_directories(p.root);durable_metadata::sync_directory(p.root.parent_path());
    p.lock=::open((p.root/"owner.lock").c_str(),O_CREAT|O_RDWR|O_NOFOLLOW|O_CLOEXEC,0600);
    require(p.lock>=0 && ::flock(p.lock,LOCK_EX|LOCK_NB)==0,"read manager already owned");
    for(const auto &entry:fs::directory_iterator(p.root)) {
        if(entry.path().extension()!=".read")continue;
        auto state=decode(durable_metadata::read(entry.path()));
        require(state.endpoint==p.endpoint.str() && entry.path().filename()==state.id+".read","read recovery endpoint/identity changed");
        auto scope=std::make_shared<Scope>(std::move(state),entry.path());
        auto next=scope->state;if(next.desired<0)next.desired=0;
        next.local_drained=true; // Previous owner process exited; remote proofs remain mandatory.
        scope->save(std::move(next));p.track(scope);
    }
    p.observe=std::move(observe);p.active=true;
    try {for(auto &thread:p.threads)thread=std::thread([owner=impl_] {owner->run();});}
    catch(...) {guard.unlock();p.stop();throw;}
}
std::shared_ptr<MetadataReadScope> MetadataReadManager::create() {
    auto &p=*impl_;std::lock_guard<std::mutex> guard(p.mutex);require(p.active && !p.stopping,"read manager not active");
    // Reserve the identity under the manager lock even before a journal exists.
    // Scope::acquire persists the first intent before contacting the metastore.
    ReadState state;
    do { state.id = token(); } while (p.scopes.count(state.id) || fs::exists(p.root/(state.id+".read")));
    state.endpoint = p.endpoint.str();
    auto scope = std::make_shared<Scope>(state, p.root/(state.id+".read"));
    p.track(scope);
    p.wake.notify_one();
    return scope;
}
bool MetadataReadManager::query_drained(const std::string &query) const {
    auto &p = *impl_;
    std::lock_guard<std::mutex> guard(p.mutex);
    require(p.active && !p.stopping && !query.empty(),"read drain evidence unavailable");
    for (const auto &item : p.scopes) {
        std::lock_guard<std::mutex> state_guard(item.second->mutex);
        if (item.second->state.query == query && !item.second->done) return false;
    }
    // A scope with dispatched participants is removed only after their drain
    // proofs and read release. No dispatch can precede the durable bind.
    return true;
}
void MetadataReadManager::stop() {impl_->stop();}
MetadataReadPlanningJobs::MetadataReadPlanningJobs(PlanningJobExecutor &jobs,MetadataReadManager *manager,
        std::vector<MetadataReadJobVersion> versions, PlanningCheck check_cancelled,
        std::shared_ptr<MetadataReadScope> owner)
    : owner_(std::move(owner)), jobs_(jobs),manager_(manager),versions_(std::move(versions)),check_cancelled_(std::move(check_cancelled)) {}
namespace {
template <typename Submit>
auto submit_preparation(CompiledQuery job, bool borrowed, bool &retired, Submit submit) {
    const auto scope = job.lifecycle;
    try {
        return submit(std::move(job));
    } catch (const CachePartitionUnavailable &) {
        // QueryService resets its native domain even if a cache fill failed.
        if (borrowed) retired = true;
        if (scope) scope->finish(false);
        throw;
    } catch (...) {
        if (scope) scope->finish(false);
        throw;
    }
}
}
DeliveredQueryResult MetadataReadPlanningJobs::run_job(CompiledQuery job) {
    auto prepared = prepare(std::move(job), true);
    return submit_preparation(std::move(prepared), borrowed_, retired_,
        [&](CompiledQuery &&value) { return jobs_.run_job(std::move(value)); });
}
PreparedExchangeOutputs MetadataReadPlanningJobs::run_exchanges(CompiledQuery job, const std::vector<uint32_t> &targets) {
    auto prepared = prepare(std::move(job), true);
    return submit_preparation(std::move(prepared), borrowed_, retired_,
        [&](CompiledQuery &&value) { return jobs_.run_exchanges(std::move(value), targets); });
}
bool MetadataReadPlanningJobs::run_cache_fill(CompiledQuery job, DiskCacheGeneration &cache) {
    return submit_preparation(bind_fixed_read(std::move(job)), borrowed_, retired_,
        [&](CompiledQuery &&value) { return jobs_.run_cache_fill(std::move(value), cache); });
}
CompiledQuery MetadataReadPlanningJobs::bind_final_read(CompiledQuery job) {
    if (borrowed_ && (retired_ || !job.native_job)) {
        // QueryService discarded the old domain. Acquire replacement holds
        // before retiring it, keeping old Worker proofs on the original ID.
        auto replacement = bind_fixed_read(std::move(job));
        owner_->finish(false);
        return replacement;
    }
    job.lifecycle = owner_;
    return job;
}
CompiledQuery MetadataReadPlanningJobs::bind_fixed_read(CompiledQuery job) {
    return prepare(std::move(job), false);
}
CompiledQuery MetadataReadPlanningJobs::prepare(CompiledQuery job, bool allow_share) {
    check_cancelled_();
    require(!job.lifecycle,"preparation Job already owns a read lifecycle");
    if(!manager_ || job.snapshots.empty())return job;
    // Resolve only against the caller's already fixed source bindings. A name
    // lookup/latest read here could switch versions between sampling and map.
    std::vector<const MetadataReadJobVersion *> selected;
    for(const auto &snapshot:job.snapshots) {
        check_cancelled_();
        const auto found=std::find_if(versions_.begin(),versions_.end(),[&](const auto &value){return same_version(value.snapshot,snapshot);});
        require(found!=versions_.end() && snapshot.catalog_revision>0,"preparation Job has an unbound source version");
        selected.push_back(&*found);
    }
    check_cancelled_();
    if (allow_share && !retired_ && job.native_job && !job.cache_preparation && owner_) {
        auto *owner = dynamic_cast<Scope *>(owner_.get());
        if (owner && std::all_of(selected.begin(), selected.end(), [&](auto version) {
                check_cancelled_();
                return owner->covers(*version);
            })) {
            job.lifecycle = std::make_shared<PreparationRead>(owner_);
            borrowed_ = true;
            check_cancelled_();
            return job;
        }
    }
    auto scope=manager_->create();
    try {
        for(const auto *version:selected) {
            check_cancelled_();
            const auto &fixed=version->snapshot;
            const auto read=scope->acquire(version->table,fixed.catalog_revision,fixed.table_id,{},true,check_cancelled_);
            check_cancelled_();
            require(same_version(fixed,{read.table_id,read.revision,read.metadata,read.snapshot}) && read.schema == version->schema,
                "preparation read differs from the already fixed version/schema");
        }
        check_cancelled_();
        job.lifecycle=scope;
        return job;
    } catch(...) {scope->finish(false);throw;}
}

std::optional<MetadataReadPlanningJobs> bind_metadata_read_jobs(
    PlanningJobExecutor *jobs, MetadataReadManager *manager, const TableCatalog &fixed,
    const std::function<MetadataTable(const std::string &)> &resolve_table, const PlanningCheck &check_cancelled,
    std::shared_ptr<MetadataReadScope> owner) {
    check_cancelled();
    if (!jobs) return std::nullopt;
    std::vector<MetadataReadJobVersion> versions;
    if (manager) {
        for (const auto &[name, table] : fixed) {
            check_cancelled();
            if (table.snapshot)
                versions.push_back({resolve_table(name), *table.snapshot, table.schema});
        }
    }
    check_cancelled();
    return std::optional<MetadataReadPlanningJobs>(std::in_place, *jobs, manager, std::move(versions),check_cancelled,std::move(owner));
}

}
