#include "lemo/common/async_log.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/cluster/registry.hpp"
#include "lemo/protocol/cluster_identity.hpp"
#include <algorithm>

namespace lemo {
using namespace cluster_protocol;
namespace {
void member_event(const ClusterMember &member,const char *event,const char *message="") noexcept {
    capture_log([&] {
        LogContext context;context.worker_id=member.worker_id;context.worker=member.worker.endpoint.str();
        context.incarnation=member.worker.incarnation;context.registration=member.worker.registration;
        LogRecord record("master","registry",member.state=="lost"?"WARN":"INFO",event);
        record.context(context).field("state",member.state).field("slots",member.worker.slots).field("message",message);
        emit_log(std::clog,std::move(record));
    });
}
void compatible(const WorkerInventory &inventory, const std::string &id, const std::string &result_root_sha256) {
    require(inventory.result_root_sha256 == result_root_sha256, "Worker result storage root differs from Master");
    identity(id);
    require(inventory.registration_protocol<=1 && (!inventory.registration_protocol || inventory.snapshot_sequence),
        "invalid Worker registration readiness protocol/order");
    require(!inventory.registration_ready || (!inventory.installed_registration.empty() && !inventory.retiring_attempts),
        "invalid Worker registration readiness");
    require(inventory.worker_id==id && inventory.duckdb_version=="v2.0.0" && inventory.task_protocol==current_task_protocol && (inventory.remote_protocol==10 || (inventory.remote_protocol>=12 && inventory.remote_protocol<=15)) &&
        inventory.hash_semantics=="duckdb_hash_2_0_0" && inventory.task_result_protocol<=1 && inventory.task_definition_protocol<=1 && inventory.broadcast_metadata_protocol<=1 && inventory.result_archive_protocol<=1, "incompatible Worker identity/protocol/DuckDB/hash");
}
void require_same_capabilities(const WorkerInventory &old, const WorkerInventory &next) {
    require(old.root_lock_identity==next.root_lock_identity && old.previous_incarnation==next.previous_incarnation &&
        old.boot_sequence_id==next.boot_sequence_id && old.boot_generation==next.boot_generation,
        "Worker restart evidence changed within incarnation");
    require(old.registration_protocol==next.registration_protocol,"Worker registration capability changed within incarnation");
    require(old.task_protocol==next.task_protocol && old.remote_protocol==next.remote_protocol &&
        old.scan_preparation_protocol==next.scan_preparation_protocol && old.task_result_protocol==next.task_result_protocol && old.task_definition_protocol==next.task_definition_protocol && old.broadcast_metadata_protocol==next.broadcast_metadata_protocol && old.result_archive_protocol==next.result_archive_protocol,
        "Worker computation capability changed within incarnation");
    require(old.result_lease_protocol==next.result_lease_protocol,"Worker result capability changed within incarnation");
    require(old.task_status_protocol==next.task_status_protocol,"Worker task status capability changed within incarnation");
}
void resource_update(const WorkerInventory &old, const WorkerInventory &next) {
    const bool same = old.slots==next.slots && old.threads==next.threads && old.memory_bytes==next.memory_bytes &&
        old.resource_config==next.resource_config;
    require(next.resource_revision>=old.resource_revision &&
        (same || (next.resource_revision>old.resource_revision && next.resource_revision>0)),
        "Worker resources changed without a newer configuration revision");
}
std::string member_state(bool draining, const WorkerInventory &inventory, const std::string &registration) {
    if (draining) return "draining";
    if (inventory.registration_protocol &&
        (inventory.installed_registration!=registration || !inventory.registration_ready || inventory.retiring_attempts)) return "reconciling";
    return inventory.resource_ready ? "alive" : "updating";
}
bool same(const SchedulingWorker &a, const SchedulingWorker &b) {
    return a.endpoint.str()==b.endpoint.str() && a.incarnation==b.incarnation && a.registration==b.registration;
}
bool stale_inventory(const WorkerInventory &current, const WorkerInventory &next) {
    return current.snapshot_sequence && next.snapshot_sequence <= current.snapshot_sequence;
}
}
ClusterRegistry::ClusterRegistry(int lease_ms, int rpc_timeout_ms, InventoryReader inventory_reader, std::string result_root_sha256)
    : lease_ms_(lease_ms), rpc_timeout_ms_(rpc_timeout_ms), inventory_reader_(std::move(inventory_reader)),
      result_root_sha256_(std::move(result_root_sha256)) {
    mutex_.set_wake([signal=changes_] { signal->notify(); });
    require(lease_ms>=500 && lease_ms<=3600000 && rpc_timeout_ms>0 && rpc_timeout_ms<=60000,"invalid membership timeouts");
    if (!inventory_reader_) inventory_reader_=[rpc_timeout_ms](const Endpoint &endpoint,const std::string &incarnation) {
        return NetworkClient(endpoint,rpc_timeout_ms).inventory(incarnation);
    };
    pending_closes_.reserve(close_limit_);
    try { for (int i=0;i<2;++i) maintenance_.emplace_back([this]{maintain();}); }
    catch (...) {
        { std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); stopping_=true; }
        maintenance_wake_->notify();
        for (auto &thread:maintenance_) thread.join();
        throw;
    }
}
ClusterRegistry::~ClusterRegistry() {
    { std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); stopping_=true; }
    maintenance_stop_.cancel();
    maintenance_wake_->notify();
    for (auto &thread:maintenance_) if (thread.joinable()) thread.join();
}
void ClusterRegistry::renew_locked(Record &record) {
    const auto previous=deadlines_.empty() ? Clock::time_point::max() : deadlines_.begin()->first;
    deadlines_.erase({record.seen+std::chrono::milliseconds(lease_ms_),record.member.worker_id});
    record.seen=Clock::now();
    const auto deadline=record.seen+std::chrono::milliseconds(lease_ms_);
    deadlines_.emplace(deadline,record.member.worker_id);
    // Ordinary renewals move deadlines later; waking both maintenance threads
    // on every heartbeat would itself create a cluster-wide wakeup storm.
    if (deadline<previous) maintenance_wake_->notify();
}
void ClusterRegistry::expire_locked() {
    const auto now=Clock::now();
    while (!deadlines_.empty() && deadlines_.begin()->first<=now) {
        const auto id=deadlines_.begin()->second;
        deadlines_.erase(deadlines_.begin());
        auto found=records_.find(id);
        if (found==records_.end()) continue;
        auto &record=found->second;
        if (record.member.state=="lost") {
            // Explicit drain policy survives history reclamation until resume.
            if (!record.draining) records_.erase(found);
            continue;
        }
        registrations_.erase(record.member.worker.registration);
        endpoints_.erase(record.member.worker.endpoint.str());
        cleanup_.erase({record.cleanup_due,id});
        record.member.state="lost"; membership_changed();
        record.channel_peer.reset();
        member_event(record.member,"member_lost","membership lease expired");
        record.reservations.clear(); record.closing_queries.clear();
        record.member.inventory.active_attempts.clear();
        record.active_keys.clear(); record.completed_keys.clear(); record.occupied_count=0;
        record.seen=now;
        deadlines_.emplace(now+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id);
    }
}
void ClusterRegistry::schedule_cleanup_locked(Record &record) {
    if (!record.reports || record.cleanup_running || record.closing_queries.empty() || record.member.state=="lost") return;
    if (cleanup_.count({record.cleanup_due,record.member.worker_id})) return;
    record.cleanup_due=Clock::now();
    cleanup_.emplace(record.cleanup_due,record.member.worker_id);
    maintenance_wake_->notify();
}
void ClusterRegistry::watch_query_drain(const SchedulingWorker &worker,const std::string &query,std::function<void()> confirmed) {
    require(!worker.incarnation.empty() && !query.empty() && bool(confirmed),"invalid drain observer");
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);
    const auto key=worker.endpoint.str()+"|"+worker.incarnation+"|"+query;
    auto found=drain_watches_.find(key);
    if(found==drain_watches_.end()) {
        DrainWatch watch;watch.worker=worker;watch.query=query;
        found=drain_watches_.emplace(key,std::move(watch)).first;
        drain_due_.emplace(Clock::now(),key);
    }
    found->second.confirmed.push_back(std::move(confirmed));maintenance_wake_->notify();
}
void ClusterRegistry::maintain() {
    const auto stopped=CancellationContext{}.with(maintenance_stop_.token());
    std::unique_lock<SchedulingMutex<std::mutex>> lock(mutex_);
    while (true) {
        const auto seen=maintenance_wake_->version.load();
        expire_locked();
        // At most eight futures: only consume ready replies on this state turn.
        auto ready=std::find_if(pending_closes_.begin(),pending_closes_.end(),[](const auto &call) {
            return call->launched && (call->error || call->closed ||
                (call->reply.valid() && call->reply.wait_for(std::chrono::seconds(0))==std::future_status::ready));
        });
        if(ready!=pending_closes_.end()) {
            const auto call=*ready;pending_closes_.erase(ready);
            bool closed=call->closed;
            if(call->reply.valid())try {closed=call->reply.get()=="closed";}catch(...) {closed=false;}
            if(!call->watch.empty()) {
                lock.unlock();size_t acknowledged=0;
                try {if(closed)for(const auto &callback:call->callbacks){callback();++acknowledged;}}catch(...) {}
                lock.lock();auto found=drain_watches_.find(call->watch);
                if(found!=drain_watches_.end()) {
                    auto &watch=found->second;
                    watch.confirmed.erase(watch.confirmed.begin(),watch.confirmed.begin()+acknowledged);
                    watch.running=false;
                    if(watch.confirmed.empty())drain_watches_.erase(found);
                    else drain_due_.emplace(Clock::now()+std::chrono::milliseconds(1000),call->watch);
                }
            } else if(auto *current=find_locked(call->worker)) {
                current->cleanup_running=false;
                if(closed) {
                    erase_query_reservations(*current,call->query);
                    current->closing_queries.erase(call->query);
                }
                if(!current->closing_queries.empty()) {
                    current->cleanup_due=Clock::now()+std::chrono::milliseconds(closed?0:1000);
                    cleanup_.emplace(current->cleanup_due,current->member.worker_id);
                }
            }
            continue;
        }
        if(stopping_ && pending_closes_.empty())return;
        std::shared_ptr<PendingClose> call;
        if(!stopping_ && pending_closes_.size()<close_limit_) {
            if(!drain_due_.empty() && drain_due_.begin()->first<=Clock::now() &&
                (cleanup_.empty() || cleanup_.begin()->first>drain_due_.begin()->first)) {
                const auto key=drain_due_.begin()->second;
                auto found=drain_watches_.find(key);
                if(found==drain_watches_.end() || found->second.running){drain_due_.erase(drain_due_.begin());continue;}
                call=std::make_shared<PendingClose>();
                call->worker=found->second.worker;call->query=found->second.query;call->watch=key;
                call->callbacks=found->second.confirmed;
                const auto &worker=call->worker;
                const auto successor=records_.find(worker.worker_id);
                if(successor!=records_.end() && !worker.worker_id.empty() && !worker.root_lock_identity.empty()) {
                    const auto &member=successor->second.member;
                    const auto &inventory=member.inventory;
                    if(member.worker.incarnation!=worker.incarnation && inventory.root_lock_identity==worker.root_lock_identity)
                        call->closed=worker.boot_generation ? inventory.boot_sequence_id==worker.boot_sequence_id &&
                            inventory.boot_generation>worker.boot_generation : inventory.previous_incarnation==worker.incarnation;
                }
                pending_closes_.push_back(call);found->second.running=true;
                drain_due_.erase(drain_due_.begin());
            } else if(!cleanup_.empty() && cleanup_.begin()->first<=Clock::now()) {
                auto found=records_.find(cleanup_.begin()->second);
                if(found==records_.end() || found->second.member.state=="lost" || found->second.closing_queries.empty()) {
                    cleanup_.erase(cleanup_.begin());continue;
                }
                auto &record=found->second;
                // A heartbeat may have scheduled another due key while an RPC was active.
                if(record.cleanup_running){cleanup_.erase(cleanup_.begin());continue;}
                auto next=record.closing_queries.upper_bound(record.last_cleanup_query);
                if(next==record.closing_queries.end())next=record.closing_queries.begin();
                call=std::make_shared<PendingClose>();call->worker=record.member.worker;call->query=*next;
                pending_closes_.push_back(call);record.last_cleanup_query=call->query;record.cleanup_running=true;
                cleanup_.erase(cleanup_.begin());
            }
        }
        if(call) {
            if(call->closed){call->launched=true;continue;}
            // Install the owned identity before launch. Completion only signals;
            // no RPC callback enters Registry or captures its lifetime.
            lock.unlock();std::future<std::string> reply;std::exception_ptr error;
            try {reply=NetworkClient(call->worker.endpoint,rpc_timeout_ms_).close_query_async(
                call->worker.incarnation,call->query,stopped,[wake=maintenance_wake_]{wake->notify();});}
            catch(...) {error=std::current_exception();}
            lock.lock();call->reply=std::move(reply);call->error=error;call->launched=true;
            maintenance_wake_->notify();continue;
        }
        auto next=Clock::now()+std::chrono::seconds(1);
        if(!deadlines_.empty())next=std::min(next,deadlines_.begin()->first);
        // Due work cannot start at capacity (or during stop); do not busy-spin on it.
        if(!stopping_ && pending_closes_.size()<close_limit_) {
            if(!cleanup_.empty())next=std::min(next,cleanup_.begin()->first);
            if(!drain_due_.empty())next=std::min(next,drain_due_.begin()->first);
        }
        // The signal mutex closes the predicate-to-wait race for RPC callbacks
        // which cannot take the Registry mutex. Never reacquire Registry under it.
        lock.unlock();
        {
            std::unique_lock<std::mutex> wait_lock(maintenance_wake_->mutex);
            maintenance_wake_->changed.wait_until(wait_lock,next,[&]{return maintenance_wake_->version.load()!=seen;});
        }
        lock.lock();
    }
}
uint32_t ClusterRegistry::occupied(const Record &record) {
    return record.occupied_count;
}
void ClusterRegistry::update_inventory(Record &record, WorkerInventory inventory) {
    if(record.member.worker.result_lease_protocol!=inventory.result_lease_protocol)membership_changed();
    record.member.worker.result_lease_protocol=inventory.result_lease_protocol;
    // Raw capability is immutable; using it additionally requires this exact
    // registration to have been installed by the Worker daemon. Direct/static
    // registration remains a valid full-request path.
    const auto definition_protocol=inventory.registration_protocol==1 && inventory.registration_ready &&
        inventory.installed_registration==record.member.worker.registration ? inventory.task_definition_protocol : 0;
    if(record.member.worker.task_definition_protocol!=definition_protocol)membership_changed();
    record.member.worker.task_definition_protocol=definition_protocol;
    const auto metadata_protocol=definition_protocol ? inventory.broadcast_metadata_protocol : 0;
    if(record.member.worker.broadcast_metadata_protocol!=metadata_protocol)membership_changed();
    record.member.worker.broadcast_metadata_protocol=metadata_protocol;
    std::unordered_set<std::string> active(inventory.active_attempts.begin(), inventory.active_attempts.end());
    for (auto it = record.completed_keys.begin(); it != record.completed_keys.end();) {
        if (active.erase(it->first) || inventory.snapshot_sequence <= it->second) ++it;
        else it = record.completed_keys.erase(it);
    }
    uint32_t count = static_cast<uint32_t>(active.size());
    for (const auto &reservation : record.reservations)
        if (!active.count(reservation.first)) ++count;
    record.active_keys = std::move(active);
    if (count < record.occupied_count) mutex_.request_notification();
    record.occupied_count = count;
    record.member.inventory = std::move(inventory);
}
void ClusterRegistry::erase_reservation(Record &record, const std::string &key) {
    if (record.reservations.erase(key) && !record.active_keys.count(key)) { --record.occupied_count; mutex_.request_notification(); }
}
void ClusterRegistry::erase_query_reservations(Record &record, const std::string &query) {
    for (auto it = record.reservations.begin(); it != record.reservations.end();) {
        if (it->second.query != query) { ++it; continue; }
        if (!record.active_keys.count(it->first)) { --record.occupied_count; mutex_.request_notification(); }
        it = record.reservations.erase(it);
    }
}
ClusterRegistry::Record *ClusterRegistry::find_locked(const SchedulingWorker &worker) {
    const auto indexed=registrations_.find(worker.registration);
    if (indexed==registrations_.end()) return nullptr;
    auto found=records_.find(indexed->second);
    return found!=records_.end() && same(found->second.member.worker,worker) ? &found->second : nullptr;
}
std::string ClusterRegistry::register_worker(const std::string &id, const std::string &incarnation, const Endpoint &endpoint) {
    identity(id); identity(incarnation);
    std::string observed_registration;
    bool observed_lost = false;
    {
        std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
        auto found=records_.find(id);
        if (found!=records_.end() && found->second.member.state!="lost" &&
            found->second.member.worker.incarnation==incarnation && found->second.member.worker.endpoint.str()==endpoint.str())
            return found->second.member.worker.registration; // Lost ACK retry, not a new lease.
        if (found!=records_.end()) {
            observed_registration=found->second.member.worker.registration;
            observed_lost=found->second.member.state=="lost";
            require(found->second.member.state=="lost" || found->second.member.worker.endpoint.str()==endpoint.str(),
                "live Worker ID already registered at another endpoint");
        }
        auto owner=endpoints_.find(endpoint.str());
        require(owner==endpoints_.end() || owner->second==id,"endpoint already belongs to another Worker");
        require(records_.count(id) || records_.size()<member_limit_,"member registry full");
        // Leave RPC handlers available for established members during join storms.
        if (registrations_inflight_>=2) throw WorkerBusy("registration verification busy; retry with backoff");
        ++registrations_inflight_;
    }
    WorkerInventory inventory;
    std::shared_ptr<void> channel_peer;
    try {
        // Retain before reverse verification, without holding the Registry lock.
        // A failed/stale registration releases this provisional reference.
        channel_peer=retain_rpc_peer(endpoint);
        inventory=inventory_reader_(endpoint,incarnation); compatible(inventory,id,result_root_sha256_);
    }
    catch (...) { std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); --registrations_inflight_; throw; }
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); --registrations_inflight_; expire_locked();
    require(records_.count(id) || records_.size()<member_limit_,"member registry full");
    auto owner=endpoints_.find(endpoint.str());
    require(owner==endpoints_.end() || owner->second==id,"endpoint already belongs to another Worker");
    const auto current=records_.find(id);
    const auto current_registration=current==records_.end() ? std::string{} : current->second.member.worker.registration;
    if (current_registration!=observed_registration ||
        (current!=records_.end() && (current->second.member.state=="lost")!=observed_lost)) {
        if (current!=records_.end() && current->second.member.state!="lost" &&
            current->second.member.worker.incarnation==incarnation && current->second.member.worker.endpoint.str()==endpoint.str())
            return current_registration;
        throw WorkerBusy("membership changed during registration verification; retry");
    }
    auto &record=records_[id];
    require(record.member.worker.registration.empty() || record.member.state=="lost" ||
        record.member.worker.endpoint.str()==endpoint.str(),"live Worker ID already registered at another endpoint");
    bool registration_changed=false;
    // Inventory exposes the persistent ID; a live duplicate root cannot claim this ID.
    if (!record.member.worker.registration.empty() && record.member.state!="lost" &&
        record.member.worker.incarnation==incarnation) {
        require(record.member.worker.endpoint.str()==endpoint.str(),"same incarnation changed endpoint");
        require_same_capabilities(record.member.inventory,inventory);
        resource_update(record.member.inventory,inventory);
    } else {
        registration_changed=true;
        // A new registration fences every prior lease, even for the same process.
        deadlines_.erase({record.seen+std::chrono::milliseconds(record.member.state=="lost" ? std::max(lease_ms_*2,60000) : lease_ms_),id});
        cleanup_.erase({record.cleanup_due,id});
        registrations_.erase(record.member.worker.registration);
        endpoints_.erase(record.member.worker.endpoint.str());
        const bool draining=record.draining;
        record=Record{}; record.draining=draining;
        record.member.worker={endpoint,incarnation,token(),inventory.slots};
    }
    record.member.worker.slots=inventory.slots;
    record.member.worker.root_lock_identity=inventory.root_lock_identity;
    record.member.worker.boot_sequence_id=inventory.boot_sequence_id;
    record.member.worker.boot_generation=inventory.boot_generation;
    record.channel_peer=std::move(channel_peer);
    record.member.worker.task_status_updates=inventory.task_status_protocol==1;
    record.member.worker.task_protocol=inventory.task_protocol;
    record.member.worker.scan_preparation_protocol=inventory.scan_preparation_protocol;
    record.member.worker.task_result_protocol=inventory.task_result_protocol;
    record.member.worker.remote_protocol=inventory.remote_protocol;
    record.member.worker_id=id;record.member.worker.worker_id=id; update_inventory(record, inventory);
    record.member.state=member_state(record.draining,inventory,record.member.worker.registration);
    endpoints_[endpoint.str()]=id; registrations_[record.member.worker.registration]=id; membership_changed();
    renew_locked(record);
    if(registration_changed)member_event(record.member,"member_registered");
    return record.member.worker.registration;
}
SchedulingWorker ClusterRegistry::task_status_sender(const std::string &id,const std::string &incarnation,const std::string &registration) {
    identity(id);identity(incarnation);identity(registration);
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);expire_locked();
    const auto found=records_.find(id);
    require(found!=records_.end() && found->second.member.state!="lost" &&
        found->second.member.worker.incarnation==incarnation && found->second.member.worker.registration==registration &&
        found->second.member.worker.task_status_updates,"expired, stale or unsupported task status sender");
    // A status notice does not renew the independent membership lease.
    return found->second.member.worker;
}
void ClusterRegistry::heartbeat(const std::string &id, const std::string &incarnation, const std::string &registration) {
    SchedulingWorker worker; std::set<std::string> closing;
    {
        std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
        const auto it=records_.find(id);
        require(it!=records_.end() && it->second.member.worker.incarnation==incarnation &&
            it->second.member.worker.registration==registration && it->second.member.state!="lost","expired or stale heartbeat");
        worker=it->second.member.worker; closing=it->second.closing_queries;
    }
    NetworkClient client(worker.endpoint,rpc_timeout_ms_);
    std::set<std::string> closed;
    for (const auto &query:closing) if (client.close_query(incarnation,query)) closed.insert(query);
    auto inventory=client.inventory(incarnation); compatible(inventory,id,result_root_sha256_);
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
    auto *record=find_locked(worker);
    require(record && record->member.state!="lost","membership changed during heartbeat");
    require_same_capabilities(record->member.inventory,inventory);
    if (stale_inventory(record->member.inventory, inventory)) { renew_locked(*record); return; }
    resource_update(record->member.inventory,inventory);
    const std::string state=member_state(record->draining,inventory,record->member.worker.registration);
    const bool changed=record->member.worker.slots!=inventory.slots || record->member.state!=state;
    if (changed) membership_changed();
    record->member.worker.slots=inventory.slots;record->member.state=state;
    for (const auto &query : closed) erase_query_reservations(*record, query);
    for (const auto &query:closed) record->closing_queries.erase(query);
    update_inventory(*record, std::move(inventory)); renew_locked(*record);
    if(changed)member_event(record->member,"member_state");
}
bool ClusterRegistry::heartbeat_report(const std::string &id,const std::string &incarnation,
    const std::string &registration,WorkerInventory inventory) {
    identity(id); identity(incarnation); identity(registration); compatible(inventory,id,result_root_sha256_);
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
    auto found=records_.find(id);
    if (found==records_.end() || found->second.member.state=="lost" ||
        found->second.member.worker.incarnation!=incarnation || found->second.member.worker.registration!=registration) return false;
    auto &record=found->second;
    require_same_capabilities(record.member.inventory,inventory);
    if (stale_inventory(record.member.inventory, inventory)) { renew_locked(record); return true; }
    resource_update(record.member.inventory,inventory);
    const std::string state=member_state(record.draining,inventory,record.member.worker.registration);
    const bool changed=record.member.worker.slots!=inventory.slots || record.member.state!=state;
    if (changed) membership_changed();
    record.member.worker.slots=inventory.slots;record.member.state=state;
    update_inventory(record, std::move(inventory)); record.reports=true;
    renew_locked(record); schedule_cleanup_locked(record);
    if(changed)member_event(record.member,"member_state");
    return true;
}
void ClusterRegistry::drain(const std::string &id,bool enabled) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
    const auto it=records_.find(id); require(it!=records_.end(),"unknown Worker");
    const bool changed=it->second.draining!=enabled;
    if (changed) membership_changed();
    it->second.draining=enabled;
    if (!enabled && it->second.member.state=="lost") {
        deadlines_.erase({it->second.seen+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id});
        it->second.seen=Clock::now();
        deadlines_.emplace(it->second.seen+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id);
        maintenance_wake_->notify();
    }
    if (it->second.member.state!="lost") it->second.member.state=member_state(enabled,it->second.member.inventory,it->second.member.worker.registration);
    if(changed)member_event(it->second.member,enabled?"member_drained":"member_resumed");
}
std::vector<ClusterMember> ClusterRegistry::members() {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked(); std::vector<ClusterMember> result;
    for (const auto &entry:records_) {
        auto member=entry.second.member;
        member.reserved=static_cast<uint32_t>(entry.second.reservations.size());
        member.occupied=occupied(entry.second); result.push_back(std::move(member));
    }
    return result;
}
std::pair<uint64_t,uint64_t> ClusterRegistry::maintenance_slots_locked(uint32_t percent) const {
    uint64_t slots = 0, reserved = 0;
    for (const auto &entry : records_) {
        const auto &node = entry.second;
        if (node.member.state == "alive") slots += node.member.worker.slots;
        for (const auto &reservation : node.reservations)
            if (reservation.second.maintenance) ++reserved;
    }
    return {reserved,slots * percent / 100};
}
bool ClusterRegistry::maintenance_available_locked(uint32_t percent) const {
    const auto [reserved,limit] = maintenance_slots_locked(percent);
    return reserved < limit;
}
std::pair<uint64_t,uint64_t> ClusterRegistry::maintenance_slots(uint32_t percent) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);
    expire_locked();
    return maintenance_slots_locked(percent);
}
bool ClusterRegistry::maintenance_available(uint32_t percent) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);
    expire_locked();
    return maintenance_available_locked(percent);
}
bool ClusterRegistry::reserve(const SchedulingWorker &worker,const TaskIdentity &task,
    std::optional<uint32_t> maintenance_percent) {
    const auto key=remote_task_key(task);
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked(); auto *record=find_locked(worker);
    if (!record || record->member.state!="alive") return false;
    if (record->reservations.count(key)) return true;
    if (!record->active_keys.count(key) && occupied(*record)>=record->member.worker.slots) return false;
    if (maintenance_percent && !maintenance_available_locked(*maintenance_percent)) return false;
    record->reservations.emplace(key,Reservation{task.query_id, maintenance_percent.has_value()});
    if (!record->active_keys.count(key)) ++record->occupied_count;
    return true;
}
void ClusterRegistry::release(const SchedulingWorker &worker,const TaskIdentity &task) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); auto *record=find_locked(worker);
    if (record) erase_reservation(*record, remote_task_key(task));
}
void ClusterRegistry::completed(const SchedulingWorker &worker,const TaskIdentity &task,uint64_t sequence) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);
    auto *record=find_locked(worker);
    if (!record || record->member.state=="lost") return;
    const auto key=remote_task_key(task);
    // Only the scheduler's still-owned Attempt can confirm termination. A
    // duplicate or late completion must not create new state or free capacity.
    if (!record->reservations.count(key)) return;
    erase_reservation(*record,key);
    if (record->member.inventory.snapshot_sequence && sequence) {
        record->completed_keys.emplace(key,sequence);
        if (record->active_keys.erase(key)) { --record->occupied_count; mutex_.request_notification(); }
    }
}
bool ClusterRegistry::valid(const SchedulingWorker &worker) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked(); const auto *record=find_locked(worker);
    return record && record->member.state!="lost";
}
void ClusterRegistry::finish_query(const SchedulingWorker &worker,const std::string &query,bool closed) {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); auto *record=find_locked(worker);
    if (!record || record->member.state=="lost") return;
    if (!closed) { record->closing_queries.insert(query); schedule_cleanup_locked(*record); return; }
    erase_query_reservations(*record, query);
    record->closing_queries.erase(query);
}
SchedulingHooks ClusterRegistry::scheduling(std::optional<uint32_t> maintenance_percent) {
    SchedulingHooks hooks{
        [this] {
            std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
            std::vector<SchedulingWorker> result; result.reserve(records_.size());
            for (const auto &entry:records_) if (entry.second.member.state=="alive") result.push_back(entry.second.member.worker);
            return result;
        },
        [this,maintenance_percent](const auto &w,const auto &t) { return reserve(w,t,maintenance_percent); },
        [this](const auto &w,const auto &t) { release(w,t); },
        [this](const auto &w) { return valid(w); },
        [this](const auto &w,const std::function<void()> &publish) {
            std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked(); const auto *record=find_locked(w);
            if (!record || record->member.state=="lost") return false;
            publish(); return true;
        },
        [this](const auto &w,const auto &q,bool closed) { finish_query(w,q,closed); },
        [this](const auto &w,const auto &t) {
            std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked(); const auto *record=find_locked(w);
            return record && record->member.state=="alive" &&
                (record->reservations.count(remote_task_key(t)) || occupied(*record)<record->member.worker.slots);
        }
    };
    hooks.resource_domain = this;
    hooks.subscribe_changes = [signal=changes_](std::function<void()> wake) { return signal->subscribe(std::move(wake)); };
    hooks.completed = [this](const auto &worker,const auto &task,uint64_t sequence) { completed(worker,task,sequence); };
    hooks.offers = [this] {
        std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
        std::vector<SchedulingCandidate> offers;
        offers.reserve(records_.size());
        for (const auto &entry : records_) if (entry.second.member.state == "alive")
            offers.push_back({entry.second.member.worker, true, occupied(entry.second)});
        return offers;
    };
    hooks.membership_snapshot=[this](uint64_t &revision) -> std::optional<std::vector<SchedulingCandidate>> {
        std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_);expire_locked();
        if (revision==membership_revision_) return std::nullopt;
        std::vector<SchedulingCandidate> snapshot;snapshot.reserve(records_.size());
        for (const auto &entry:records_) if (entry.second.member.state!="lost")
            snapshot.push_back({entry.second.member.worker,entry.second.member.state=="alive",0});
        revision=membership_revision_;return snapshot;
    };
    return hooks;
}
std::string ClusterRegistry::describe() {
    std::lock_guard<SchedulingMutex<std::mutex>> lock(mutex_); expire_locked();
    std::ostringstream out;
    out << "LEMO_RESOURCES 1 " << records_.size();
    for (const auto &entry : records_) {
        const auto &record = entry.second;
        out << '\n' << std::quoted(entry.first) << ' ' << record.member.state << ' '
            << std::quoted(record.member.worker.incarnation) << ' ' << std::quoted(record.member.worker.registration)
            << " slots=" << record.member.worker.slots << " occupied=" << occupied(record);
        for (const auto &reservation : record.reservations)
            out << "\n  reserved " << std::quoted(reservation.first) << " query=" << std::quoted(reservation.second.query);
        for (const auto &active : record.member.inventory.active_attempts) out << "\n  reported " << std::quoted(active);
        for (const auto &query : record.closing_queries) out << "\n  closing " << std::quoted(query);
    }
    return out.str();
}
} // namespace lemo
