#include "cspark/worker/client.hpp"
#include "cspark/master/registry.hpp"
#include "../../protocol/cluster_detail.hpp"
#include <algorithm>

namespace cspark {
using namespace cluster_protocol;
namespace {
void compatible(const WorkerInventory &inventory, const std::string &id) {
    identity(id);
    require(inventory.worker_id==id && inventory.duckdb_version=="v2.0.0" && inventory.task_protocol==5 && inventory.remote_protocol==7 &&
        inventory.hash_semantics=="duckdb_hash_2_0_0", "incompatible Worker identity/protocol/DuckDB/hash");
}
void resource_update(const WorkerInventory &old, const WorkerInventory &next) {
    require(old.result_lease_protocol==next.result_lease_protocol,"Worker result capability changed within incarnation");
    require(old.task_status_protocol==next.task_status_protocol,"Worker task status capability changed within incarnation");
    const bool same = old.slots==next.slots && old.threads==next.threads && old.memory_bytes==next.memory_bytes &&
        old.resource_config==next.resource_config;
    require(next.resource_revision>=old.resource_revision &&
        (same || (next.resource_revision>old.resource_revision && next.resource_revision>0)),
        "Worker resources changed without a newer configuration revision");
}
bool same(const SchedulingWorker &a, const SchedulingWorker &b) {
    return a.endpoint.str()==b.endpoint.str() && a.incarnation==b.incarnation && a.registration==b.registration;
}
}
ClusterRegistry::ClusterRegistry(int lease_ms, int rpc_timeout_ms, InventoryReader inventory_reader)
    : lease_ms_(lease_ms), rpc_timeout_ms_(rpc_timeout_ms), inventory_reader_(std::move(inventory_reader)) {
    require(lease_ms>=500 && lease_ms<=3600000 && rpc_timeout_ms>0 && rpc_timeout_ms<=60000,"invalid membership timeouts");
    if (!inventory_reader_) inventory_reader_=[rpc_timeout_ms](const Endpoint &endpoint,const std::string &incarnation) {
        return NetworkClient(endpoint,rpc_timeout_ms).inventory(incarnation);
    };
    try { for (int i=0;i<2;++i) maintenance_.emplace_back([this]{maintain();}); }
    catch (...) {
        { std::lock_guard<std::mutex> lock(mutex_); stopping_=true; }
        maintenance_wake_.notify_all();
        for (auto &thread:maintenance_) thread.join();
        throw;
    }
}
ClusterRegistry::~ClusterRegistry() {
    { std::lock_guard<std::mutex> lock(mutex_); stopping_=true; }
    maintenance_wake_.notify_all();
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
    if (deadline<previous) maintenance_wake_.notify_one();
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
        record.member.state="lost"; ++membership_revision_;
        record.reservations.clear(); record.closing_queries.clear();
        record.member.inventory.active_attempts.clear();
        record.seen=now;
        deadlines_.emplace(now+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id);
    }
}
void ClusterRegistry::schedule_cleanup_locked(Record &record) {
    if (!record.reports || record.cleanup_running || record.closing_queries.empty() || record.member.state=="lost") return;
    if (cleanup_.count({record.cleanup_due,record.member.worker_id})) return;
    record.cleanup_due=Clock::now();
    cleanup_.emplace(record.cleanup_due,record.member.worker_id);
    maintenance_wake_.notify_one();
}
void ClusterRegistry::maintain() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stopping_) {
        expire_locked();
        if (!cleanup_.empty() && cleanup_.begin()->first<=Clock::now()) {
            auto found=records_.find(cleanup_.begin()->second); cleanup_.erase(cleanup_.begin());
            if (found==records_.end() || found->second.member.state=="lost" || found->second.closing_queries.empty()) continue;
            auto &record=found->second;
            const auto worker=record.member.worker;
            auto next_query=record.closing_queries.upper_bound(record.last_cleanup_query);
            if (next_query==record.closing_queries.end()) next_query=record.closing_queries.begin();
            const auto query=*next_query; record.last_cleanup_query=query;
            record.cleanup_running=true;
            lock.unlock();
            bool closed=false;
            try { closed=NetworkClient(worker.endpoint,rpc_timeout_ms_).close_query(worker.incarnation,query); }
            catch (const std::exception &) {} // Unknown termination retains the reservation.
            lock.lock();
            auto *current=find_locked(worker);
            if (!current) continue; // Replacement owns a separate cleanup ledger.
            current->cleanup_running=false;
            if (closed) {
                for (auto it=current->reservations.begin();it!=current->reservations.end();)
                    if (it->second.query==query) it=current->reservations.erase(it); else ++it;
                current->closing_queries.erase(query);
            }
            if (!current->closing_queries.empty()) {
                current->cleanup_due=Clock::now()+std::chrono::milliseconds(1000);
                cleanup_.emplace(current->cleanup_due,current->member.worker_id);
            }
            continue;
        }
        auto next=Clock::now()+std::chrono::seconds(1);
        if (!deadlines_.empty()) next=std::min(next,deadlines_.begin()->first);
        if (!cleanup_.empty()) next=std::min(next,cleanup_.begin()->first);
        maintenance_wake_.wait_until(lock,next);
    }
}
uint32_t ClusterRegistry::occupied(const Record &record) {
    std::set<std::string> keys(record.member.inventory.active_attempts.begin(),record.member.inventory.active_attempts.end());
    for (const auto &reservation:record.reservations) keys.insert(reservation.first);
    return static_cast<uint32_t>(keys.size());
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
        std::lock_guard<std::mutex> lock(mutex_); expire_locked();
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
    try { inventory=inventory_reader_(endpoint,incarnation); compatible(inventory,id); }
    catch (...) { std::lock_guard<std::mutex> lock(mutex_); --registrations_inflight_; throw; }
    std::lock_guard<std::mutex> lock(mutex_); --registrations_inflight_; expire_locked();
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
    // Inventory exposes the persistent ID; a live duplicate root cannot claim this ID.
    if (!record.member.worker.registration.empty() && record.member.state!="lost" &&
        record.member.worker.incarnation==incarnation) {
        require(record.member.worker.endpoint.str()==endpoint.str(),"same incarnation changed endpoint");
        resource_update(record.member.inventory,inventory);
    } else {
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
    record.member.worker.task_status_updates=inventory.task_status_protocol==1;
    record.member.worker_id=id; record.member.inventory=inventory;
    record.member.state=record.draining ? "draining" : (inventory.resource_ready ? "alive" : "updating");
    endpoints_[endpoint.str()]=id; registrations_[record.member.worker.registration]=id; ++membership_revision_;
    renew_locked(record);
    return record.member.worker.registration;
}
SchedulingWorker ClusterRegistry::task_status_sender(const std::string &id,const std::string &incarnation,const std::string &registration) {
    identity(id);identity(incarnation);identity(registration);
    std::lock_guard<std::mutex> lock(mutex_);expire_locked();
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
        std::lock_guard<std::mutex> lock(mutex_); expire_locked();
        const auto it=records_.find(id);
        require(it!=records_.end() && it->second.member.worker.incarnation==incarnation &&
            it->second.member.worker.registration==registration && it->second.member.state!="lost","expired or stale heartbeat");
        worker=it->second.member.worker; closing=it->second.closing_queries;
    }
    NetworkClient client(worker.endpoint,rpc_timeout_ms_);
    std::set<std::string> closed;
    for (const auto &query:closing) if (client.close_query(incarnation,query)) closed.insert(query);
    auto inventory=client.inventory(incarnation); compatible(inventory,id);
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    auto *record=find_locked(worker);
    require(record && record->member.state!="lost","membership changed during heartbeat");
    resource_update(record->member.inventory,inventory);
    const std::string state=record->draining ? "draining" : (inventory.resource_ready ? "alive" : "updating");
    if (record->member.worker.slots!=inventory.slots || record->member.state!=state) ++membership_revision_;
    record->member.worker.slots=inventory.slots;record->member.state=state;
    for (auto it=record->reservations.begin();it!=record->reservations.end();)
        if (closed.count(it->second.query)) it=record->reservations.erase(it); else ++it;
    for (const auto &query:closed) record->closing_queries.erase(query);
    record->member.inventory=std::move(inventory); renew_locked(*record);
}
bool ClusterRegistry::heartbeat_report(const std::string &id,const std::string &incarnation,
    const std::string &registration,WorkerInventory inventory) {
    identity(id); identity(incarnation); identity(registration); compatible(inventory,id);
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    auto found=records_.find(id);
    if (found==records_.end() || found->second.member.state=="lost" ||
        found->second.member.worker.incarnation!=incarnation || found->second.member.worker.registration!=registration) return false;
    auto &record=found->second;
    resource_update(record.member.inventory,inventory);
    const std::string state=record.draining ? "draining" : (inventory.resource_ready ? "alive" : "updating");
    if (record.member.worker.slots!=inventory.slots || record.member.state!=state) ++membership_revision_;
    record.member.worker.slots=inventory.slots;record.member.state=state;
    record.member.inventory=std::move(inventory); record.reports=true;
    renew_locked(record); schedule_cleanup_locked(record); return true;
}
void ClusterRegistry::drain(const std::string &id,bool enabled) {
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    const auto it=records_.find(id); require(it!=records_.end(),"unknown Worker");
    if (it->second.draining!=enabled) ++membership_revision_;
    it->second.draining=enabled;
    if (!enabled && it->second.member.state=="lost") {
        deadlines_.erase({it->second.seen+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id});
        it->second.seen=Clock::now();
        deadlines_.emplace(it->second.seen+std::chrono::milliseconds(std::max(lease_ms_*2,60000)),id);
        maintenance_wake_.notify_all();
    }
    if (it->second.member.state!="lost") it->second.member.state=enabled ? "draining" : (it->second.member.inventory.resource_ready ? "alive" : "updating");
}
std::vector<ClusterMember> ClusterRegistry::members() {
    std::lock_guard<std::mutex> lock(mutex_); expire_locked(); std::vector<ClusterMember> result;
    for (const auto &entry:records_) {
        auto member=entry.second.member;
        member.reserved=static_cast<uint32_t>(entry.second.reservations.size());
        member.occupied=occupied(entry.second); result.push_back(std::move(member));
    }
    return result;
}
bool ClusterRegistry::reserve(const SchedulingWorker &worker,const TaskIdentity &task) {
    const auto key=remote_task_key(task);
    std::lock_guard<std::mutex> lock(mutex_); expire_locked(); auto *record=find_locked(worker);
    if (!record || record->member.state!="alive") return false;
    if (record->reservations.count(key)) return true;
    if (occupied(*record)>=record->member.worker.slots) return false;
    record->reservations.emplace(key,Reservation{task.query_id}); return true;
}
bool ClusterRegistry::reserve_prioritized(const SchedulingWorker &worker,const TaskIdentity &task,const std::vector<SchedulingPredecessor> &predecessors) {
    return reserve_prioritized_view(worker, task, [&](const SchedulingPredecessorCheck &check) {
        for (const auto &prior : predecessors) if (!check(prior.identity, prior.unavailable)) return false;
        return true;
    });
}
bool ClusterRegistry::reserve_prioritized_view(const SchedulingWorker &worker, const TaskIdentity &task,
    const SchedulingPredecessorView &predecessors) {
    const auto key=remote_task_key(task);
    std::lock_guard<std::mutex> lock(mutex_);expire_locked();auto *target=find_locked(worker);
    if(!target || target->member.state!="alive")return false;
    if(target->reservations.count(key))return true;
    // Reject a full target before scanning predecessor proofs, under the same
    // lock as membership, priority and the final reservation (no advisory race).
    if(occupied(*target)>=target->member.worker.slots)return false;
    // No capacity release, inventory refresh, drain/resume or registration can
    // occur between this precedence check and committing the new reservation.
    const bool eligible = predecessors([&](const TaskIdentity &identity, const std::vector<SchedulingWorker> &unavailable) {
        for (const auto &item : records_) {
            const auto &record = item.second;
            if (record.member.state != "alive") continue;
            const auto excluded = std::any_of(unavailable.begin(), unavailable.end(),
                [&](const auto &w) { return same(w, record.member.worker); });
            if (!excluded && (record.reservations.count(remote_task_key(identity)) ||
                occupied(record) < record.member.worker.slots)) return false;
        }
        return true;
    });
    if (!eligible) return false;
    target->reservations.emplace(key,Reservation{task.query_id});return true;
}
void ClusterRegistry::release(const SchedulingWorker &worker,const TaskIdentity &task) {
    std::lock_guard<std::mutex> lock(mutex_); auto *record=find_locked(worker);
    if (record) record->reservations.erase(remote_task_key(task));
}
bool ClusterRegistry::valid(const SchedulingWorker &worker) {
    std::lock_guard<std::mutex> lock(mutex_); expire_locked(); const auto *record=find_locked(worker);
    return record && record->member.state!="lost";
}
void ClusterRegistry::finish_query(const SchedulingWorker &worker,const std::string &query,bool closed) {
    std::lock_guard<std::mutex> lock(mutex_); auto *record=find_locked(worker);
    if (!record || record->member.state=="lost") return;
    if (!closed) { record->closing_queries.insert(query); schedule_cleanup_locked(*record); return; }
    for (auto it=record->reservations.begin();it!=record->reservations.end();)
        if (it->second.query==query) it=record->reservations.erase(it); else ++it;
    record->closing_queries.erase(query);
}
SchedulingHooks ClusterRegistry::scheduling() {
    SchedulingHooks hooks{
        [this] {
            std::lock_guard<std::mutex> lock(mutex_); expire_locked();
            std::vector<SchedulingWorker> result; result.reserve(records_.size());
            for (const auto &entry:records_) if (entry.second.member.state=="alive") result.push_back(entry.second.member.worker);
            return result;
        },
        [this](const auto &w,const auto &t) { return reserve(w,t); },
        [this](const auto &w,const auto &t) { release(w,t); },
        [this](const auto &w) { return valid(w); },
        [this](const auto &w,const std::function<void()> &publish) {
            std::lock_guard<std::mutex> lock(mutex_); expire_locked(); const auto *record=find_locked(w);
            if (!record || record->member.state=="lost") return false;
            publish(); return true;
        },
        [this](const auto &w,const auto &q,bool closed) { finish_query(w,q,closed); },
        [this](const auto &w,const auto &t) {
            std::lock_guard<std::mutex> lock(mutex_); expire_locked(); const auto *record=find_locked(w);
            return record && record->member.state=="alive" &&
                (record->reservations.count(remote_task_key(t)) || occupied(*record)<record->member.worker.slots);
        }
    };
    hooks.reserve_prioritized=[this](const auto &worker,const auto &task,const auto &predecessors){return reserve_prioritized(worker,task,predecessors);};
    hooks.reserve_prioritized_view = [this](const auto &worker, const auto &task, const auto &view) {
        return reserve_prioritized_view(worker, task, view);
    };
    hooks.membership_snapshot=[this](uint64_t &revision) -> std::optional<std::vector<SchedulingCandidate>> {
        std::lock_guard<std::mutex> lock(mutex_);expire_locked();
        if (revision==membership_revision_) return std::nullopt;
        std::vector<SchedulingCandidate> snapshot;snapshot.reserve(records_.size());
        for (const auto &entry:records_) if (entry.second.member.state!="lost")
            snapshot.push_back({entry.second.member.worker,entry.second.member.state=="alive",0});
        revision=membership_revision_;return snapshot;
    };
    return hooks;
}
std::string ClusterRegistry::describe() {
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    std::ostringstream out;
    out << "CSPARK_RESOURCES 1 " << records_.size();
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
bool handle_membership_request(ClusterRegistry &registry,const std::string &request,std::string &response) {
    Reader in(request); const auto command=in.word(); std::ostringstream out;
    if (command=="heartbeat_report") {
        const auto id=in.text(80), incarnation=in.text(80), registration=in.text(80), inventory=in.text(1024*1024); in.end();
        out << (registry.heartbeat_report(id,incarnation,registration,decode_worker_inventory(inventory)) ? "accepted" : "reregister");
    } else if (command=="register" || command=="register_with_lease") {
        const auto id=in.text(80), incarnation=in.text(80), endpoint=in.text(256); in.end();
        out << std::quoted(registry.register_worker(id,incarnation,Endpoint::parse(endpoint)));
        if (command=="register_with_lease") out << ' ' << registry.lease_ms();
    } else if (command=="heartbeat") {
        const auto id=in.text(80), incarnation=in.text(80), registration=in.text(80); in.end();
        registry.heartbeat(id,incarnation,registration); out << "accepted";
    } else if (command=="drain" || command=="resume") {
        const auto id=in.text(80); identity(id); in.end(); registry.drain(id,command=="drain"); out << "accepted";
    } else if (command=="members") {
        in.end(); const auto members=registry.members(); out << "CSPARK_MEMBERS 1 " << members.size();
        for (const auto &m:members) out << '\n' << std::quoted(m.worker_id) << ' ' << std::quoted(m.worker.incarnation)
            << ' ' << std::quoted(m.worker.registration) << ' ' << std::quoted(m.worker.endpoint.str()) << ' ' << m.state
            << ' ' << m.worker.slots << ' ' << m.inventory.threads << ' ' << m.inventory.memory_bytes
            << ' ' << m.reserved << ' ' << m.occupied;
    } else return false;
    response=out.str(); return true;
}
} // namespace cspark
