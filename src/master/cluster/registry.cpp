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
ClusterRegistry::ClusterRegistry(int lease_ms, int rpc_timeout_ms) : lease_ms_(lease_ms), rpc_timeout_ms_(rpc_timeout_ms) {
    require(lease_ms>=500 && lease_ms<=3600000 && rpc_timeout_ms>0 && rpc_timeout_ms<=60000,"invalid membership timeouts");
}
void ClusterRegistry::expire_locked() {
    const auto now=std::chrono::steady_clock::now();
    for (auto &entry:records_) if (now-entry.second.seen >= std::chrono::milliseconds(lease_ms_)) {
        entry.second.member.state="lost";
        // Expiry fences this registration. A rejoining process supplies fresh
        // inventory, including any still-running old tasks, before new admission.
        entry.second.reservations.clear();
        entry.second.closing_queries.clear();
    }
}
uint32_t ClusterRegistry::occupied(const Record &record) {
    std::set<std::string> keys(record.member.inventory.active_attempts.begin(),record.member.inventory.active_attempts.end());
    for (const auto &reservation:record.reservations) keys.insert(reservation.first);
    return static_cast<uint32_t>(keys.size());
}
ClusterRegistry::Record *ClusterRegistry::find_locked(const SchedulingWorker &worker) {
    for (auto &entry:records_) if (same(entry.second.member.worker,worker)) return &entry.second;
    return nullptr;
}
std::string ClusterRegistry::register_worker(const std::string &id, const std::string &incarnation, const Endpoint &endpoint) {
    identity(id); identity(incarnation);
    bool observed_member = false, observed_lost = false;
    std::string observed_registration;
    {
        std::lock_guard<std::mutex> lock(mutex_); expire_locked();
        const auto found = records_.find(id);
        observed_member = found != records_.end();
        if (observed_member) {
            observed_registration = found->second.member.worker.registration;
            observed_lost = found->second.member.state == "lost";
        }
    }
    const auto inventory=NetworkClient(endpoint,rpc_timeout_ms_).inventory(incarnation);
    compatible(inventory,id);
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    const auto current = records_.find(id);
    // Network I/O stays outside the lock. A late reply cannot replace a newer
    // registration or revive a lease that expired while inventory was read.
    require(observed_member == (current != records_.end()) &&
        (!observed_member || (current->second.member.worker.registration == observed_registration &&
            (current->second.member.state == "lost") == observed_lost)),
        "membership changed during registration");
    require(records_.count(id) || records_.size()<1024,"member registry full");
    for (const auto &entry:records_) if (entry.first!=id)
        require(entry.second.member.worker.endpoint.str()!=endpoint.str(),"endpoint already belongs to another Worker");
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
        const bool draining=record.draining;
        record=Record{}; record.draining=draining;
        record.member.worker={endpoint,incarnation,token(),inventory.slots};
    }
    record.member.worker.slots=inventory.slots;
    record.member.worker.task_status_updates=inventory.task_status_protocol==1;
    record.member.worker_id=id; record.member.inventory=inventory;
    record.member.state=record.draining ? "draining" : (inventory.resource_ready ? "alive" : "updating");
    record.seen=std::chrono::steady_clock::now();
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
    record->member.worker.slots=inventory.slots;
    record->member.state=record->draining ? "draining" : (inventory.resource_ready ? "alive" : "updating");
    for (auto it=record->reservations.begin();it!=record->reservations.end();)
        if (closed.count(it->second.query)) it=record->reservations.erase(it); else ++it;
    for (const auto &query:closed) record->closing_queries.erase(query);
    record->member.inventory=std::move(inventory); record->seen=std::chrono::steady_clock::now();
}
void ClusterRegistry::drain(const std::string &id,bool enabled) {
    std::lock_guard<std::mutex> lock(mutex_); expire_locked();
    const auto it=records_.find(id); require(it!=records_.end(),"unknown Worker");
    it->second.draining=enabled;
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
    const auto key=remote_task_key(task);
    std::lock_guard<std::mutex> lock(mutex_);expire_locked();auto *target=find_locked(worker);
    if(!target || target->member.state!="alive")return false;
    if(target->reservations.count(key))return true;
    // Reject a full target before scanning predecessor proofs, under the same
    // lock as membership, priority and the final reservation (no advisory race).
    if(occupied(*target)>=target->member.worker.slots)return false;
    // No capacity release, inventory refresh, drain/resume or registration can
    // occur between this precedence check and committing the new reservation.
    for(const auto &prior:predecessors)for(const auto &item:records_){
        const auto &record=item.second;if(record.member.state!="alive")continue;
        const auto excluded=std::any_of(prior.unavailable.begin(),prior.unavailable.end(),[&](const auto &w){return same(w,record.member.worker);});
        if(!excluded && (record.reservations.count(remote_task_key(prior.identity)) || occupied(record)<record.member.worker.slots))return false;
    }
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
    if (!closed) { record->closing_queries.insert(query); return; }
    for (auto it=record->reservations.begin();it!=record->reservations.end();)
        if (it->second.query==query) it=record->reservations.erase(it); else ++it;
    record->closing_queries.erase(query);
}
SchedulingHooks ClusterRegistry::scheduling() {
    SchedulingHooks hooks{
        [this] { std::vector<SchedulingWorker> result; for (const auto &m:members()) if (m.state=="alive") result.push_back(m.worker); return result; },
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
    if (command=="register") {
        const auto id=in.text(80), incarnation=in.text(80), endpoint=in.text(256); in.end();
        out << std::quoted(registry.register_worker(id,incarnation,Endpoint::parse(endpoint)));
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
