#include "lemo/common/environment.hpp"
#pragma once
#include "lemo/master/output_tracker.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include <atomic>
#include <charconv>
#include <cstdlib>
#include <algorithm>
#include <set>
#include <stdexcept>

namespace lemo::master_detail {
// Auxiliary retained metadata only: dispatch still charges every full logical
// request. Admission never waits under the query scheduling lock.
class BroadcastDescriptionBudget {
    struct Counter { std::atomic<uint64_t> bytes{0}, groups{0}; };
    struct Credit {
        std::shared_ptr<Counter> total, query;
        uint64_t bytes;
        Credit(std::shared_ptr<Counter> total_value,std::shared_ptr<Counter> query_value,uint64_t value)
            :total(std::move(total_value)),query(std::move(query_value)),bytes(value) {}
        ~Credit() {
            total->bytes.fetch_sub(bytes); query->bytes.fetch_sub(bytes);
            total->groups.fetch_sub(1); query->groups.fetch_sub(1);
        }
    };
    std::shared_ptr<Counter> total_, query_=std::make_shared<Counter>();
    uint64_t total_limit_, query_limit_;
    static bool take(std::atomic<uint64_t> &used, uint64_t amount, uint64_t limit) {
        auto value=used.load();
        // Contention is an optimization miss, never a spin/wait for capacity.
        for (unsigned i=0;i<4 && amount<=limit && value<=limit-amount;++i)
            if (used.compare_exchange_weak(value,value+amount)) return true;
        return false;
    }
    static uint64_t limit(const char *name,uint64_t fallback) {
        const auto *text=lemo::get_environment(name); if (!text) return fallback;
        uint64_t value=0;const auto end=text+std::char_traits<char>::length(text);
        const auto parsed=std::from_chars(text,end,value);
        if(parsed.ec!=std::errc{} || parsed.ptr!=end || value>(1ULL<<34))
            throw std::invalid_argument("invalid Master Broadcast description budget");
        return value;
    }
public:
    BroadcastDescriptionBudget() {
        static const auto process=std::make_shared<Counter>();total_=process;
        total_limit_=limit("LEMO_MASTER_BROADCAST_DESCRIPTION_BYTES",64ULL<<20);
        query_limit_=limit("LEMO_MASTER_BROADCAST_DESCRIPTION_PER_QUERY_BYTES",32ULL<<20);
    }
    std::shared_ptr<void> acquire(uint64_t bytes) {
        if(!bytes || !take(total_->groups,1,1024)) return {};
        if(!take(query_->groups,1,256)) {total_->groups.fetch_sub(1);return {};}
        if(!take(total_->bytes,bytes,total_limit_)) {
            total_->groups.fetch_sub(1);query_->groups.fetch_sub(1);return {};
        }
        if(!take(query_->bytes,bytes,query_limit_)) {
            total_->bytes.fetch_sub(bytes);total_->groups.fetch_sub(1);query_->groups.fetch_sub(1);return {};
        }
        try { return std::make_shared<Credit>(total_,query_,bytes); }
        catch (...) {
            total_->bytes.fetch_sub(bytes);query_->bytes.fetch_sub(bytes);
            total_->groups.fetch_sub(1);query_->groups.fetch_sub(1);throw;
        }
    }
};

// One instance per request factory; shares its exact immutable selected-input map.
// Reading holds retain that map and Shuffle Views, never these mutable entries.
// All mutation occurs in the existing serial materialize call. Async preparation
// only receives the published const descriptor; no loading waiters or new locks.
class StageBroadcastDescriptions {
public:
    struct Entry {
        std::shared_ptr<void> credit;
        uint64_t charge=0;
        bool attempted=false;
        std::shared_ptr<const SharedBroadcastDescription> description;
    };
private:
    std::shared_ptr<BroadcastDescriptionBudget> budget_;
    const std::shared_ptr<const OutputTracker::InputSnapshot> selected_;
    std::map<std::vector<uint64_t>,Entry> entries_;
public:
    StageBroadcastDescriptions(std::shared_ptr<BroadcastDescriptionBudget> budget,
        std::shared_ptr<const OutputTracker::InputSnapshot> selected)
        :budget_(std::move(budget)),selected_(std::move(selected)) {
        if (!selected_) throw std::invalid_argument("missing selected input snapshot");
    }
    const OutputTracker::InputSnapshot &inputs() const {return *selected_;}
    Entry *prepare(const PlanTask &task,const TaskSpec &spec) {
        // Bound both grouping and first-publication work inside the control turn.
        constexpr size_t work_limit=4096;
        if(task.inputs.size()+task.input_ports.size()>work_limit) return nullptr;
        std::vector<uint64_t> key{task.native_variant,task.inputs.size(),task.input_ports.size()};
        std::set<uint32_t> covered;
        size_t work=task.inputs.size()+task.input_ports.size();
        for(const auto &port:task.input_ports) {
            if(port.kind==PartitionReadKind::PartitionPairs || port.inputs.size()>work_limit ||
                work>work_limit-port.inputs.size()) return nullptr;
            work+=port.inputs.size();
            key.insert(key.end(),{port.port,static_cast<uint64_t>(port.kind),port.exchange,
                port.read_group.has_value(),port.read_group.value_or(0),port.inputs.size()});
            for(auto index:port.inputs) {
                key.push_back(index);
                if(port.kind==PartitionReadKind::Broadcast) covered.insert(index);
            }
        }
        if(covered.empty()) return nullptr;
        uint64_t estimate=4096;
        for(auto index:covered) {
            const auto &input=task.inputs.at(index);
            // The original path remains legal for uncommon ranged/source bindings.
            if(!input.uri.empty() || input.range) return nullptr;
            key.insert(key.end(),{index,input.empty,input.producer.has_value()});
            if(!input.producer) { if(!input.empty) return nullptr;continue; }
            const auto &ref=*input.producer;
            key.insert(key.end(),{ref.stage_id,ref.task_id,ref.port,ref.partition});
        }
        const auto found=entries_.find(key);
        if(found!=entries_.end()) return &found->second;
        if(entries_.size()>=256) return nullptr;
        for(auto index:covered) {
            const auto &input=task.inputs.at(index);if(!input.producer)continue;
            const auto &ref=*input.producer;
            const auto &value=*selected_->at({ref.stage_id,ref.task_id});
            if (value.is_compact_empty(ref.port, ref.partition)) {
                const auto key = remote_task_key(value.local.identity) + output_suffix(ref.port, ref.partition);
                estimate += 1024 + value.local.identity.query_id.size() + value.worker.incarnation.size() +
                    value.worker.endpoint.host.size() + key.size() + 64; // Same charge as the full empty proof.
                continue;
            }
            const auto offset=value.output_index(ref.port,ref.partition);
            const auto &file=value.sources.at(offset);
            estimate+=1024+value.local.identity.query_id.size()+value.worker.incarnation.size()+
                file.owner.host.size()+file.fallback.host.size()+file.key.size()+file.fallback_key.size()+value.sha256.at(offset).size();
        }
        const auto *fragment=task_native_fragment(spec);
        if(!fragment) return nullptr;
        const auto type_size=[&](const auto &self,const StorageType &type)->bool {
            if(++work>work_limit) return false;
            estimate+=128;
            for(const auto &name:type.child_names) {if(++work>work_limit)return false;estimate+=name.size()+32;}
            for(const auto &child:type.children) if(!self(self,child)) return false;
            return true;
        };
        for(const auto &port:task.input_ports) if(port.kind==PartitionReadKind::Broadcast) {
            const auto source=std::find_if(fragment->sources.begin(),fragment->sources.end(),
                [&](const auto &value){return value.port==port.port;});
            if(source==fragment->sources.end()) throw std::runtime_error("broadcast input schema missing");
            for(const auto &field:source->schema) {
                estimate+=128+field.name.size();if(!type_size(type_size,field.type))return nullptr;
            }
            // Duplicate occurrences in different ports remain distinct proofs.
            estimate+=port.inputs.size()*512;
        }
        // Conservative retained native + protobuf allocation charge, not RSS.
        if(estimate>(1ULL<<26)) return nullptr;
        const auto charge=estimate*128+65536+key.size()*sizeof(uint64_t);
        auto credit=budget_->acquire(charge);if(!credit)return nullptr;
        return &entries_.emplace(std::move(key),Entry{std::move(credit),charge,false,{}}).first->second;
    }
    void publish(Entry &entry,RemoteTask &request) {
        entry.attempted=true;
        auto description=make_shared_broadcast_description(request,entry.credit);
        if(description && description->bytes()<=entry.charge) {
            entry.description=std::move(description);request.broadcast_description=entry.description;
        }
        // Oversize is a sticky bypass for this group; the full request survives.
    }
};
} // namespace lemo::master_detail
