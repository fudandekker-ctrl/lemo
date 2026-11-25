#include "lemo/common/environment.hpp"
#pragma once
#include "lemo/protocol/task.hpp"
#include <map>
#include <mutex>
#include <cstdlib>
#include <charconv>
#include <tuple>
#include <vector>

namespace lemo::worker_detail {
// Metadata only. Entries never own Attempt state, artifacts or mutable engine plans.
template<class Value> class TaskMetadataCache {
public:
    using Key=std::tuple<std::string,std::string,std::string,std::string,uint32_t>;
private:
    struct Record;
    struct Entry {uint64_t generation;std::shared_ptr<Record> record;};
    struct State {
        std::mutex mutex;
        std::map<Key,Entry> entries;
        std::map<std::string,uint64_t> queries;
        uint64_t used=0,next=0;size_t loading=0;
    };
    struct Charge {
        std::shared_ptr<State> state;std::string query;uint64_t bytes=0;
        ~Charge(){if(bytes){std::lock_guard<std::mutex> lock(state->mutex);state->used-=bytes;
            auto it=state->queries.find(query);if(!(it->second-=bytes))state->queries.erase(it);}}
    };
    struct Record {std::shared_ptr<Charge> charge;std::shared_ptr<const Value> base;};
    std::shared_ptr<State> state_=std::make_shared<State>();
    static uint64_t limit(const char *name,uint64_t fallback) {
        const auto text=lemo::get_environment(name);if(!text)return fallback;
        uint64_t value=0;auto end=text+std::char_traits<char>::length(text);auto parsed=std::from_chars(text,end,value);
        if(parsed.ec!=std::errc{} || parsed.ptr!=end || value>(1ULL<<34))throw std::invalid_argument("invalid definition cache limit");
        return value;
    }
    const uint64_t total_,query_;
public:
    bool enabled() const {return total_ && query_;}
    explicit TaskMetadataCache(const char *total="LEMO_WORKER_DEFINITION_CACHE_BYTES",const char *query="LEMO_WORKER_DEFINITION_CACHE_PER_QUERY_BYTES")
        :total_(limit(total,64ULL<<20)),query_(limit(query,32ULL<<20)) {}
    ~TaskMetadataCache() {
        // Break Entry -> Record -> Charge -> State ownership before dropping
        // the cache owner. Live Task aliases can still retain their own charge.
        std::map<Key,Entry> retired;
        {std::lock_guard<std::mutex> lock(state_->mutex);retired.swap(state_->entries);}
    }
    struct Lease {
        std::shared_ptr<const Value> base;
        std::shared_ptr<void> hold;
        explicit operator bool() const {return bool(base);}
    };
    struct Loading {
        std::shared_ptr<State> state;Key key;uint64_t generation=0;
        std::shared_ptr<Charge> charge;
        ~Loading(){if(generation){std::lock_guard<std::mutex> lock(state->mutex);auto it=state->entries.find(key);
            if(it!=state->entries.end() && it->second.generation==generation && !it->second.record)state->entries.erase(it);
            --state->loading;}}
        Lease publish(std::shared_ptr<const Value> base) {
            auto record=std::make_shared<Record>();record->charge=charge;record->base=std::move(base);
            std::lock_guard<std::mutex> lock(state->mutex);auto it=state->entries.find(key);
            if(it==state->entries.end() || it->second.generation!=generation)return {};
            it->second.record=record;--state->loading;generation=0;
            return {std::shared_ptr<const Value>(record,record->base.get()),record};
        }
    };
    Lease find(const Key &key) {
        std::lock_guard<std::mutex> lock(state_->mutex);auto it=state_->entries.find(key);
        if(it==state_->entries.end() || !it->second.record)return {};
        return {std::shared_ptr<const Value>(it->second.record,it->second.record->base.get()),it->second.record};
    }
    std::unique_ptr<Loading> begin(const Key &key,uint64_t bytes) {
        auto load=std::make_unique<Loading>();load->state=state_;load->key=key;
        load->charge=std::make_shared<Charge>();load->charge->state=state_;load->charge->query=std::get<2>(key);
        std::vector<std::shared_ptr<Record>> retired;
        std::lock_guard<std::mutex> lock(state_->mutex);
        if(state_->entries.count(key) || !bytes || bytes>query_ || bytes>total_ || state_->loading>=4)return {};
        for(auto it=state_->entries.begin();it!=state_->entries.end() &&
            (state_->used>total_-bytes || (state_->queries.count(std::get<2>(key)) ? state_->queries.at(std::get<2>(key)) : 0)>query_-bytes || state_->entries.size()>=256);) {
            if(it->second.record && it->second.record.use_count()==1) {
                // Account destruction must happen after unlocking; this pass only
                // removes idle indexes. A subsequent admission can use the credit.
                retired.push_back(std::move(it->second.record));it=state_->entries.erase(it);
            } else ++it;
        }
        if(state_->used>total_-bytes || (state_->queries.count(std::get<2>(key)) ? state_->queries.at(std::get<2>(key)) : 0)>query_-bytes || state_->entries.size()>=256)return {};
        const auto generation=++state_->next;
        state_->entries.emplace(key,Entry{generation,{}});++state_->loading;
        state_->used+=bytes;state_->queries[std::get<2>(key)]+=bytes;
        load->charge->bytes=bytes;load->generation=generation;return load;
    }
    // Called after the Worker has fenced new bindings. Existing leases retain
    // their charge until execution/decoding relinquishes the immutable object.
    void clear(const std::string &registration,const std::string &query={}) {
        std::vector<std::shared_ptr<Record>> retired;
        {std::lock_guard<std::mutex> lock(state_->mutex);
            for(auto it=state_->entries.begin();it!=state_->entries.end();) {
                if((query.empty() && std::get<0>(it->first)!=registration) || (!query.empty() && std::get<2>(it->first)==query)) {
                    retired.push_back(std::move(it->second.record));it=state_->entries.erase(it);
                }else ++it;
            }
        }
    }
};
using TaskDefinitionCache=TaskMetadataCache<TaskComputationBase>;
}
