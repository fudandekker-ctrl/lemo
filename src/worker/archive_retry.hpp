#pragma once
#include "cspark/common/cancellation.hpp"
#include "cspark/transport/endpoint.hpp"
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <random>

namespace cspark::worker_detail {
// Archive requests only. No server work queue or Task/Registry resource owner.
class ArchiveRetryRegistry {
    using Clock=std::chrono::steady_clock;
    struct State {
        std::mutex mutex;std::condition_variable changed;
        size_t callers=0;bool busy=false,probe=false;
        unsigned failures=0;uint64_t generation=0;
        Clock::time_point retry_at{};
    };
    std::mutex mutex_;
    std::map<std::pair<std::string,std::string>,std::shared_ptr<State>> entries_;
public:
    static constexpr unsigned attempts=12;
    static std::chrono::milliseconds delay(unsigned failures,uint64_t sample) {
        const uint64_t bound=std::min<uint64_t>(250,20ULL<<std::min(failures,4u));
        return std::chrono::milliseconds(bound/2+sample%(bound-bound/2+1));
    }
    class Lease {
        std::shared_ptr<State> state_;
    public:
        class Turn {
            std::shared_ptr<State> state_;
            bool probe_,finished_=false;uint64_t generation_;
        public:
            Turn(std::shared_ptr<State> state,bool probe,uint64_t generation)
                :state_(std::move(state)),probe_(probe),generation_(generation) {}
            Turn(const Turn &)=delete;Turn &operator=(const Turn &)=delete;
            ~Turn(){if(!finished_)finish(false,false,0);}
            void success(){finish(true,false,0);}
            void busy() {
                thread_local std::mt19937_64 random(std::random_device{}());
                finish(false,true,random());
            }
        private:
            void finish(bool success,bool busy,uint64_t sample) {
                {
                    std::lock_guard<std::mutex> lock(state_->mutex);
                    if(probe_)state_->probe=false;
                    if(busy) {
                        state_->busy=true;++state_->generation;
                        state_->retry_at=Clock::now()+delay(state_->failures,sample);
                        state_->failures=std::min(state_->failures+1,4u);
                    }else if(success && generation_==state_->generation) {
                        state_->busy=false;state_->failures=0;
                    }else if(probe_ && state_->busy) {
                        state_->retry_at=std::max(state_->retry_at,Clock::now()+delay(state_->failures,0));
                    }
                    finished_=true;
                }
                state_->changed.notify_all();
            }
        };
        explicit Lease(std::shared_ptr<State> state):state_(std::move(state)) {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if(state_->callers>=128)throw WorkerBusy("local archive caller budget full before send");
            ++state_->callers;
        }
        Lease(const Lease &)=delete;Lease &operator=(const Lease &)=delete;
        ~Lease(){std::lock_guard<std::mutex> lock(state_->mutex);--state_->callers;}
        Turn enter(Clock::time_point until,const CancellationContext &cancelled) {
            std::atomic<bool> interrupted{false};
            auto subscription=cancelled.subscribe([&] {
                {std::lock_guard<std::mutex> guard(state_->mutex);interrupted.store(true);}
                state_->changed.notify_all();
            });
            std::unique_lock<std::mutex> lock(state_->mutex);
            for(;;) {
                lock.unlock();cancelled();lock.lock();
                const auto now=Clock::now();
                if(now>=until)throw WorkerBusy("result archive admission deadline expired");
                if(!state_->busy)return Turn(state_,false,state_->generation);
                if(!state_->probe && now>=state_->retry_at) {
                    state_->probe=true;return Turn(state_,true,state_->generation);
                }
                const auto due=state_->probe?until:std::min(until,state_->retry_at);
                const auto generation=state_->generation;const bool probe=state_->probe;
                state_->changed.wait_until(lock,due,[&] {return interrupted.load() || !state_->busy ||
                    state_->generation!=generation || state_->probe!=probe ||
                    (!state_->probe && Clock::now()>=state_->retry_at);});
            }
        }
    };
    Lease acquire(const Endpoint &endpoint,const std::string &incarnation) {
        const auto key=std::make_pair(endpoint.str(),incarnation);
        std::shared_ptr<State> state;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto found=entries_.find(key);
            if(found!=entries_.end())state=found->second;
            else {
                const auto now=Clock::now();
                for(auto it=entries_.begin();it!=entries_.end();) {
                    if(it->second.use_count()==1) {
                        std::unique_lock<std::mutex> guard(it->second->mutex,std::try_to_lock);
                        if(guard && !it->second->probe && now>=it->second->retry_at) {
                            // Unlock before destroying the State/mutex.
                            guard.unlock();it=entries_.erase(it);continue;
                        }
                    }
                    ++it;
                }
                if(entries_.size()>=1024)throw WorkerBusy("local archive peer budget full before send");
                state=std::make_shared<State>();entries_.emplace(key,state);
            }
        }
        return Lease(std::move(state));
    }
};
} // namespace cspark::worker_detail
