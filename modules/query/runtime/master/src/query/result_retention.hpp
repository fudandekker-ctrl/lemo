#pragma once
#include "lemo/common/cancellation.hpp"
#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace lemo::master_detail {
// Per request for initial retention and cursor reads. Renewal and close use lifecycle deadlines.
inline constexpr int remote_result_rpc_timeout_ms = 60000;

// Ephemeral query-owned request window. Only run() changes admission/state;
// completion/cancellation callbacks signal independent shared wait state.
class ResultRetentionBatch {
public:
    using Clock = std::chrono::steady_clock;
    using Launch = std::function<std::future<std::string>(size_t,bool,const CancellationContext &,std::function<void()>)>;
    struct Failure {size_t index;std::exception_ptr error;};
    ResultRetentionBatch(std::vector<std::string> owners,size_t window,Clock::duration renew_interval)
        :window_(window),renew_interval_(renew_interval),jobs_(owners.size()) {
        if(!window || window>4 || renew_interval<=Clock::duration::zero())throw std::invalid_argument("invalid result retention window/renewal");
        std::map<std::string,size_t> positions;
        for(size_t i=0;i<owners.size();++i) {
            auto found=positions.emplace(owners[i],owners_.size());
            if(found.second)owners_.emplace_back();
            auto &job=jobs_[i];job.owner=found.first->second;job.queued=true;
            owners_[job.owner].pending.push_back(i);
        }
        for(size_t i=0;i<owners_.size();++i)ready_owner(i);
    }
    std::optional<Failure> run(const CancellationContext &cancelled,const std::function<void(size_t)> &attempted,
        const Launch &launch) {
        auto signal=std::make_shared<Signal>();
        const auto notify=[signal] {signal->notify();};
        CancellationSource stop;
        const auto check=cancelled.with(stop.token());
        auto subscription=check.subscribe(notify);
        std::vector<Active> active;active.reserve(window_);
        struct Drain {
            CancellationSource &stop;std::vector<Active> &active;
            ~Drain() {
                stop.cancel();
                for(auto &call:active)if(call.reply.valid())try {call.reply.get();}catch(...) {}
            }
        } drain{stop,active};
        size_t current=0,held=0,renewed=0;
        bool finalizing=false;
        std::set<std::pair<Clock::time_point,size_t>> due;
        const auto enqueue=[&](size_t index) {
            auto &job=jobs_[index];
            if(job.active || job.queued)return;
            due.erase({job.renew_at,index});job.queued=true;
            owners_[job.owner].pending.push_front(index);ready_owner(job.owner);
        };
        try {
            for(;;) {
                const auto generation=signal->version();check();
                for(size_t i=0;i<active.size();) {
                    auto &call=active[i];
                    if(call.reply.wait_for(std::chrono::seconds(0))!=std::future_status::ready){++i;continue;}
                    current=call.index;
                    call.reply.get(); // Preserve the original failing request and exception.
                    auto &job=jobs_[current];job.active=false;
                    owners_[job.owner].active=false;
                    if(!job.held){job.held=true;++held;}
                    if(call.final_renewal && !job.final_renewed){job.final_renewed=true;++renewed;}
                    job.renew_at=call.started+renew_interval_;
                    due.emplace(job.renew_at,current);
                    active.erase(active.begin()+i);ready_owner(job.owner);
                    if(finalizing && !job.final_renewed)enqueue(current);
                }
                if(held==jobs_.size() && !finalizing) {
                    finalizing=true;
                    for(size_t i=0;i<jobs_.size();++i)enqueue(i);
                }
                const auto now=Clock::now();
                while(!due.empty() && due.begin()->first<=now) {
                    const auto index=due.begin()->second;due.erase(due.begin());enqueue(index);
                }
                if(finalizing && renewed==jobs_.size() && active.empty() && ready_.empty())return {};
                while(active.size()<window_ && !ready_.empty()) {
                    const auto owner=ready_.front();ready_.pop_front();owners_[owner].ready=false;
                    auto &pending=owners_[owner].pending;
                    current=pending.front();pending.pop_front();
                    auto &job=jobs_[current];job.queued=false;
                    check();
                    if(!job.held)attempted(current); // Ledger first, including unknown replies.
                    active.push_back({current,finalizing && job.held,Clock::now(),{}});
                    job.active=true;owners_[owner].active=true;
                    active.back().reply=launch(current,job.held,check,notify);
                    if(!active.back().reply.valid())throw std::logic_error("result retention returned no reply");
                }
                // Only completed callbacks, cancellation or an actual key renewal
                // deadline wake this coordinator; no periodic readiness checks.
                const auto until=due.empty()?Clock::time_point::max():due.begin()->first;
                std::unique_lock<std::mutex> lock(signal->mutex);
                signal->changed.wait_until(lock,until,[&] {return signal->generation!=generation;});
            }
        } catch(...) {return Failure{current,std::current_exception()};}
    }
private:
    struct Signal {
        std::mutex mutex;std::condition_variable changed;uint64_t generation=0;
        void notify() {{std::lock_guard<std::mutex> lock(mutex);++generation;}changed.notify_all();}
        uint64_t version() {std::lock_guard<std::mutex> lock(mutex);return generation;}
    };
    struct Job {
        size_t owner=0;bool queued=false,active=false,held=false,final_renewed=false;
        Clock::time_point renew_at{};
    };
    struct Owner {std::deque<size_t> pending;bool active=false,ready=false;};
    struct Active {
        size_t index;bool final_renewal;Clock::time_point started;std::future<std::string> reply;
    };
    void ready_owner(size_t owner) {
        auto &value=owners_[owner];
        if(value.active || value.ready || value.pending.empty())return;
        ready_.push_back(owner);value.ready=true;
    }
    size_t window_;Clock::duration renew_interval_;
    std::vector<Job> jobs_;std::vector<Owner> owners_;std::deque<size_t> ready_;
};
} // namespace lemo::master_detail
