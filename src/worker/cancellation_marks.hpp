#pragma once
#include <chrono>
#include <map>
#include <string>

namespace cspark::worker_detail {
// Caller serializes access. Like Spark Executor.killMarks, these are temporary
// cancellation-race records, not a history of completed execution identities.
class CancellationMarks {
public:
    using Clock = std::chrono::steady_clock;
    // cspark may retry a Task submission twice, with RPCs up to 60 seconds.
    static constexpr auto retention = std::chrono::seconds(120);
    void remember(const std::string &key, Clock::time_point now = Clock::now()) {
        marks_[key] = now + retention;
    }
    bool contains(const std::string &key, Clock::time_point now = Clock::now()) const {
        const auto found=marks_.find(key);
        return found!=marks_.end() && now<found->second;
    }
    void forget(const std::string &key) { marks_.erase(key); }
    void reap(Clock::time_point now = Clock::now()) {
        for(auto it=marks_.begin();it!=marks_.end();)
            if(now>=it->second)it=marks_.erase(it);else ++it;
    }
private:
    std::map<std::string,Clock::time_point> marks_;
};
} // namespace cspark::worker_detail
