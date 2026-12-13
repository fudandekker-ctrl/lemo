#pragma once
#include <functional>
#include <stdexcept>
#include <utility>
#include <thread>
// Narrow timer collaborator: production DownloadTimeout owns all state transitions.
constexpr int GPR_CLOCK_MONOTONIC = 0, GPR_TIMESPAN = 1;
struct gpr_timespec {};
inline gpr_timespec gpr_now(int) { return {}; }
inline gpr_timespec gpr_time_from_nanos(long long, int) { return {}; }
inline gpr_timespec gpr_time_add(gpr_timespec, gpr_timespec) { return {}; }
namespace grpc {
class Alarm {
public:
    inline static Alarm *current = nullptr;
    inline static bool fail_next = false;
    unsigned sets = 0, cancels = 0;
    std::function<void(bool)> callback;
    Alarm() { current = this; }
    ~Alarm() { join(); current = nullptr; }
    template<class Callback> void Set(gpr_timespec, Callback action) {
        if (std::exchange(fail_next, false)) throw std::runtime_error("timer allocation failure");
        ++sets; callback = std::move(action);
    }
    void fire(bool ok) { auto action = std::move(callback); action(ok); }
    // Cancel is asynchronous, as required by the real gRPC contract.
    void Cancel() { ++cancels; worker = std::thread([this] { fire(false); }); }
    std::thread worker;
    void join() { if (worker.joinable()) worker.join(); }
};
}
