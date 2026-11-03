#include "cspark/worker/shuffle_io.hpp"
#include "cspark/common/cancellation.hpp"
#include "../../src/worker/staging_cleanup.hpp"
#include "../../src/worker/cancellation_marks.hpp"
#include "../../src/common/runtime_sessions.hpp"
#include <atomic>
#include <filesystem>
#include <future>
#include <iostream>
#include <unistd.h>

namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
}
int main() {
    using namespace cspark;
    const auto directory=std::filesystem::temp_directory_path()/("cspark-input-budget-"+std::to_string(getpid()));
    try {
        std::filesystem::create_directories(directory);
        ShuffleReadBudget budget(100, 1);
        {
            namespace fs=std::filesystem;
            const auto base=directory/"sessions";
            const std::string current="session-"+std::string(32,'a'),old="session-"+std::string(32,'b');
            fs::create_directories(base/current/"tasks");fs::create_directories(base/old/"spill");
            fs::create_directories(base/"logs");fs::create_directories(base/"session-custom");
            const auto outside=directory/"external";fs::create_directories(outside);
            fs::create_directory_symlink(outside,base/("session-"+std::string(32,'c')));
            reap_runtime_sessions(base,current);
            require(!fs::exists(base/old) && fs::exists(base/current) && fs::exists(base/"logs") &&
                fs::exists(base/"session-custom") && fs::exists(outside),"session cleanup crossed its ownership boundary");
        }

    {
        worker_detail::CancellationMarks marks;
        using Clock=worker_detail::CancellationMarks::Clock;
        const auto start=Clock::time_point{};
        const auto lifetime=worker_detail::CancellationMarks::retention;
        marks.remember("cancel-before-launch",start);
        require(marks.contains("cancel-before-launch",start+lifetime/2),"early cancellation mark disappeared");
        require(!marks.contains("another-attempt",start),"cancellation crossed Attempt identity");
        marks.remember("cancel-before-launch",start+lifetime/2);
        marks.reap(start+lifetime);
        require(marks.contains("cancel-before-launch",start+lifetime),"repeated cancellation did not refresh retention");
        marks.reap(start+lifetime*2);
        require(!marks.contains("cancel-before-launch",start+lifetime*2),"cancellation history did not expire");
        marks.remember("consumed",start);
        marks.forget("consumed");
        require(!marks.contains("consumed",start),"admitted cancellation retained its pending mark");
    }

    {
        std::mutex state,serial;
        std::promise<void> entered,finish;auto released=finish.get_future().share();
        auto cleanup=std::async(std::launch::async,[&] {
            std::unique_lock<std::mutex> lock(state);
            worker_detail::CleanupClaim claim(lock,serial);
            if(!claim)return false;
            const bool result=claim.run([&]{entered.set_value();released.wait();return true;});
            return result && lock.owns_lock();
        });
        entered.get_future().wait();
        bool responsive=false,exclusive=false;
        {
            std::unique_lock<std::mutex> lock(state,std::try_to_lock);
            responsive=lock.owns_lock();
            if(responsive){worker_detail::CleanupClaim competing(lock,serial);exclusive=!competing;}
        }
        finish.set_value();const bool restored=cleanup.get();
        require(responsive && exclusive && restored,"blocking cleanup held Worker state or allowed duplicate deletion");
        std::unique_lock<std::mutex> lock(state);worker_detail::CleanupClaim claim(lock,serial);
        bool failed=false;
        try {claim.run([]()->bool{throw std::runtime_error("delete failure");});}
        catch(const std::runtime_error &){failed=true;}
        require(failed && lock.owns_lock(),"cleanup exception lost Worker state locking");
    }
    {
        ShuffleReadBudget owners(100, 4, 1);
        const Endpoint a{"127.0.0.1",2}; const Endpoint b{"127.0.0.1",1};
        auto first = owners.reserve_read(a,[]{});
        std::atomic<bool> stop{false}; std::atomic<unsigned> checks{0}; std::promise<void> waiting;
        auto ready = waiting.get_future();
        auto blocked = std::async(std::launch::async,[&] {
            return owners.reserve_read(a,[&] { if (++checks == 2) waiting.set_value(); if (stop.load()) throw Cancelled(); });
        });
        struct StopWaiter {
            std::atomic<bool> &stop; std::shared_ptr<void> &first;
            ~StopWaiter() {stop = true; first.reset();}
        } stop_waiter{stop,first};
        const bool observed = ready.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
        if (!observed) {stop = true; first.reset();}
        require(observed,"same-owner request did not wait");
        // A waiter for A must not consume the otherwise free Worker permits.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto other = owners.reserve_read(b,[&] { if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("owner waiter held global quota"); });
        stop = true;
        bool cancelled = false;try {blocked.get();} catch (const Cancelled &) {cancelled = true;}
        require(cancelled,"owner quota wait ignored cancellation");
        first.reset();
        auto reused = owners.reserve_read(a,[]{});
        require(bool(reused) && bool(other),"owner cancellation/release leaked quota");
    }
    {
        ShuffleReadBudget cleanup_budget(100);
        // This lease models the retained deduplication Entry, not a stack-local
        // permit that would disappear automatically when execution finishes.
        auto retained=cleanup_budget.reserve_staging(100,[]{});
        const auto task=directory/"staging-cleanup-retry";
        // A self-referential symlink forces ELOOP for task/inputs, including
        // under root. Whole-task removal can later remove the link itself.
        std::filesystem::create_symlink(task.filename(),task);
        require(!worker_detail::remove_staged_files(task/"inputs",retained) && bool(retained),
            "failed input cleanup prematurely released staging quota");
        std::atomic<bool> stop{false},signalled{false};std::promise<void> waiting;
        auto ready=waiting.get_future();
        auto successor=std::async(std::launch::async,[&] {
            return cleanup_budget.reserve_staging(100,[&] {
                if(!signalled.exchange(true))waiting.set_value();
                if(stop.load())throw Cancelled();
            });
        });
        struct CancelWaiter {std::atomic<bool> &stop;~CancelWaiter(){stop.store(true);}} cancel_waiter{stop};
        require(ready.wait_for(std::chrono::seconds(2))==std::future_status::ready &&
            successor.wait_for(std::chrono::milliseconds(50))==std::future_status::timeout,
            "failed cleanup did not retain its occupied staging budget");
        require(worker_detail::remove_staged_files(task,retained) && !retained &&
            !std::filesystem::exists(std::filesystem::symlink_status(task)),
            "whole-task cleanup did not remove files and release the retained lease");
        require(successor.wait_for(std::chrono::seconds(2))==std::future_status::ready,
            "successful cancellation cleanup left the next task waiting for staging quota");
        auto next_lease=successor.get();require(bool(next_lease),"successor did not acquire staging quota");
        require(worker_detail::remove_staged_files(task,retained),"repeated cleanup was not idempotent");
        next_lease.reset();
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto final_lease=cleanup_budget.reserve_staging(100,[&] {
            require(std::chrono::steady_clock::now()<until,"repeated cleanup corrupted staging accounting");
        });
    }
    bool oversized = false;
    try { budget.reserve_staging(101, []{}); } catch (const std::runtime_error &) { oversized = true; }
    require(oversized, "oversized task bypassed staging budget");
    auto staged = budget.reserve_staging(100, []{});
    bool cancelled = false;
    try { budget.reserve_staging(1, []{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "staging admission ignored cancellation");
    staged.reset();
    staged = budget.reserve_staging(100, []{});
    auto reading = budget.reserve_read([]{});
    cancelled = false;
    try { budget.reserve_read([]{throw Cancelled();}); } catch (const Cancelled &) { cancelled = true; }
    require(cancelled, "read admission ignored cancellation");
    reading.reset();
        std::filesystem::remove_all(directory);
        return 0;
    } catch(const std::exception &error) {
        std::cerr<<error.what()<<'\n';std::filesystem::remove_all(directory);return 1;
    }
}
