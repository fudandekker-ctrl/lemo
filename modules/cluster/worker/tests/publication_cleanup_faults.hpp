#pragma once
#include "execution_fixture.hpp"
#include "../src/artifact_lifecycle.hpp"
#include <condition_variable>

// Only the test Worker translation units intercept these boundaries. Production
// libraries have no fault flag, callback, or alternate cleanup implementation.
namespace lemo::worker_detail::publication_test {
struct Gate {
    std::mutex mutex;
    std::condition_variable changed;
    bool enabled=false, entered=false, released=false, timed_out=false;
    void pause() {
        std::unique_lock<std::mutex> lock(mutex);
        if(!enabled || entered)return;
        entered=true;changed.notify_all();
        if(!changed.wait_for(lock,std::chrono::seconds(10),[&]{return released;}))timed_out=true;
    }
    void wait() {
        std::unique_lock<std::mutex> lock(mutex);
        if(!changed.wait_for(lock,std::chrono::seconds(5),[&]{return entered;}))
            throw std::runtime_error("fault boundary was not reached");
    }
    void release() {
        std::lock_guard<std::mutex> lock(mutex);released=true;changed.notify_all();
    }
};
struct Faults {
    std::string key;
    Gate candidate, inputs, maintenance, reserved;
    std::string peer_key, retry_key;
    std::atomic<uint64_t> held_memory{0}, peer_memory{0}, peer_staging{0}, retry_staging{0};
    std::function<uint64_t()> current_memory;
    std::atomic<bool> initial_input_removal{true}, fail_inputs{false}, fail_removal{false};
    std::atomic<unsigned> removals{0}, finishes{0}, successful_finishes{0};
    unsigned fail_finish=0;
    std::weak_ptr<void> staging; // Captured before input cleanup, read after the gate.
    std::atomic<uint64_t> staging_bytes{0};
    bool matches(const std::filesystem::path &path) const {
        return path.string().find(key)!=std::string::npos;
    }
};
extern Faults *faults;
struct FaultScope {
    Faults value;
    FaultScope();
    ~FaultScope();
};
struct ReleaseGate {
    Faults &value;
    ~ReleaseGate(){value.candidate.release();value.inputs.release();value.maintenance.release();value.reserved.release();}
};
ResultManifest read_manifest(const std::filesystem::path &);
std::error_code remove_files(const std::filesystem::path &);
void writer_finish();
}
