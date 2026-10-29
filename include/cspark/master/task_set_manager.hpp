#pragma once
#include "cspark/master/scheduling.hpp"
#include <chrono>
#include <future>
#include <memory>
#include <deque>
#include <set>

namespace cspark {
class TaskSchedulerQuery;
struct PreparedTaskResult;
struct PreparedAttempt {
    RemoteTask request;
};
// Spark TaskSetManager subset: one Stage Attempt owns partition attempts.
// FetchFailed makes the manager a zombie; it retires only its own in-flight
// work and can never publish a late result into a replacement Stage Attempt.
class TaskSetManager {
public:
    struct Task {
        uint32_t tries = 0, failures = 0;
        size_t node = 0, history_index = 0;
        bool active = false, submitted = false, cancel_sent = false, prepared = false;
        std::chrono::steady_clock::time_point next_submit, next_status, deadline;
        std::chrono::steady_clock::time_point waiting_since = std::chrono::steady_clock::now();
        std::optional<ResultManifest> selected;
        std::future<PreparedAttempt> preparing;
        std::shared_ptr<const RemoteTask> request_snapshot;
        std::future<int> submitting;
        std::future<RemoteStatus> reading;
        std::future<std::shared_ptr<PreparedTaskResult>> validating;
        std::optional<ResultManifest> candidate;
        std::shared_ptr<PreparedTaskResult> prepared_result;
        std::future<RemoteStatus> retiring;
    };
    TaskSetManager(StageExecutionIdentity execution, std::vector<RemoteTask> requests);
    bool finished() const;
    bool in_flight() const;
    std::vector<ResultManifest> results() const;
private:
    friend class TaskSchedulerQuery;
    void advance(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied);
    void resource_offers(TaskSchedulerQuery &, std::vector<SchedulingCandidate> &, std::vector<uint32_t> &);
    void add_pending(size_t index);
    void retire(TaskSchedulerQuery &scheduler, std::vector<uint32_t> &occupied);
    void fail(TaskFailureKind kind, const std::string &detail, size_t task, std::optional<uint32_t> input = {}, bool terminal = false);
    std::vector<RemoteTask> requests_;
    std::vector<Task> tasks_;
    StageExecutionIdentity execution_;
    std::deque<size_t> pending_;
    std::set<size_t> active_;
    size_t selected_count_ = 0;
    bool zombie_ = false, event_emitted_ = false;
    std::optional<TaskSetEvent> failure_;
    std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
};
} // namespace cspark
