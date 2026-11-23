/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
// Complete event family from scheduler/DAGSchedulerEvent.scala.
#pragma once
#include "cspark/scheduler/result_stage.hpp"
#include "cspark/scheduler/task_info.hpp"
#include "cspark/scheduler/task_set.hpp"
#include "cspark/scheduler/executor_loss_reason.hpp"
#include "cspark/scheduler/job_listener.hpp"
#include "cspark/rdd/local_properties.hpp"
#include <any>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include <exception>
#include <future>
#include <optional>
#include <utility>
namespace cspark {
class JobArtifactSet;
class TaskEndReason;
namespace util { class AccumulatorV2Node; }
}
namespace cspark::scheduler {
class MergeStatus;
class ActiveJob;
class ShuffleMapStage;
// Source Array fields preserve shared mutable array identity; no row codec.
using PartitionIds = std::shared_ptr<std::vector<int32_t>>;
using MetricPeaks = std::shared_ptr<std::vector<int64_t>>;
// The callable is reference-valued in Scala. Copies retain the same callable,
// including mutable closure state, rather than copying std::function targets.
using TaskFunction = std::shared_ptr<const ResultStage::Function>;
using AccumulatorUpdates = std::vector<std::shared_ptr<util::AccumulatorV2Node>>;
using MergeStatuses = std::vector<std::pair<int32_t,std::shared_ptr<MergeStatus>>>;
using CancelledJobsPromise = std::shared_ptr<std::promise<std::vector<std::shared_ptr<ActiveJob>>>>;
class DAGSchedulerEvent {
public:
    using Ptr = std::shared_ptr<const DAGSchedulerEvent>;
    virtual ~DAGSchedulerEvent() = 0;
private:
    DAGSchedulerEvent() = default;
    DAGSchedulerEvent(const DAGSchedulerEvent &) = default;
    friend class JobSubmitted;
    friend class MapStageSubmitted;
    friend class StageCancelled;
    friend class JobCancelled;
    friend class JobGroupCancelled;
    friend class JobTagCancelled;
    friend class AllJobsCancelled;
    friend class BeginEvent;
    friend class GettingResultEvent;
    friend class CompletionEvent;
    friend class ExecutorAdded;
    friend class ExecutorLost;
    friend class WorkerRemoved;
    friend class StageFailed;
    friend class TaskSetFailed;
    friend class ResubmitFailedStages;
    friend class SpeculativeTaskSubmitted;
    friend class UnschedulableTaskSetAdded;
    friend class UnschedulableTaskSetRemoved;
    friend class RegisterMergeStatuses;
    friend class ShuffleMergeFinalized;
    friend class ShufflePushCompleted;
};
inline DAGSchedulerEvent::~DAGSchedulerEvent() = default;
class JobSubmitted : public DAGSchedulerEvent {
public:
    JobSubmitted(
        int32_t job_id,
        std::shared_ptr<rdd::RDDNode> final_rdd,
        TaskFunction func,
        PartitionIds partitions,
        util::CallSite call_site,
        std::shared_ptr<JobListener> listener,
        std::shared_ptr<JobArtifactSet> artifact_set,
        std::shared_ptr<LocalProperties> properties = {})
        : job_id(std::move(job_id)),
          final_rdd(std::move(final_rdd)),
          func(std::move(func)),
          partitions(std::move(partitions)),
          call_site(std::move(call_site)),
          listener(std::move(listener)),
          artifact_set(std::move(artifact_set)),
          properties(std::move(properties)) {}
    const int32_t job_id;
    const std::shared_ptr<rdd::RDDNode> final_rdd;
    const TaskFunction func;
    const PartitionIds partitions;
    const util::CallSite call_site;
    const std::shared_ptr<JobListener> listener;
    const std::shared_ptr<JobArtifactSet> artifact_set;
    const std::shared_ptr<LocalProperties> properties;
};
class MapStageSubmitted : public DAGSchedulerEvent {
public:
    MapStageSubmitted(
        int32_t job_id,
        std::shared_ptr<rdd::ShuffleDependencyNode> dependency,
        util::CallSite call_site,
        std::shared_ptr<JobListener> listener,
        std::shared_ptr<JobArtifactSet> artifact_set,
        std::shared_ptr<LocalProperties> properties = {})
        : job_id(std::move(job_id)),
          dependency(std::move(dependency)),
          call_site(std::move(call_site)),
          listener(std::move(listener)),
          artifact_set(std::move(artifact_set)),
          properties(std::move(properties)) {}
    const int32_t job_id;
    const std::shared_ptr<rdd::ShuffleDependencyNode> dependency;
    const util::CallSite call_site;
    const std::shared_ptr<JobListener> listener;
    const std::shared_ptr<JobArtifactSet> artifact_set;
    const std::shared_ptr<LocalProperties> properties;
};
class StageCancelled : public DAGSchedulerEvent {
public:
    StageCancelled(int32_t stage_id, std::optional<std::string> reason)
        : stage_id(std::move(stage_id)), reason(std::move(reason)) {}
    const int32_t stage_id;
    const std::optional<std::string> reason;
};
class JobCancelled : public DAGSchedulerEvent {
public:
    JobCancelled(int32_t job_id, std::optional<std::string> reason)
        : job_id(std::move(job_id)), reason(std::move(reason)) {}
    const int32_t job_id;
    const std::optional<std::string> reason;
};
class JobGroupCancelled : public DAGSchedulerEvent {
public:
    JobGroupCancelled(std::string group_id, bool cancel_future_jobs, std::optional<std::string> reason)
        : group_id(std::move(group_id)), cancel_future_jobs(std::move(cancel_future_jobs)), reason(std::move(reason)) {}
    JobGroupCancelled(std::string group_id, std::optional<std::string> reason)
        : JobGroupCancelled(std::move(group_id),false,std::move(reason)) {}
    const std::string group_id;
    const bool cancel_future_jobs;
    const std::optional<std::string> reason;
};
class JobTagCancelled : public DAGSchedulerEvent {
public:
    JobTagCancelled(
        std::string tag_name,
        std::optional<std::string> reason,
        std::optional<CancelledJobsPromise> cancelled_jobs)
        : tag_name(std::move(tag_name)), reason(std::move(reason)), cancelled_jobs(std::move(cancelled_jobs)) {}
    const std::string tag_name;
    const std::optional<std::string> reason;
    const std::optional<CancelledJobsPromise> cancelled_jobs;
};
class AllJobsCancelled final : public DAGSchedulerEvent {
public:
    static const std::shared_ptr<const AllJobsCancelled> &instance() {
        static const auto value=std::shared_ptr<const AllJobsCancelled>(new AllJobsCancelled);
        return value;
    }
private:
    AllJobsCancelled() = default;
    AllJobsCancelled(const AllJobsCancelled &) = delete;
};
class BeginEvent : public DAGSchedulerEvent {
public:
    BeginEvent(std::shared_ptr<Task> task, std::shared_ptr<TaskInfo> task_info)
        : task(std::move(task)), task_info(std::move(task_info)) {}
    const std::shared_ptr<Task> task;
    const std::shared_ptr<TaskInfo> task_info;
};
class GettingResultEvent : public DAGSchedulerEvent {
public:
    GettingResultEvent(std::shared_ptr<TaskInfo> task_info)
        : task_info(std::move(task_info)) {}
    const std::shared_ptr<TaskInfo> task_info;
};
class CompletionEvent : public DAGSchedulerEvent {
public:
    CompletionEvent(
        std::shared_ptr<Task> task,
        std::shared_ptr<TaskEndReason> reason,
        std::any result,
        AccumulatorUpdates accum_updates,
        MetricPeaks metric_peaks,
        std::shared_ptr<TaskInfo> task_info)
        : task(std::move(task)),
          reason(std::move(reason)),
          result(std::move(result)),
          accum_updates(std::move(accum_updates)),
          metric_peaks(std::move(metric_peaks)),
          task_info(std::move(task_info)) {}
    const std::shared_ptr<Task> task;
    const std::shared_ptr<TaskEndReason> reason;
    const std::any result;
    const AccumulatorUpdates accum_updates;
    const MetricPeaks metric_peaks;
    const std::shared_ptr<TaskInfo> task_info;
};
class ExecutorAdded : public DAGSchedulerEvent {
public:
    ExecutorAdded(std::string exec_id, std::string host)
        : exec_id(std::move(exec_id)), host(std::move(host)) {}
    const std::string exec_id;
    const std::string host;
};
class ExecutorLost : public DAGSchedulerEvent {
public:
    ExecutorLost(std::string exec_id, std::shared_ptr<ExecutorLossReason> reason)
        : exec_id(std::move(exec_id)), reason(std::move(reason)) {}
    const std::string exec_id;
    const std::shared_ptr<ExecutorLossReason> reason;
};
class WorkerRemoved : public DAGSchedulerEvent {
public:
    WorkerRemoved(std::string worker_id, std::string host, std::string message)
        : worker_id(std::move(worker_id)), host(std::move(host)), message(std::move(message)) {}
    const std::string worker_id;
    const std::string host;
    const std::string message;
};
class StageFailed : public DAGSchedulerEvent {
public:
    StageFailed(int32_t stage_id, std::string reason, std::optional<std::exception_ptr> exception)
        : stage_id(std::move(stage_id)), reason(std::move(reason)), exception(std::move(exception)) {}
    const int32_t stage_id;
    const std::string reason;
    const std::optional<std::exception_ptr> exception;
};
class TaskSetFailed : public DAGSchedulerEvent {
public:
    TaskSetFailed(std::shared_ptr<TaskSet> task_set, std::string reason, std::optional<std::exception_ptr> exception)
        : task_set(std::move(task_set)), reason(std::move(reason)), exception(std::move(exception)) {}
    const std::shared_ptr<TaskSet> task_set;
    const std::string reason;
    const std::optional<std::exception_ptr> exception;
};
class ResubmitFailedStages final : public DAGSchedulerEvent {
public:
    static const std::shared_ptr<const ResubmitFailedStages> &instance() {
        static const auto value=std::shared_ptr<const ResubmitFailedStages>(new ResubmitFailedStages);
        return value;
    }
private:
    ResubmitFailedStages() = default;
    ResubmitFailedStages(const ResubmitFailedStages &) = delete;
};
class SpeculativeTaskSubmitted : public DAGSchedulerEvent {
public:
    SpeculativeTaskSubmitted(std::shared_ptr<Task> task, int32_t task_index = -1)
        : task(std::move(task)), task_index(std::move(task_index)) {}
    const std::shared_ptr<Task> task;
    const int32_t task_index;
};
class UnschedulableTaskSetAdded : public DAGSchedulerEvent {
public:
    UnschedulableTaskSetAdded(int32_t stage_id, int32_t stage_attempt_id)
        : stage_id(std::move(stage_id)), stage_attempt_id(std::move(stage_attempt_id)) {}
    const int32_t stage_id;
    const int32_t stage_attempt_id;
};
class UnschedulableTaskSetRemoved : public DAGSchedulerEvent {
public:
    UnschedulableTaskSetRemoved(int32_t stage_id, int32_t stage_attempt_id)
        : stage_id(std::move(stage_id)), stage_attempt_id(std::move(stage_attempt_id)) {}
    const int32_t stage_id;
    const int32_t stage_attempt_id;
};
class RegisterMergeStatuses : public DAGSchedulerEvent {
public:
    RegisterMergeStatuses(std::shared_ptr<ShuffleMapStage> stage, MergeStatuses merge_statuses)
        : stage(std::move(stage)), merge_statuses(std::move(merge_statuses)) {}
    const std::shared_ptr<ShuffleMapStage> stage;
    const MergeStatuses merge_statuses;
};
class ShuffleMergeFinalized : public DAGSchedulerEvent {
public:
    ShuffleMergeFinalized(std::shared_ptr<ShuffleMapStage> stage)
        : stage(std::move(stage)) {}
    const std::shared_ptr<ShuffleMapStage> stage;
};
class ShufflePushCompleted : public DAGSchedulerEvent {
public:
    ShufflePushCompleted(int32_t shuffle_id, int32_t shuffle_merge_id, int32_t map_index)
        : shuffle_id(std::move(shuffle_id)),
          shuffle_merge_id(std::move(shuffle_merge_id)),
          map_index(std::move(map_index)) {}
    const int32_t shuffle_id;
    const int32_t shuffle_merge_id;
    const int32_t map_index;
};
}
