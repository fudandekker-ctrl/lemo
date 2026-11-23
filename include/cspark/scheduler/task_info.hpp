/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/scheduler/task_state.hpp"
#include "cspark/scheduler/task_locality.hpp"
#include <cstdint>
#include <stdexcept>
#include <string>
#include <utility>
#include <memory>
#include <vector>
namespace cspark::scheduler {
struct AccumulableInfo;
// Native error category for SparkCoreErrors.durationCalledOnUnfinishedTaskError.
// The full JVM throwable hierarchy/catalog is not installed by this bridge.
class TaskInfoDurationError : public std::logic_error {
public:
    TaskInfoDurationError() : std::logic_error("duration() called on unfinished task") {}
    const char *error_class() const noexcept { return "_LEGACY_ERROR_TEMP_3026"; }
};
class TaskInfo {
public:
    using Ptr = std::shared_ptr<TaskInfo>;
    using Accumulables = std::vector<std::shared_ptr<const AccumulableInfo>>;
    using AccumulableSequence = std::shared_ptr<const Accumulables>;
    TaskInfo(int64_t task_id, int32_t index, int32_t attempt_number, int32_t partition_id,
        int64_t launch_time, std::string executor_id, std::string host,
        TaskLocality::Value locality, bool speculative);
    TaskInfo(int64_t task_id, int32_t index, int32_t attempt_number,
        int64_t launch_time, std::string executor_id, std::string host,
        TaskLocality::Value locality, bool speculative);
    virtual ~TaskInfo() = default;
    const int64_t task_id;
    const int32_t index, attempt_number, partition_id;
    const int64_t launch_time;
    const std::string executor_id, host;
    const TaskLocality::Value task_locality;
    const bool speculative;
    int64_t getting_result_time=0, finish_time=0;
    bool failed=false, killed=false, launching=true;
    virtual AccumulableSequence accumulables() const { return accumulables_; }
    virtual void set_accumulables(AccumulableSequence value) { accumulables_=std::move(value); }
    virtual Ptr clone() const;
    virtual Ptr clone_with_empty_accumulables() const;
    virtual void mark_getting_result(int64_t time) { getting_result_time=time; }
    virtual void mark_finished(TaskState::Value state, int64_t time);
    virtual void launch_succeeded() { launching=false; }
    virtual bool getting_result() const { return getting_result_time!=0; }
    virtual bool finished() const { return finish_time!=0; }
    virtual bool successful() const { return finished() && !failed && !killed; }
    virtual bool running() const { return !finished(); }
    virtual std::string status() const;
    virtual std::string id() const;
    virtual int64_t duration() const;
    virtual int64_t time_running(int64_t current_time) const;
private:
    static const AccumulableSequence &empty_accumulables();
    AccumulableSequence accumulables_;
};
}
