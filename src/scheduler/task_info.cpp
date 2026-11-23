/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/scheduler/task_info.hpp"
#include <typeinfo>
namespace cspark::scheduler {
namespace {
int64_t subtract_long(int64_t a, int64_t b) {
    const auto bits=static_cast<uint64_t>(a)-static_cast<uint64_t>(b);
    return bits<=uint64_t(INT64_MAX) ? int64_t(bits) : -1-int64_t(UINT64_MAX-bits);
}
}
TaskInfo::TaskInfo(int64_t task, int32_t slot, int32_t attempt, int32_t partition,
    int64_t launch, std::string executor, std::string location,
    TaskLocality::Value locality, bool spec)
    : task_id(task), index(slot), attempt_number(attempt), partition_id(partition),
      launch_time(launch), executor_id(std::move(executor)), host(std::move(location)),
      task_locality(locality), speculative(spec), accumulables_(empty_accumulables()) {}
TaskInfo::TaskInfo(int64_t task, int32_t slot, int32_t attempt,
    int64_t launch, std::string executor, std::string location,
    TaskLocality::Value locality, bool spec)
    : TaskInfo(task,slot,attempt,-1,launch,std::move(executor),std::move(location),locality,spec) {}
const TaskInfo::AccumulableSequence &TaskInfo::empty_accumulables() {
    static const auto empty=std::make_shared<const Accumulables>();return empty;
}
TaskInfo::Ptr TaskInfo::clone() const {
    // Object.clone preserves dynamic subtypes on the JVM. C++ needs a subtype
    // override; refuse unknown types instead of silently slicing extra fields.
    if (typeid(*this)!=typeid(TaskInfo)) throw std::logic_error("Native TaskInfo subtype clone requires an override");
    return std::make_shared<TaskInfo>(*this);
}
TaskInfo::Ptr TaskInfo::clone_with_empty_accumulables() const {
    auto result=clone();
    if (!result) throw std::logic_error("Native TaskInfo clone returned null");
    result->set_accumulables(empty_accumulables());return result;
}
void TaskInfo::mark_finished(TaskState::Value state, int64_t time) {
    if (time<=0) throw std::logic_error("assertion failed: TaskInfo finish time must be positive");
    finish_time=time;failed=state==TaskState::FAILED;killed=state==TaskState::KILLED;
}
std::string TaskInfo::status() const {
    if (running()) return getting_result() ? "GET RESULT" : "RUNNING";
    if (failed) return "FAILED";
    if (killed) return "KILLED";
    if (successful()) return "SUCCESS";
    return "UNKNOWN";
}
std::string TaskInfo::id() const { return std::to_string(index)+"."+std::to_string(attempt_number); }
int64_t TaskInfo::duration() const {
    if (!finished()) throw TaskInfoDurationError();
    return subtract_long(finish_time,launch_time);
}
int64_t TaskInfo::time_running(int64_t current_time) const { return subtract_long(current_time,launch_time); }
}
