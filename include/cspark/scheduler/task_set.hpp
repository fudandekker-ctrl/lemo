/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/local_properties.hpp"
#include "cspark/scheduler/task.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace cspark::scheduler {
// Source TaskSet.scala: the submission description, not a task scheduler.
// Keep the supplied array/property references; do not clone, validate or
// derive the missing partition domain in this metadata constructor.
class TaskSet {
public:
    using Tasks = std::vector<std::shared_ptr<Task>>;
    using TaskArray = std::shared_ptr<Tasks>;
    TaskSet(TaskArray tasks, int32_t stage_id, int32_t stage_attempt_id,
        int32_t priority, std::shared_ptr<LocalProperties> properties,
        int32_t resource_profile_id, std::optional<int32_t> shuffle_id)
        : tasks(std::move(tasks)), stage_id(stage_id), stage_attempt_id(stage_attempt_id),
          priority(priority), properties(std::move(properties)),
          resource_profile_id(resource_profile_id), shuffle_id(shuffle_id),
          id(std::to_string(stage_id) + "." + std::to_string(stage_attempt_id)) {}
    virtual ~TaskSet() = default;
    const TaskArray tasks;
    const int32_t stage_id;
    const int32_t stage_attempt_id;
    const int32_t priority;
    const std::shared_ptr<LocalProperties> properties;
    const int32_t resource_profile_id;
    const std::optional<int32_t> shuffle_id;
    const std::string id;
    virtual std::string to_string() const { return "TaskSet " + id; }
    // Source structured logId/MessageWithContext is not installed. It is not
    // synthesized from another stage identity or exposed as an empty context.
};
}
