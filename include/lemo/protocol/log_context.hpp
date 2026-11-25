#pragma once
#include "lemo/common/log_context.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/protocol/task.hpp"

namespace lemo {
inline LogContext task_log_context(const TaskIdentity &identity, const AttemptLogContext &advisory = {}) {
    LogContext context;
    context.request_id = advisory.request_id;
    context.master_session = advisory.master_session;
    context.query_id = identity.query_id;
    context.stage_id = identity.stage_id;
    context.task_id = identity.task_id;
    context.attempt_id = identity.attempt_id;
    if (advisory.stage_round) context.stage_round = advisory.stage_round;
    return context;
}
inline void log_task_field(LogRecord &record,const TaskIdentity &identity,bool remote=false) {
    record.deferred_field("task",[identity,remote]{return remote?remote_task_key(identity):task_name(identity);},
        sizeof(TaskIdentity)+identity.query_id.capacity()+64);
}
} // namespace lemo
