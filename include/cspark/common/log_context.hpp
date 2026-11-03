#pragma once
#include <cstdint>
#include <optional>
#include <string>

namespace cspark {
// Advisory envelope only. Never part of computation identity, canonical replay,
// admission, output selection or recovery. Zero round means not supplied.
struct AttemptLogContext {
    std::string request_id;
    uint64_t stage_round = 0;
    std::string master_session = {};
    std::string trace_parent = {}; // Local submission context; carried by gRPC metadata.
};
// Values belong to the event/Attempt, not to a reusable thread. Missing identity
// is omitted; stage/task/attempt zero is a valid, present identity.
struct LogContext {
    std::string request_id, query_id, master_session;
    std::optional<uint32_t> stage_id, task_id, attempt_id;
    std::optional<uint64_t> stage_round;
    std::string worker, worker_id, incarnation, registration;
    std::string cursor_id, operation_id;
};
} // namespace cspark
