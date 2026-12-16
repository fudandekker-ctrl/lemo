#pragma once
#include "lemo/protocol/task.hpp"

namespace lemo::task_snapshot_detail {
// Internal normalization result. Bytes include the immutable computation base.
struct CanonicalSpec {
    TaskSpec spec;
    std::optional<size_t> text_bytes;
};
CanonicalSpec normalize(const TaskSpec &spec);
void validate_attempt(const TaskSpec &spec, size_t text_bytes, uint32_t original_attempt);
} // namespace lemo::task_snapshot_detail
