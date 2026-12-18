#pragma once

#include "lemo/protocol/task.hpp"

namespace lemo {
// Use the validated computation tree when the Task already owns one.
bool native_fragment_requires_input_order(const TaskComputationBase &computation);
} // namespace lemo
