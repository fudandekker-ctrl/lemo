#pragma once
#include "cspark/master/task_scheduler.hpp"
namespace cspark {
// Source compatibility for existing checkpoint and test clients.
using NetworkTaskScheduler = TaskSchedulerQuery;
} // namespace cspark
