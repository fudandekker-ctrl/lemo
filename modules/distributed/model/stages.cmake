# Included from the project root; source paths remain root-relative.
lemo_module(lemo_scheduler_core modules/distributed/scheduler/src/task.cpp modules/distributed/scheduler/src/task_info.cpp modules/distributed/scheduler/src/executor_loss_reason.cpp modules/distributed/scheduler/src/stage.cpp modules/distributed/scheduler/src/task_location.cpp modules/distributed/scheduler/src/stage_info.cpp)
target_link_libraries(lemo_scheduler_core PUBLIC lemo_rdd)
target_include_directories(lemo_scheduler_core PUBLIC modules/distributed/scheduler/include)
