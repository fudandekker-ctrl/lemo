# Included from the project root; source paths remain root-relative.
lemo_module(lemo_task_backend modules/distributed/task_backend/src/native_iterator.cpp)
target_link_libraries(lemo_task_backend PUBLIC lemo_rdd lemo_executor)
target_include_directories(lemo_task_backend PUBLIC modules/distributed/task_backend/include)
