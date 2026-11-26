# Included from the project root; source paths remain root-relative.
lemo_module(lemo_physical_optimizer modules/query/optimizer/src/broadcast.cpp modules/query/optimizer/src/exchange_reuse.cpp
  modules/query/optimizer/src/hash_partitioning.cpp modules/query/optimizer/src/window_group_limit.cpp modules/query/optimizer/src/runtime_filter.cpp
  modules/query/optimizer/src/join_order.cpp)
target_link_libraries(lemo_physical_optimizer PUBLIC lemo_plan)
target_include_directories(lemo_physical_optimizer PUBLIC modules/query/optimizer/include)
