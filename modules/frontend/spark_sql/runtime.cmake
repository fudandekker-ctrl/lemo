# Included from the project root; source paths remain root-relative.
lemo_module(lemo_frontend_spark_sql
  modules/frontend/spark_sql/src/adapter.cpp
  modules/frontend/spark_sql/src/cli.cpp)
target_include_directories(lemo_frontend_spark_sql PUBLIC modules/frontend/spark_sql/include)
target_link_libraries(lemo_frontend_spark_sql PRIVATE lemo_cluster_client)
