# Included from the project root; source paths remain root-relative.
lemo_module(lemo_sql_configuration modules/query/sql_configuration/src/internal/sql_api_conf.cpp modules/query/sql_configuration/src/internal/sql_conf_module.cpp modules/query/sql_configuration/src/internal/sql_conf.cpp modules/query/sql_configuration/src/internal/sql_conf_scope.cpp modules/query/sql_configuration/src/internal/read_only_sql_conf.cpp)
target_link_libraries(lemo_sql_configuration PUBLIC lemo_configuration lemo_rdd)
target_include_directories(lemo_sql_configuration PUBLIC modules/query/sql_configuration/include)
