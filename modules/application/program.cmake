# Included from the project root; source paths remain root-relative.
add_executable(lemo modules/application/src/main.cpp modules/application/src/cluster.cpp)
target_compile_definitions(lemo PRIVATE LEMO_FRONTEND_SCRIPT="${CMAKE_SOURCE_DIR}/scripts/pg_frontend.py")
add_custom_command(TARGET lemo POST_BUILD
  COMMAND ${CMAKE_COMMAND} -E create_symlink "$<TARGET_FILE_NAME:lemo>" "$<TARGET_FILE_DIR:lemo>/cspark")
add_custom_target(cspark DEPENDS lemo)
target_link_libraries(lemo PRIVATE lemo_entry lemo_worker)
target_compile_options(lemo PRIVATE -Wall -Wextra -Wpedantic)
