cmake_minimum_required(VERSION 3.20)
project(cspark_frontend_service LANGUAGES C CXX)
# Reuse the exact production sources and targets; no second source manifest.
set(CSPARK_FRONTEND_ONLY ON CACHE BOOL "Build the PG service only" FORCE)
include(CTest)
add_subdirectory(../.. frontend)
