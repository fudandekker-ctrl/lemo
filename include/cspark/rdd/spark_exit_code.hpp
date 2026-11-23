/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once

#include <cstdint>

namespace cspark::util {
// Source SparkExitCode constants; values are independent of the native host OS.
struct SparkExitCode {
    static constexpr int32_t exit_success = 0;
    static constexpr int32_t exit_failure = 1;
    static constexpr int32_t error_misuse_shell_builtin = 2;
    static constexpr int32_t error_path_not_found = 3;
    static constexpr int32_t exceed_max_executor_failures = 11;
    static constexpr int32_t uncaught_exception = 50;
    static constexpr int32_t uncaught_exception_twice = 51;
    static constexpr int32_t oom = 52;
    static constexpr int32_t driver_timeout = 124;
    static constexpr int32_t error_command_not_found = 127;
};
}
