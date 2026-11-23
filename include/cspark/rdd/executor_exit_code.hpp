/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once

#include "cspark/rdd/spark_exit_code.hpp"
#include <cstdint>
#include <string>

namespace cspark::executor {
// Metadata only: this low-level type does not terminate or control an executor.
struct ExecutorExitCode {
    static constexpr int32_t disk_store_failed_to_create_dir = 53;
    static constexpr int32_t external_block_store_failed_to_initialize = 54;
    static constexpr int32_t external_block_store_failed_to_create_dir = 55;
    static constexpr int32_t heartbeat_failure = 56;
    static constexpr int32_t killed_by_task_reaper = 57;
    static constexpr int32_t block_manager_reregistration_failed = 58;

    static std::string explain_exit_code(int32_t exit_code) {
        switch (exit_code) {
        case util::SparkExitCode::uncaught_exception:
            return "Uncaught exception";
        case util::SparkExitCode::uncaught_exception_twice:
            return "Uncaught exception, and logging the exception failed";
        case util::SparkExitCode::oom:
            return "OutOfMemoryError";
        case disk_store_failed_to_create_dir:
            return "Failed to create local directory (bad spark.local.dir?)";
        case external_block_store_failed_to_initialize:
            return "ExternalBlockStore failed to initialize.";
        case external_block_store_failed_to_create_dir:
            return "ExternalBlockStore failed to create a local temporary directory.";
        case heartbeat_failure:
            return "Unable to send heartbeats to driver.";
        case block_manager_reregistration_failed:
            return "Executor killed due to a failure of block manager re-registration.";
        case killed_by_task_reaper:
            return "Executor killed by TaskReaper.";
        default:
            return "Unknown executor exit code (" + std::to_string(exit_code) + ")" +
                (exit_code > 128 ? " (died from signal " + std::to_string(exit_code - 128) + "?)" : "");
        }
    }
};
}
