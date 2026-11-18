#pragma once

#include "cspark/protocol/task.hpp"
#include "cspark/storage/hdfs_writer.hpp"
#include <cstdlib>
#include <stdexcept>
#include <string_view>

namespace cspark::worker_detail {

inline bool use_native_table_writer(const TaskSpec &spec) {
    if (!spec.table_output || spec.table_output->upload_registry.empty()) return false;
    const auto *mode = std::getenv("CSPARK_HDFS_TABLE_WRITE");
    const bool native = !spec.table_output->identity_partition_source ||
        (mode && std::string_view(mode) == "native");
    if (native && !native_hdfs_writer_available())
        throw std::invalid_argument("native HDFS table writer is not built");
    return native;
}

} // namespace cspark::worker_detail
