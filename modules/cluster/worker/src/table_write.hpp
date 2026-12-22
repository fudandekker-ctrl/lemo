#include "lemo/common/environment.hpp"
#pragma once

#include "lemo/protocol/task.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include <cstdlib>
#include <stdexcept>
#include <string_view>

namespace lemo::worker_detail {

inline bool use_native_table_writer(const TaskSpec &spec) {
    if (!spec.table_output || spec.table_output->upload_registry.empty() ||
        spec.table_output->destination.rfind("hdfs://", 0) != 0) return false;
    const auto *mode = lemo::get_environment("LEMO_STORAGE_HDFS_TABLE_WRITE_BACKEND");
    const bool native = !spec.table_output->partition_source() ||
        (mode && std::string_view(mode) == "native");
    if (native && !native_hdfs_writer_available())
        throw std::invalid_argument("native HDFS table writer is not built");
    return native;
}

} // namespace lemo::worker_detail
