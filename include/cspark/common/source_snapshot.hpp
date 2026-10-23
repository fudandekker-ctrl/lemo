#pragma once
#include <cstdint>
#include <string>

namespace cspark {
// Immutable table version reference shared by compilation and execution.
struct SourceSnapshot {
    std::string table_id;
    int64_t catalog_revision = 0;
    std::string metadata_uri;
    int64_t snapshot_id = 0;
};
} // namespace cspark
