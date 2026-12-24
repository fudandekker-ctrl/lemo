#pragma once
#include "lemo/plan/logical.hpp"
#include <stdexcept>

namespace lemo::bound_validation_detail {
// The fixed source descriptor contract shared by SourceBinding and NativeQuery.
// Checking it does not require manufacturing an identity Scan/Project tree.
inline void validate_source_descriptor(const std::string &name, const LogicalSchema &schema,
    const std::optional<SourceSnapshot> &snapshot) {
    if (name.empty() || name.size()>16384 || name.find('\0')!=std::string::npos)
        throw std::invalid_argument("source binding: invalid source name");
    validate_schema(schema);
    if (snapshot && (snapshot->table_id.empty() || snapshot->table_id.size()>16384 ||
        snapshot->table_id.find('\0')!=std::string::npos || snapshot->metadata_uri.empty() ||
        snapshot->metadata_uri.size()>16384 || snapshot->metadata_uri.find('\0')!=std::string::npos ||
        snapshot->catalog_revision<=0 || snapshot->snapshot_id<0))
        throw std::invalid_argument("source binding: invalid fixed snapshot");
}
}
