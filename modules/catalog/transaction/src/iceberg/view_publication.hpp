#pragma once

#include "../../../metastore/src/iceberg/sqlite_store.hpp"
#include "../../../metastore/src/iceberg/view_metadata.hpp"
#include "warehouse.hpp"

namespace lemo::metadata {
// The service reserves a fresh location within the view warehouse before
// calling. Once written, a file is retained even if its head was not published.
iceberg::Status CommitViewDefinition(Warehouse &, SqliteStore &, std::string_view ns, std::string_view name,
    const std::string &metadata_location, const ViewMetadata &, std::optional<std::string_view> expected_metadata = {});
} // namespace lemo::metadata
