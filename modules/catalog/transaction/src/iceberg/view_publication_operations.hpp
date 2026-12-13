#pragma once
#include "../../../metastore/src/iceberg/sqlite_store.hpp"
#include "../../../metastore/src/iceberg/view_metadata.hpp"
#include <iceberg/util/macros.h>
namespace lemo::metadata::view_publication_detail {
using namespace iceberg;
template<class Storage, class Catalog>
Status commit_view_definition(Storage &warehouse, Catalog &catalog, std::string_view ns, std::string_view name,
        const std::string &metadata_location, const ViewMetadata &metadata,
        std::optional<std::string_view> expected_metadata) {
    ICEBERG_ASSIGN_OR_RAISE(const auto current, catalog.LoadViewHead(ns, name));
    const SqliteStore::ViewHead next{metadata.uuid(), metadata_location};
    if (expected_metadata) {
        if (!current || current->view_id != next.view_id || current->metadata_location != *expected_metadata)
            return CommitFailed("view metadata base changed");
    } else {
        ICEBERG_ASSIGN_OR_RAISE(const auto table_exists, catalog.TableExists(ns, name));
        if (current || table_exists) return AlreadyExists("catalog name already exists");
        ICEBERG_ASSIGN_OR_RAISE(const auto properties, catalog.GetNamespaceProperties(ns));
        if (properties.empty()) return NoSuchNamespace("view namespace does not exist");
    }

    ICEBERG_ASSIGN_OR_RAISE(const auto bytes, metadata.Serialize());
    try {
        warehouse.publish_bytes(metadata_location, bytes);
    } catch (const std::exception &failure) {
        // No catalog write was attempted. The storage object can be uncertain
        // or incomplete, so it must not become a catalog head or be reused.
        return IOError(failure.what());
    }
    auto status = catalog.PublishViewHead(ns, name, next, expected_metadata);
    if (!status && status.error().kind == ErrorKind::kCommitStateUnknown) {
        const auto installed = catalog.LoadViewHead(ns, name);
        if (installed && *installed && (*installed)->view_id == next.view_id &&
                (*installed)->metadata_location == next.metadata_location)
            return {};
    }
    return status;
}
} // namespace lemo::metadata::view_publication_detail
