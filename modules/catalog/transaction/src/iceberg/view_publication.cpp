#include "view_publication.hpp"
#include "view_publication_operations.hpp"
namespace lemo::metadata {
iceberg::Status CommitViewDefinition(Warehouse &warehouse, SqliteStore &catalog, std::string_view ns, std::string_view name,
    const std::string &location, const ViewMetadata &metadata, std::optional<std::string_view> expected) {
    return view_publication_detail::commit_view_definition(warehouse, catalog, ns, name, location, metadata, expected);
}
} // namespace lemo::metadata
