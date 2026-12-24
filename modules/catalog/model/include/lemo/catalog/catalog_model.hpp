#pragma once
#include "lemo/common/schema.hpp"
#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace lemo {
class CatalogConflict : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Only this definite head-CAS failure authorizes automatic append rebase.
class CatalogRevisionConflict : public CatalogConflict {
public:
    using CatalogConflict::CatalogConflict;
};
// Catalog revision is not an Iceberg snapshot ID. Metadata URI identifies an
// immutable table-format metadata object; interpreting it belongs to TableFormat.
struct CatalogSnapshot {
    std::string table_id;
    std::string name;
    int64_t revision = 0;
    std::string metadata_uri;
    LogicalSchema schema;
};
struct CatalogCommit {
    std::string request_id;
    std::string table_id;
    std::string name;
    int64_t expected_revision = 0; // Zero creates a previously absent table.
    std::string metadata_uri;
    LogicalSchema schema;
};
struct PublishedFile {
    std::string uri;
    int64_t bytes;
    std::string sha256{}; // Publication APIs require a lowercase 64-digit SHA-256.
};
struct ReferenceIndex {
    std::vector<std::string> roots;
    std::vector<PublishedFile> groups; // Immutable one-level object -> leaf sets.
};
enum class WriteState { Prepared, Committed, Aborted };

} // namespace lemo
