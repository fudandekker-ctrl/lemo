#pragma once
#include "cspark/table/scan.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
// cspark's own metadata format. Data encoding and table transaction format are distinct.
struct InternalDataFile {
    std::string path;
    uint64_t rows = 0;
    FileFingerprint fingerprint{};
};
struct InternalManifestRef {
    std::string path;
    FileFingerprint fingerprint{};
    uint64_t files = 0, rows = 0, data_bytes = 0;
};
bool operator==(const InternalManifestRef &, const InternalManifestRef &);
struct InternalManifest {
    std::string table_id;
    std::vector<InternalDataFile> files;
};
struct InternalSnapshot {
    std::string table_id, name, operation, parent_metadata;
    int64_t revision = 0;
    Schema schema;
    unsigned version = 2;
    std::vector<InternalManifestRef> manifests;
};
std::string encode_internal_manifest(const InternalManifest &);
InternalManifest decode_internal_manifest(const std::string &);
InternalManifestRef describe_internal_manifest(const std::string &path, const InternalManifest &);
// Flatten only when planning reads or building the conservative Catalog reference index.
std::vector<InternalDataFile> internal_snapshot_files(const InternalSnapshot &, const FileIO &);
// Preserve manifest references from a supported v2 snapshot.
std::vector<InternalManifestRef> internal_snapshot_manifests(const CatalogSnapshot &, const FileIO &);
std::string encode_internal_snapshot(const InternalSnapshot &);
InternalSnapshot decode_internal_snapshot(const std::string &);
class InternalTableFormat final : public TableFormat {
public:
    PlannedScan plan(const CatalogSnapshot &, const FileIO &) const override;
};
} // namespace cspark
