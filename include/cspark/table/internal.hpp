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
struct InternalSnapshot {
    std::string table_id, name, operation, parent_metadata;
    int64_t revision = 0;
    Schema schema;
    std::vector<InternalDataFile> files;
};
std::string encode_internal_snapshot(const InternalSnapshot &);
InternalSnapshot decode_internal_snapshot(const std::string &);
class InternalTableFormat final : public TableFormat {
public:
    PlannedScan plan(const CatalogSnapshot &, const FileIO &) const override;
};
} // namespace cspark
