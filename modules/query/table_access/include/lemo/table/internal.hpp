#pragma once
#include "lemo/catalog/internal_metadata.hpp"
#include "lemo/table/scan.hpp"

namespace lemo {
class InternalTableFormat final : public TableFormat {
public:
    PlannedScan plan(const CatalogSnapshot &, const FileIO &) const override;
};
} // namespace lemo
