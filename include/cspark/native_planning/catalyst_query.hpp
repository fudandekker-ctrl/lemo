#pragma once
#include "cspark/plan/native_query.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/catalog/supports_read.hpp"
#include <functional>
#include <duckdb/main/connection.hpp>
namespace cspark {
// Backend ingress metadata adapter, not a new logical operator or reader.
// The source name/schema/snapshot stay attached to the permanent Table object.
// NativeQuery excludes physical files; the later read provider owns file selection.
// Read/Scan capability is not advertised until its real provider is installed.
class NativeQueryTable final : public catalyst::SupportsRead {
public:
    // Query-owned read construction, called only by scan preparation. Returned
    // builders/scans must own any metadata and resources needed after this Table
    // is released; the relation/options references are borrowed for this call.
    // Use the supplied fixed snapshot; this callback does not authorize latest
    // discovery, opening a reader or changing the relation/schema authority.
    using ReadBuilder = std::function<std::unique_ptr<catalyst::ScanBuilder>(
        const BoundRelation &, const catalyst::CaseInsensitiveStringMap &)>;
    explicit NativeQueryTable(BoundRelation, ReadBuilder = {});
    std::string name() const override { return relation_.table; }
    catalyst::PlanSchema schema() const override;
    std::vector<catalyst::Column::Ptr> columns() const override;
    std::set<catalyst::TableCapability> capabilities() const override;
    std::unique_ptr<catalyst::ScanBuilder> new_scan_builder(const catalyst::CaseInsensitiveStringMap &) const override;
    const BoundRelation &relation() const { return relation_; }
private:
    const BoundRelation relation_;
    const ReadBuilder read_builder_;
};
// PG has already resolved relation/column IDs. This builds the permanent
// Catalyst tree directly; it never constructs cspark::logical::Plan, invokes
// a whole-query DuckDB planner, reads sources, or selects physical tasks.
// Current coverage: one SELECT, fixed inputs, all four ordinary join kinds,
// filter/project, bound columns and the scalar families documented by owner.
// Remaining shapes fail explicitly; production entry is not switched here.
catalyst::LogicalPlan::Ptr build_catalyst_query(duckdb::Connection &, const NativeQuery &, NativeQueryTable::ReadBuilder = {});
}
