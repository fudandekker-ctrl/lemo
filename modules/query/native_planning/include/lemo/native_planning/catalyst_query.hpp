#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/catalog/supports_row_level_operations.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include <duckdb/main/connection.hpp>
namespace lemo::catalyst {
// BoundRelation is the exact fixed-source value: strings/paths, recursive
// schema values, pinned SourceSnapshot and numeric/statistics containers.
// TableDefinition contains no callback, shared owner, or planning node.
template<> struct NativeQualification<::lemo::BoundRelation> {
    static ::lemo::BoundRelation prepare(::lemo::BoundRelation relation) { return relation; }
    static void validate(const ::lemo::BoundRelation &relation) { validate_schema(relation.definition.schema); }
};
}
namespace lemo {
// Spark Range expression constructors, with native conversion/evaluation.
// Builds only the standard numeric LP; no PG syntax or PP selection is added.
catalyst::LogicalPlan::Ptr build_catalyst_range(duckdb::Connection &,const catalyst::Expression::Children &);
// Backend ingress metadata adapter, not a new logical operator or reader.
// The source name/schema/snapshot stay attached to the permanent Table object.
// NativeQuery excludes physical files; the later read provider owns file selection.
// Read/Scan capability is not advertised until its real provider is installed.
class NativeQueryTable : public catalyst::Table, public catalyst::SupportsRead {
public:
    // Query-owned read construction, called only by scan preparation. Returned
    // builders/scans must own any metadata and resources needed after this Table
    // is released; the relation/options references are borrowed for this call.
    // Use the supplied fixed snapshot; this callback does not authorize latest
    // discovery, opening a reader or changing the relation/schema authority.
    using ReadBuilder = catalyst::PlanningClosure<execution::PlanningBorrow<const catalyst::ScanBuilder>(
        const BoundRelation &, const catalyst::CaseInsensitiveStringMap &)>;
protected:
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<BoundRelation>,
        typename catalyst::FieldCodec<ReadBuilder>::Stored>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeQueryTable>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, BoundRelation, ReadBuilder = {});
public:
    NativeQueryTable(catalyst::PlanningOwnerAccess &, GCArgs &&) noexcept;
    std::string name() const override { return relation().table; }
    catalyst::PlanSchema schema() const override;
    std::vector<catalyst::Column::Ptr> columns() const override;
    std::set<catalyst::TableCapability> capabilities() const override;
    execution::PlanningBorrow<const catalyst::ScanBuilder> new_scan_builder(const catalyst::CaseInsensitiveStringMap &) const override;
    const BoundRelation &relation() const { return fields_.get<0>().get(); }
private:
    ReadBuilder read_builder() const {
        auto access = execution::CurrentAccess::get();
        return catalyst::FieldRead<typename catalyst::FieldCodec<ReadBuilder>::Stored>::read(access, fields_.get<1>());
    }
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *visitor) const override { catalyst::Table::Trace(visitor); catalyst::SupportsRead::Trace(visitor); fields_.Trace(visitor); }
};
// Only a write entry that owns the fixed source and its Iceberg operation
// provider can construct this role. Ordinary bound relations keep NativeQueryTable.
class NativeRowLevelQueryTable final : public NativeQueryTable, public catalyst::SupportsRowLevelOperations {
public:
    using OperationBuilder = catalyst::PlanningClosure<catalyst::connector::RowLevelOperationBuilder::Ptr(
        const BoundRelation &, catalyst::connector::RowLevelOperationInfo::Ptr)>;
private:
    using Stored = typename catalyst::FieldCodec<OperationBuilder>::Stored;
    struct GCArgs { NativeQueryTable::GCArgs table; catalyst::PlanningFields<Stored> builder; };
    friend struct catalyst::NodeFactory<NativeRowLevelQueryTable>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, BoundRelation, ReadBuilder, OperationBuilder);
public:
    NativeRowLevelQueryTable(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeQueryTable(access, std::move(args.table)), builder_(std::move(args.builder)) {}
    catalyst::connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(
        catalyst::connector::RowLevelOperationInfo::Ptr) const override;
    void Trace(cppgc::Visitor *visitor) const override {
        NativeQueryTable::Trace(visitor);
        catalyst::SupportsRowLevelOperations::Trace(visitor);
        builder_.Trace(visitor);
    }
private:
    const catalyst::PlanningFields<Stored> builder_;
};
// This resolves the original source identity only. Callers still validate
// the actual Scan and its output against that identity.
execution::PlanningBorrow<const NativeQueryTable> native_scan_source(catalyst::Table::Ptr);
// PG has already resolved relation/column IDs. This builds the permanent
// Catalyst tree directly; it never invokes a whole-query DuckDB planner,
// reads sources, or selects physical tasks.
// Recursively adapts bound SELECT/FROM blocks and positional set operations.
// Every input occurrence gets its own field/aggregate/window identity scope.
// PG supplies set target types; native Cast owns their actual preparation.
// Materialized/correlated inputs require their own execution/lowering owners.
// Structural adaptation does not imply downstream Planner/backend qualification;
// remaining shapes fail explicitly and the production default is not switched.
catalyst::LogicalPlan::Ptr build_catalyst_query(duckdb::Connection &, const NativeQuery &, NativeQueryTable::ReadBuilder = {});
// Constant VALUES materialization and integer-series evaluation use this owner.
// Without it, VALUES remain standard LP expressions. A LocalRelation keeps
// its immutable native collection alive beyond the translating stack frame.
// Reuses constant evaluation only, with PG-selected schema and no name/type inference.
catalyst::LogicalPlan::Ptr build_catalyst_query(NativePlanningConnection, const NativeQuery &, NativeQueryTable::ReadBuilder = {});
// Native-semantics adaptation for GROUPING SETS ((key), ()) or single-key
// ROLLUP/CUBE COUNT. Raw domains are bounded before any Cube expansion.
// Uses existing ordinary aggregates and Union; never executes input rows.
catalyst::LogicalPlan::Ptr lower_native_count_grouping_sets(const catalyst::LogicalPlan::Ptr &);
// General native-semantic grouping-set preparation. Uses the source grouping
// description/masks and expression rewrite, ordinary native aggregates and
// positional UNION ALL. The connection only binds expressions, never rows.
catalyst::LogicalPlan::Ptr lower_native_grouping_sets(duckdb::Connection &, const catalyst::LogicalPlan::Ptr &);
// Prepare already-bound Window value keys with ordinary Project/Window nodes.
// Keeps original public output identities and never evaluates input rows.
catalyst::LogicalPlan::Ptr lower_native_window_keys(const catalyst::LogicalPlan::Ptr &);
// Freeze bound ROWS and supported RANGE controls before read validation. Independent of
// optional ConstantFolding; evaluates controls only, never input rows.
catalyst::LogicalPlan::Ptr freeze_native_window_frame_constants(duckdb::Connection &, const catalyst::LogicalPlan::Ptr &);

}
