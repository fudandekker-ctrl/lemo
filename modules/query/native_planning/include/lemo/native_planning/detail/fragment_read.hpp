#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/fragment_read.hpp"

namespace duckdb { class Planner; }

namespace lemo {
struct DuckDBProjection;

// Trusted local capture or authenticated transfer. Keep the authorization-time source
// identity together with the plan, never a file list or a pointer into A.
class BoundProjectionRead {
public:
    explicit BoundProjectionRead(const VerifiedProjection &);
    static std::unique_ptr<BoundProjectionRead> try_capture(duckdb::LogicalOperator &, const std::string &environment,
        const DuckDBProjection &, const BoundRelation &, const LogicalSchema &output, const TableCatalog &fixed);
    bool transferred() const { return transferred_; }
    const BoundRelation &source() const { return source_; }
    const BoundRelation *right() const { return right_ ? &*right_ : nullptr; }
    const NativeProjectionPlan &plan() const { return plan_; }

private:
    BoundProjectionRead(duckdb::LogicalOperator &, const BoundRelation &, const LogicalSchema &,
        const std::string &environment);
    BoundRelation source_;
    std::optional<BoundRelation> right_;
    NativeProjectionPlan plan_;
    bool transferred_ = false;
};
} // namespace lemo

namespace lemo::native_query_detail {

// Register exactly one already authorized relation against the fixed catalog
// on this connection. The caller retains the read lease.
NativeTaskSource bind_fixed_source(duckdb::Connection &, const BoundRelation &, const TableCatalog &,
    bool analysis_only, const NativePlanningOptions &, std::optional<size_t> routing_key = {},
    std::optional<size_t> group_key = {});

namespace fragment {
struct OptimizedRead {
    NativeLogicalPlan logical;
    duckdb::shared_ptr<duckdb::Binder> binder;
    // Captured before optimization can reorder or remove columns.
    std::optional<uint32_t> group_ordinal = {};
};

enum class ProjectionOrigin { BoundPlan, TransferredPlan, TypedRequest };

struct ProjectionRequest {
    const TableDefinition &table;
    const LogicalSchema &output;
    ProjectionOrigin origin = ProjectionOrigin::BoundPlan;
    std::vector<size_t> *references = nullptr;
};

// Run in the binder's transaction after verifying input and result identities.
// For projection Jobs, check the bound plan before DuckDB can simplify it.
std::optional<OptimizedRead> try_optimize_bound_read(duckdb::Planner &, std::string environment,
    std::optional<ProjectionRequest> projection);

// Inputs and semantic settings belong to the receiving connection.
std::optional<OptimizedRead> restore_projection(duckdb::Connection &, const BoundProjectionRead &,
    const NativeTaskSource &, const TableDefinition &, const LogicalSchema &output,
    std::vector<size_t> *references = nullptr);

// Only the existing CTE layouts need reader roles from the submitted query.
enum class Sharing { None, Join, Union, GroupedUnion };
struct Distribution {
    uint32_t buckets;
    JoinStrategy strategy = JoinStrategy::Auto;
    std::optional<NativeBroadcastJoin> broadcast = {};
    Sharing sharing = Sharing::None;
    bool reuse_hash_partitioning = true;
};

// Internal continuation for an admitted, optimized read on the same connection.
// Only an admitted projection Job may seal an eliminated scan. The caller
// checks the DAG and the eliminated input against its request contract.
std::optional<ExecutionPlan> try_expand(duckdb::Connection &, OptimizedRead &,
    std::vector<NativeTaskSource>, const TableCatalog &, const LogicalSchema &output,
    const Distribution &, const physical::SourceDomainSplitProvider &, const NativePlanningCancellation &,
    bool row_local, FragmentReadProof *job, std::optional<TaskMetricsBinding> output_rows = {});
} // namespace fragment
} // namespace lemo::native_query_detail
