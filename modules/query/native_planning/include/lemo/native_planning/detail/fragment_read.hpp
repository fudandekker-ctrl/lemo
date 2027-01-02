#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/fragment_read.hpp"

namespace lemo {
struct DuckDBProjection;

// Trusted local capture or authenticated transfer. Keep the authorization-time source
// identity together with the plan, never a file list or a pointer into A.
class BoundProjectionRead {
public:
    explicit BoundProjectionRead(const VerifiedProjection &);
    static std::unique_ptr<BoundProjectionRead> try_capture(duckdb::LogicalOperator &, const std::string &environment,
        const DuckDBProjection &, const BoundRelation &, const LogicalSchema &output, const TableCatalog &fixed);
    bool shared_join_allowed() const { return shared_join_allowed_; }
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
    bool shared_join_allowed_ = false;
};
} // namespace lemo

namespace lemo::native_query_detail {

// Register exactly one already authorized relation against the fixed catalog
// on this connection. The caller retains the read lease.
NativeTaskSource bind_fixed_source(duckdb::Connection &, const BoundRelation &, const TableCatalog &,
    bool analysis_only, const NativePlanningOptions &, std::optional<size_t> routing_key = {},
    std::optional<size_t> group_key = {});

namespace fragment {
// Synchronous view of a structurally eligible request. Never retain it in
// a Job. The DuckDB plan still has to pass admission before expansion.
class TypedRead {
public:
    // Job entry points additionally restrict source shapes and require snapshots.
    static std::optional<TypedRead> candidate(CheckedRead, const TableCatalog &, uint32_t buckets,
        const NativePlanningCancellation &);
    static std::optional<TypedRead> admit(CheckedRead, const TableCatalog &, uint32_t buckets,
        const NativePlanningCancellation &);
    bool row_local() const { return row_local_; }
    std::optional<ExecutionPlan> compile(NativePlanningRuntime &, FragmentReadProof &,
        const physical::SourceDomainSplitProvider &, std::optional<TaskMetricsBinding>,
        const NativePlanningCancellation &, JoinStrategy, bool reuse_hash) const;

private:
    TypedRead(CheckedRead read, const TableCatalog &fixed, uint32_t buckets, bool row_local)
        : read_(read), fixed_(fixed), buckets_(buckets), row_local_(row_local) {}
    CheckedRead read_;
    const TableCatalog &fixed_;
    uint32_t buckets_;
    bool row_local_;
};

struct OptimizedRead {
    NativeLogicalPlan logical;
    duckdb::shared_ptr<duckdb::Binder> binder;
};

// The view belongs to this restored tree. Recheck the receiver's Binder
// copy against it and the fixed sources before running DuckDB optimization.
std::optional<OptimizedRead> optimize_restored_projection(duckdb::Connection &, NativeLogicalPlan &,
    const BoundProjectionRead &, const DuckDBProjection &, const TableCatalog &,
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
