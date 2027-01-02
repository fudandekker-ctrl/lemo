#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/query/native_job.hpp"

namespace lemo {
class NativeSparkContext;
struct CompiledQuery;
namespace fragment_job_detail {

// Captured once from an admitted request. No expressions, file lists or
// references into the query survive here. The graph cannot supply its own
// expected schema, input identities or broadcast roles.
class ReadContract {
public:
    ReadContract(const NativeQuery &query, JoinStrategy requested);
    // A fixed projection needs no query blocks to state its independent expectations.
    ReadContract(const BoundRelation &source, const LogicalSchema &output,
        std::optional<uint32_t> group_ordinal = {},
        const BoundRelation *right = nullptr, JoinStrategy requested = JoinStrategy::Auto,
        std::optional<std::pair<size_t, size_t>> join_keys = {}, bool shared = false);
    bool shared() const { return shared_; }
    bool has_join() const { return sources_.size() == 2 || shared_join_; }
    bool row_local() const { return sources_.size() == 1 && !shared_ && !aggregation_; }
    JoinStrategy strategy() const { return strategy_; }

    // The plan has passed graph validation. Emit the Job stages directly
    // from the checked ports, writers first and the single Result last.
    std::vector<NativeCompiledStage> compile_stages(const ExecutionPlan &plan, uint32_t buckets,
        const std::vector<NativeTaskSource> &eliminated_scans = {}) const;

private:
    struct Source {
        NativeTaskSource input;
        SourceSnapshot snapshot;
    };
    void add_source(const BoundRelation &);
    std::vector<Source> sources_;
    StorageSchema output_;
    std::optional<uint32_t> group_ordinal_;
    std::optional<std::pair<size_t, size_t>> join_keys_;
    bool aggregation_, shared_, shared_join_;
    JoinStrategy strategy_;
    std::optional<NativeBroadcastJoin> broadcast_;
};

// Add application identities only after the entire read contract passes.
std::shared_ptr<NativeJobCompilation> capture_fragment_job_metadata(
    const CompiledQuery &, const std::shared_ptr<NativeSparkContext> &, std::vector<NativeCompiledStage>);

} // namespace fragment_job_detail
} // namespace lemo
