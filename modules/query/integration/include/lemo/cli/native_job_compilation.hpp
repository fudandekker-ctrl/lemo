#pragma once
#include <cstdint>
#include <memory>
#include <vector>
#include <map>
#include "lemo/plan/plan.hpp"
namespace lemo {
class SparkContext;
// Construction-local namespace for one SQL's actions. Exact source Shuffle
// identity and exact producer definitions are both required for reuse.
class NativeJobStageIds final {
public:
    void bind_context(std::shared_ptr<SparkContext>);
    uint32_t fresh_stage();
    uint32_t exchange(int32_t shuffle);
    uint32_t broadcast_exchange(int32_t build_rdd);
    uint32_t fresh_exchange();
    uint32_t producer(const std::vector<int32_t> &, const PlanStage &, const std::vector<int32_t> &broadcasts = {});
private:
    std::shared_ptr<SparkContext> context_;
    uint32_t next_stage_ = 1, next_exchange_ = 1;
    std::map<int32_t,uint32_t> exchanges_;
    std::map<int32_t,uint32_t> broadcasts_;
    std::map<std::pair<std::vector<int32_t>,std::vector<int32_t>>,std::vector<PlanStage>> producers_;
};
struct CompiledQuery;
struct NativeJobCompilation;
class NativeSparkContext;
// Writers arrive in producer-first order. Capture direct dependencies for
// each writer and the Result, retaining all original metric targets.
// The read application separately seals the fixed input and action identity.
std::shared_ptr<NativeJobCompilation> capture_fragment_job_metadata(
    const CompiledQuery &, const std::shared_ptr<NativeSparkContext> &, const std::vector<const PlanStage *> &writers);
// Inputs share a NativeJobStageIds namespace. Only the action-local source
// indices are renumbered; physical Stage, Exchange and Task identities stay put.
CompiledQuery compile_exchange_graph(std::vector<CompiledQuery>);
class NativeShuffledRDD;
class NativeCartesianMapRDD;
class NativeBatchRDD;
namespace execution { class SQLExecutionRDD; }
// Compile-local actual source declarations. Strong RDD ownership ends when
// capture returns; none of these objects enter the immutable Job attachment.
struct NativeJobShuffleCapture {
    std::shared_ptr<NativeShuffledRDD> shuffle;
    uint32_t exchange = 0;
    // Same lowering decision used to emit the EP Exchange; no graph owner.
    bool hash_partitioned = false;
    bool range_partitioned = false;
    std::shared_ptr<NativeCartesianMapRDD> cartesian_map;
    bool round_robin = false;
};
struct NativeJobBroadcastCapture {
    std::shared_ptr<NativeBatchRDD> build;
    uint32_t exchange = 0;
};
// Construction-local captures for a subsequent action on the same actual RDD.
// Never retained in a sealed execution artifact.
struct NativeJobCaptures {
    std::vector<NativeJobShuffleCapture> shuffles;
    std::vector<NativeJobBroadcastCapture> broadcasts;
};
std::shared_ptr<const NativeJobCompilation> capture_native_job_compilation(
    const std::shared_ptr<execution::SQLExecutionRDD> &, const CompiledQuery &,
    const std::vector<NativeJobShuffleCapture> &, const std::vector<NativeJobBroadcastCapture> & = {});
} // namespace lemo
