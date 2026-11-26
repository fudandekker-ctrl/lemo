#pragma once
#include <cstdint>
#include <memory>
#include <vector>
namespace lemo {
struct CompiledQuery;
struct NativeJobCompilation;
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
