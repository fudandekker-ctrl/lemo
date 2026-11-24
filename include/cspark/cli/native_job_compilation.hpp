#pragma once
#include <cstdint>
#include <memory>
#include <vector>
namespace cspark {
struct CompiledQuery;
struct NativeJobCompilation;
class NativeShuffledRDD;
namespace execution { class SQLExecutionRDD; }
// Compile-local actual source declarations. Strong RDD ownership ends when
// capture returns; none of these objects enter the immutable Job attachment.
struct NativeJobShuffleCapture {
    std::shared_ptr<NativeShuffledRDD> shuffle;
    uint32_t exchange = 0;
    // Same lowering decision used to emit the EP Exchange; no graph owner.
    bool hash_partitioned = false;
};
std::shared_ptr<const NativeJobCompilation> capture_native_job_compilation(
    const std::shared_ptr<execution::SQLExecutionRDD> &, const CompiledQuery &,
    const std::vector<NativeJobShuffleCapture> &);
} // namespace cspark
