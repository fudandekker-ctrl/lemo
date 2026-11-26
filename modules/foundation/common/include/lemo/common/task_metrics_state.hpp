#pragma once
#include <cstdint>
#include <memory>
#include <string>
namespace duckdb { class DataChunk; }
namespace lemo {
// Closed native batch ownership. Copying strips caller shared_ptr control
// blocks; this object has no callbacks, planning graph or Task back-reference.
class NativeMetricsStateData final {
public:
    static std::shared_ptr<const NativeMetricsStateData> copy(const duckdb::DataChunk &);
    const duckdb::DataChunk &batch() const;
private:
    struct Impl;
    explicit NativeMetricsStateData(std::shared_ptr<const Impl> value) : impl_(std::move(value)) {}
    std::shared_ptr<const Impl> impl_;
};
struct NativeTaskMetricContribution {
    int64_t accumulator = 0;
    std::string definition;
    std::shared_ptr<const NativeMetricsStateData> state; // Null means no input rows were observed.
};
} // namespace lemo
