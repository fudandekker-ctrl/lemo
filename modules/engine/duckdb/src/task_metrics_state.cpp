#include "lemo/common/task_metrics_state.hpp"
#include <duckdb.hpp>
namespace lemo {
struct NativeMetricsStateData::Impl { std::shared_ptr<const duckdb::DataChunk> value; };
std::shared_ptr<const NativeMetricsStateData> NativeMetricsStateData::copy(const duckdb::DataChunk &batch) {
    auto data = std::make_shared<duckdb::DataChunk>();
    data->Initialize(duckdb::Allocator::DefaultAllocator(), batch.GetTypes()); batch.Copy(*data, 0);
    auto state = std::make_shared<Impl>(); state->value = std::move(data);
    return std::shared_ptr<const NativeMetricsStateData>(new NativeMetricsStateData(std::move(state)));
}
const duckdb::DataChunk &NativeMetricsStateData::batch() const { return *impl_->value; }
} // namespace lemo
