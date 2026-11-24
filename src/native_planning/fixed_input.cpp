#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/plan/source_inputs.hpp"
namespace cspark {
NativeFileInput NativeFixedInputUris::resolve_locations(const LocationResolver &resolve) const {
    if (!resolve) throw std::invalid_argument("fixed input requires its location resolver");
    auto result = input_;
    for (auto &location : result.locations) {
        location = resolve(location);
        if (location.empty()) throw std::invalid_argument("selected native input resolved to an empty location");
    }
    return result;
}
NativeFixedInputUris native_fixed_uri_input(const NativeFixedInputPartition &partition, uint32_t native_port) {
    const auto &owner = *partition.input();
    std::vector<PlanInput> inputs;
    std::vector<PlanInputPort> ports;
    physical::append_fixed_source_inputs(inputs, ports, {owner.ranges(), owner.definition().empty_source},
        partition.partition(), owner.definition().parquet_read_schema, native_port);
    NativeFileInput result; result.port = native_port;
    result.parquet_read_schema = owner.definition().parquet_read_schema;
    for (auto index : ports.front().inputs) if (!inputs[index].empty) {
        result.locations.push_back(inputs[index].uri);
        result.ranges.push_back(inputs[index].range);
    }
    result.empty = result.locations.empty();
    return NativeFixedInputUris(std::move(result));
}
} // namespace cspark
