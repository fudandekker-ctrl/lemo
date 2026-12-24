#include "lemo/plan/source_inputs.hpp"
#include <filesystem>

namespace lemo::physical {
std::string fixed_source_uri(const std::string &location) {
    return location.find("://") == std::string::npos ?
        "file://" + std::filesystem::absolute(location).lexically_normal().string() : location;
}

void append_fixed_source_inputs(std::vector<PlanInput> &inputs, std::vector<PlanInputPort> &ports,
        SourcePartitionDomain source, const PhysicalSourcePartition &split,
        const StorageSchema &parquet_read_schema, uint32_t native_port) {
    PlanInputPort read; read.port = native_port; read.kind = PartitionReadKind::Source;
    for (const auto &slice : split.slices) {
        const auto &fixed = source.ranges.at(slice.range);
        PlanInput input;input.parquet_read_schema=parquet_read_schema;
        input.uri = fixed_source_uri(fixed.location);
        const auto range = slice.rows ? slice.rows : fixed.rows;
        if (range) input.range = ParquetReadRange{range->begin, range->end};
        read.inputs.push_back(static_cast<uint32_t>(inputs.size())); inputs.push_back(std::move(input));
    }
    if (source.empty) {
        PlanInput input; input.empty = true;input.parquet_read_schema=parquet_read_schema;
        read.inputs.push_back(static_cast<uint32_t>(inputs.size())); inputs.push_back(std::move(input));
    }
    ports.push_back(std::move(read));
}
} // namespace lemo::physical
