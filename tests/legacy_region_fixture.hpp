#pragma once
#include "cspark/protocol/native_fragment.hpp"
#include <iomanip>
#include <sstream>
#include <stdexcept>

namespace cspark::test {
// Historical wire only: deliberately bypass the new Region factory. Callers
// validate through production readers, including malformed compatibility cases.
inline NativeTaskFragment legacy_region_wire(const NativeTaskRegion &region,
        std::vector<NativeTaskSource> sources, unsigned version = 2) {
    if (region.nodes.empty() || !region.outputs.empty() || (version != 1 && version != 2))
        throw std::invalid_argument("invalid historical Region fixture");
    NativeTaskFragment fragment;
    fragment.format_version=26;fragment.engine_version="v2.0.0";
    fragment.build_id=native_fragment_build_id;fragment.sources=std::move(sources);
    fragment.output_schema=region.nodes.back().fragment.output_schema;
    std::ostringstream wire;wire << "CSPARK_REGION " << version << ' ' << region.nodes.size() << '\n';
    for (const auto &node : region.nodes) {
        if (version==1 && node.shared) throw std::invalid_argument("V1 has no shared bit");
        wire << "node " << node.identity << ' ';
        if (version==2) wire << node.shared << ' ';
        wire << std::quoted(encode_native_task_fragment(node.fragment)) << '\n';
        wire << "inputs " << node.inputs.size() << '\n';
        for (const auto &input : node.inputs)
            wire << input.port << ' ' << input.node << ' ' << input.external << ' '
                 << bool(input.read_group) << ' ' << input.read_group.value_or(0) << '\n';
    }
    fragment.payload=wire.str();return fragment;
}
} // namespace cspark::test
