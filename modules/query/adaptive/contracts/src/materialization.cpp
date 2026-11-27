#include "lemo/adaptive/materialization.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace lemo {
bool EmptyShuffleBuckets::contains(uint32_t port, uint32_t bucket) const {
    const auto found = ports_.find(port);
    return found != ports_.end() && bucket < found->second.buckets &&
        (found->second.words[bucket / 64] & (uint64_t{1} << (bucket % 64)));
}
void EmptyShuffleBuckets::validate_layout(const TaskSpec &spec, const ResultManifest &manifest) const {
    if (!(spec.identity == manifest.identity) || spec.table_output || manifest.table_output)
        throw std::invalid_argument("invalid compact Shuffle output identity");
    std::map<uint32_t, size_t> counts;
    size_t known_ports = 0;
    for (const auto &port : spec.output_ports) {
        const auto found = ports_.find(port.port);
        if (found == ports_.end()) continue;
        if (!partitioned_output(port.layout) || port.buckets <= 1 || port.buckets != found->second.buckets)
            throw std::invalid_argument("compact Shuffle output differs from planned buckets");
        counts.emplace(port.port, found->second.count);
        ++known_ports;
    }
    if (known_ports != ports_.size()) throw std::invalid_argument("unknown compact Shuffle output port");
    std::set<std::pair<uint32_t,uint32_t>> seen;
    for (const auto &file : manifest.outputs) {
        const auto port = std::find_if(spec.output_ports.begin(), spec.output_ports.end(),
            [&](const auto &entry) { return entry.port == file.port; });
        if (port == spec.output_ports.end() ||
            (partitioned_output(port->layout) ? file.partition >= port->buckets : file.partition != port->partition) ||
            contains(file.port, file.partition) || !seen.emplace(file.port, file.partition).second)
            throw std::invalid_argument("unexpected or duplicate compact Shuffle output");
        ++counts[file.port];
    }
    for (const auto &port : spec.output_ports)
        if (counts[port.port] != (partitioned_output(port.layout) ? port.buckets : 1))
            throw std::invalid_argument("incomplete compact Shuffle output");
}
const EmptyShuffleBuckets *MaterializedBlocks::empty_buckets(uint32_t task) const {
    const auto found = empty_.find(task);
    return found == empty_.end() ? nullptr : found->second.get();
}
bool MaterializedBlocks::is_empty(uint32_t task, uint32_t port, uint32_t bucket) const {
    const auto *empty = empty_buckets(task);
    return empty && empty->contains(port, bucket);
}
} // namespace lemo
