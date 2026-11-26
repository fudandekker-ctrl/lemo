#include "lemo/common/wire_namespace.hpp"
#pragma once
#include <transport.pb.h>
#include "../../protocol/src/worker_wire.hpp"
#include "../../../foundation/transport/src/detail.hpp"
namespace lemo::worker_detail {
// Build the owned wire Manifest once. Reserve an upper bound for one SHA256
// field per output and the envelope/observation fields before filesystem work.
inline wire::TaskResultMetadata task_result_header(const ResultManifest &manifest) {
    wire::TaskResultMetadata reply;*reply.mutable_result()=protobuf::to_wire(manifest);
    if(reply.result().ByteSizeLong()+manifest.outputs.size()*68+32>transport_detail::metadata_limit) {
        reply.Clear();reply.set_use_legacy(true);
    }
    return reply;
}
}
