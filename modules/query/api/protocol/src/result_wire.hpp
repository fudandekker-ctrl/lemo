#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "../../../../foundation/transport/src/value_wire.hpp"
#include "lemo/protocol/result_batch.hpp"
#include "lemo/protocol/query_status.hpp"
#include "lemo/protocol/write_result.hpp"
#include <transport.pb.h>
namespace lemo::protobuf {
wire::ResultDescriptor to_wire(const ResultDescriptor &value);
ResultDescriptor from_wire(const wire::ResultDescriptor &value);
wire::ResultRow to_wire(const ResultRow &value);
wire::ResultBatch to_wire(const ResultBatch &value);
// Check the wire envelope and row widths without constructing owned cells.
void validate_result_batch(const wire::ResultBatch &value, const ResultLimits &limits);
ResultBatch from_wire(const wire::ResultBatch &value, const ResultLimits &limits);
wire::QueryStatus to_wire(const QueryStatus &value);
QueryStatus from_wire(const wire::QueryStatus &value);
wire::WriteResult to_wire(const WriteResult &value);
WriteResult from_wire(const wire::WriteResult &value);
}
