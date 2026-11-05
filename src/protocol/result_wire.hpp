#pragma once
#include "../transport/value_wire.hpp"
#include "cspark/protocol/result_batch.hpp"
#include "cspark/protocol/query_status.hpp"
#include "cspark/protocol/write_result.hpp"
#include <transport.pb.h>
namespace cspark::protobuf {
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
