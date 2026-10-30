#pragma once
#include "../protocol/local_plan_wire.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/plan/source_binding.hpp"
namespace cspark::protobuf {
wire::SourceSnapshot to_wire(const SourceSnapshot &value);
SourceSnapshot from_wire(const wire::SourceSnapshot &value);
wire::TableDefinition to_wire(const TableDefinition &value);
TableDefinition from_wire(const wire::TableDefinition &value);
wire::NativeQuery to_wire(const NativeQuery &value);
NativeQuery from_wire(const wire::NativeQuery &value);
wire::SourceBinding to_wire(const SourceBinding &value);
SourceBinding from_wire(const wire::SourceBinding &value);
} // namespace cspark::protobuf
