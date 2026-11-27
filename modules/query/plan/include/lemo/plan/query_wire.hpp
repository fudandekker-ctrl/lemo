#include "lemo/common/wire_namespace.hpp"
#pragma once
#include "lemo/transport/value_wire.hpp"
#include <transport.pb.h>
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
namespace lemo::protobuf {
wire::SourceSnapshot to_wire(const SourceSnapshot &value);
SourceSnapshot from_wire(const wire::SourceSnapshot &value);
wire::NativeQuery to_wire(const NativeQuery &value);
NativeQuery from_wire(const wire::NativeQuery &value);
wire::SourceBinding to_wire(const SourceBinding &value);
SourceBinding from_wire(const wire::SourceBinding &value);
} // namespace lemo::protobuf
