#pragma once

#include "lemo/native_planning/scalar_selection.hpp"

namespace duckdb { class Connection; }
namespace lemo {
namespace catalyst { class Expression; }
namespace binding_detail {
// These Catalyst nodes retain semantic arguments instead of a scalar
// definition. Resolve them through the same tables as the compiler.
std::optional<NativeScalarSelection> local_selection(duckdb::Connection &, const catalyst::Expression &);
std::optional<NativeScalarSelection> extremum_selection(duckdb::Connection &, const catalyst::Expression &);
} // namespace binding_detail
} // namespace lemo
