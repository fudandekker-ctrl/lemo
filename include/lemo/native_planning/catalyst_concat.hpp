#pragma once
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include <duckdb.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::Concat> bind_native_concat(duckdb::Connection &,catalyst::Expression::Children,catalyst::NativeConcatKind=catalyst::NativeConcatKind::Operator);
duckdb::unique_ptr<duckdb::Expression> restore_native_concat(duckdb::Connection &,const catalyst::Concat &);
bool can_flatten_native_concat(const catalyst::Concat &,const catalyst::Concat &);
bool can_distribute_native_concat_cast(duckdb::Connection &,const catalyst::Concat &,const catalyst::Cast &,const catalyst::Concat &);
} // namespace lemo
