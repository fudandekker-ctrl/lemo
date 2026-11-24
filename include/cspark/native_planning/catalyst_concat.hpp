#pragma once
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include <duckdb.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::Concat> bind_native_concat(duckdb::Connection &,catalyst::Expression::Children,catalyst::NativeConcatKind=catalyst::NativeConcatKind::Operator);
duckdb::unique_ptr<duckdb::Expression> restore_native_concat(duckdb::Connection &,const catalyst::Concat &);
bool can_flatten_native_concat(const catalyst::Concat &,const catalyst::Concat &);
bool can_distribute_native_concat_cast(duckdb::Connection &,const catalyst::Concat &,const catalyst::Cast &,const catalyst::Concat &);
} // namespace cspark
