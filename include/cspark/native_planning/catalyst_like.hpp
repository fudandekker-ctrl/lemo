#pragma once
#include "cspark/catalyst/expressions/regexp_expressions.hpp"
#include "cspark/duckdb/semantic.hpp"
namespace cspark {
execution::PlanningBorrow<const catalyst::Like> bind_native_like(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Like> &);
execution::PlanningBorrow<const catalyst::MultiLikeBase> bind_native_multi_like(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::MultiLikeBase> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_like(duckdb::Connection &, const catalyst::Like &);
duckdb::unique_ptr<duckdb::Expression> restore_native_multi_like(duckdb::Connection &, const catalyst::MultiLikeBase &);
} // namespace cspark
