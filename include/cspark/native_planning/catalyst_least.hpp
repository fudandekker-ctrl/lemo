#pragma once
#include "cspark/catalyst/expressions/least.hpp"
#include <duckdb.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::Least> bind_native_least(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Least> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_least(duckdb::Connection &, const catalyst::Least &);
} // namespace cspark
