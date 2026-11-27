#pragma once
#include "lemo/catalyst/expressions/least.hpp"
#include <duckdb.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::Least> bind_native_least(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Least> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_least(duckdb::Connection &, const catalyst::Least &);
execution::PlanningBorrow<const catalyst::Greatest> bind_native_greatest(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Greatest> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_greatest(duckdb::Connection &, const catalyst::Greatest &);
} // namespace lemo
