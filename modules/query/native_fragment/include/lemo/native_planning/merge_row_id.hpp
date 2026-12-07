#pragma once

#include <duckdb/planner/column_binding.hpp>
#include <duckdb/planner/expression.hpp>

namespace duckdb { class Connection; }

namespace lemo {

// The ordinal is supplied by a native row_number window local to one Task.
// The partition operand is authenticated and replaced from the actual RDD
// occurrence during Worker restoration.
duckdb::unique_ptr<duckdb::Expression> bind_merge_target_row_id(duckdb::Connection &, duckdb::ColumnBinding ordinal);

} // namespace lemo
