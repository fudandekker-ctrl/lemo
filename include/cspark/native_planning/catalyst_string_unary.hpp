#pragma once
#include "cspark/catalyst/expressions/string_expressions.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::Length> bind_native_string_unary(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Length> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Length &);
execution::PlanningBorrow<const catalyst::BitLength> bind_native_string_unary(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::BitLength> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::BitLength &);
execution::PlanningBorrow<const catalyst::OctetLength> bind_native_string_unary(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::OctetLength> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::OctetLength &);
execution::PlanningBorrow<const catalyst::Ascii> bind_native_string_unary(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Ascii> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Ascii &);
execution::PlanningBorrow<const catalyst::Chr> bind_native_string_unary(duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Chr> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_unary(duckdb::Connection &, const catalyst::Chr &);
} // namespace cspark
