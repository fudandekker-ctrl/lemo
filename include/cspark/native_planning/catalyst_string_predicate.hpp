#pragma once
#include "cspark/catalyst/expressions/string_expressions.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
execution::PlanningBorrow<const catalyst::StringPredicate> bind_native_string_predicate(
    duckdb::Connection &,const execution::PlanningBorrow<const catalyst::StringPredicate> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_string_predicate(duckdb::Connection &,const catalyst::StringPredicate &);
} // namespace cspark
