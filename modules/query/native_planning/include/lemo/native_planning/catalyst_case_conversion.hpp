#pragma once
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include <duckdb.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::CaseConversionExpression> bind_native_case_conversion(duckdb::Connection &,catalyst::CaseConversionKind,catalyst::Expression::Ptr);
duckdb::unique_ptr<duckdb::Expression> restore_native_case_conversion(duckdb::Connection &,const catalyst::CaseConversionExpression &);
bool can_collapse_native_case_conversion(const catalyst::CaseConversionExpression &,const catalyst::CaseConversionExpression &);
} // namespace lemo
