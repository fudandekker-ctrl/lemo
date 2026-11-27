#pragma once
#include "lemo/native_planning/detail/runtime_functions.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include <duckdb/parser/tableref.hpp>
namespace lemo::native_query_detail {
// Binder-only row token for a zero-column projection; never a public field.
inline constexpr const char *zero_width_analysis_column="__cspark_zero_width_analysis";
// Ingress expression translation only: no query binding or relational rewrites.
duckdb::unique_ptr<duckdb::ParsedExpression> scalar_expression(const Expression &);
duckdb::unique_ptr<duckdb::ParsedExpression> partition_literal_expression(const Expression &);
bool public_integer_sum_projection(const Expression &, const NativeQueryBlock &);
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const NativeQuery &);
std::vector<NativeTaskSource> bind_sources(duckdb::Connection &,const NativeQuery &,const TableCatalog &,const NativePlanningOptions & = {});
NativeTaskSource register_source(duckdb::Connection &,NativeTaskSource,const TableDefinition &,const NativePlanningOptions &);
// Fresh parsed reference; source metadata belongs to the current connection.
duckdb::unique_ptr<duckdb::TableRef> logical_source(duckdb::Connection &,uint32_t);
}
