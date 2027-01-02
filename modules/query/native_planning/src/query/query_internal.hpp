#pragma once
#include "lemo/native_planning/detail/runtime_functions.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include <duckdb/parser/tableref.hpp>
namespace lemo::native_query_detail {
// Binder-only row token for a zero-column projection; never a public field.
inline constexpr const char *zero_width_analysis_column="__lemo_zero_width_analysis";
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const NativeQuery &);
std::vector<NativeTaskSource> bind_sources(duckdb::Connection &,const NativeQuery &,const TableCatalog &,const NativePlanningOptions & = {});
// The typed projection declined before binding. Still reject broken pins and statistics.
void check_fixed_source(const BoundRelation &, const TableCatalog &);
// Fresh parsed reference; source metadata belongs to the current connection.
duckdb::unique_ptr<duckdb::TableRef> logical_source(duckdb::Connection &,uint32_t);
}
