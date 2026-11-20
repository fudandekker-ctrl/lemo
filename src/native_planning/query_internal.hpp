#pragma once
#include "lemo/native_planning/fragment.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/query.hpp"
#include <duckdb/parser/tableref.hpp>
namespace lemo::native_query_detail {
void register_public_sum_result(duckdb::Connection &);
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const NativeQuery &);
std::vector<NativeTaskSource> bind_sources(duckdb::Connection &,const NativeQuery &,const TableCatalog &,const NativePlanningOptions & = {});
NativeTaskSource register_source(duckdb::Connection &,NativeTaskSource,const TableDefinition &,const NativePlanningOptions &);
// Fresh parsed reference; source metadata belongs to the current connection.
duckdb::unique_ptr<duckdb::TableRef> logical_source(duckdb::Connection &,uint32_t);
}
