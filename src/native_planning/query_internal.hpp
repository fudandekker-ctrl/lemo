#pragma once
#include "cspark/native_planning/fragment.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/native_planning/query.hpp"
#include <duckdb/parser/tableref.hpp>
namespace cspark::native_query_detail {
void register_public_sum_result(duckdb::Connection &);
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const NativeQuery &);
std::vector<NativeTaskSource> bind_sources(duckdb::Connection &,const NativeQuery &,const TableCatalog &,const NativePlanningOptions & = {});
NativeTaskSource register_source(duckdb::Connection &,NativeTaskSource,const TableDefinition &,const NativePlanningOptions &);
// Fresh parsed reference; source metadata belongs to the current connection.
duckdb::unique_ptr<duckdb::TableRef> logical_source(duckdb::Connection &,uint32_t);
}
