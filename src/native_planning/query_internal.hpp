#pragma once
#include "cspark/native_planning/fragment.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/native_planning/query.hpp"
namespace cspark::native_query_detail {
// Shared admission only. No old physical decisions or Stage construction.
struct AdmittedNativeSql {
    duckdb::unique_ptr<duckdb::SQLStatement> statement;
    std::vector<std::string> sources;
};
AdmittedNativeSql admit_physical_sql(const std::string &, const TableCatalog &);
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const BoundPlan &);
std::vector<NativeTaskSource> bind_sources(duckdb::Connection &,const BoundPlan &,const TableCatalog &,const NativePlanningOptions & = {});
NativeTaskSource register_source(duckdb::Connection &,NativeTaskSource,const TableDefinition &,const NativePlanningOptions &);
duckdb::shared_ptr<duckdb::Relation> logical_source(duckdb::Connection &,uint32_t);
}
