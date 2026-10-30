#pragma once
#include "cspark/native_planning/stage.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/native_planning/query.hpp"
namespace cspark::native_query_detail {
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const NativeQuery &);
std::vector<NativeSourceFiles> bind_sources(duckdb::Connection &,const NativeQuery &,const TableCatalog &,const NativePlanningOptions & = {});
NativeTaskSource register_source(duckdb::Connection &,NativeTaskSource,const TableDefinition &,const NativePlanningOptions &);
duckdb::shared_ptr<duckdb::Relation> logical_source(duckdb::Connection &,uint32_t);
void partition_source(NativeSourceFiles &,const TableDefinition &,const NativePlanningOptions &);
ExecutionPlan finish_query(duckdb::Connection &,NativeLogicalPlan &,const std::vector<NativeSourceFiles> &,
    const Schema &,uint32_t,const std::vector<SourceSnapshot> &,bool,const std::string &,const NativeQuery *,JoinStrategy,const NativeJoinSelector &);
}
