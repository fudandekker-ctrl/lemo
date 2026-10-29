#pragma once
#include "cspark/native_planning/stage.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/native_planning/query.hpp"
namespace cspark::native_query_detail {
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const BoundPlan &);
std::vector<NativeSourceFiles> bind_sources(duckdb::Connection &,const BoundPlan &,const TableCatalog &,const NativePlanningOptions & = {});
void partition_source(NativeSourceFiles &,const TableDefinition &,const NativePlanningOptions &);
ExecutionPlan finish_query(duckdb::Connection &,NativeLogicalPlan &,const std::vector<NativeSourceFiles> &,
    const Schema &,uint32_t,const std::vector<SourceSnapshot> &,bool,const std::string &,const BoundPlan * = nullptr,JoinStrategy = JoinStrategy::Auto);
}
