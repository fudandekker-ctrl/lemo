#pragma once
#include "cspark/native_planning/stage.hpp"
#include "cspark/plan/bound_plan.hpp"
namespace cspark::native_query_detail {
duckdb::unique_ptr<duckdb::QueryNode> build_query(duckdb::Connection &,const BoundPlan &);
std::vector<NativeSourceFiles> bind_sources(duckdb::Connection &,const BoundPlan &,const TableCatalog &);
}
