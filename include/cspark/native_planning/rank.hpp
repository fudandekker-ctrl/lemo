#pragma once
#include "cspark/native_planning/fragment.hpp"
namespace cspark {
// Fixed native metadata/ranking AST, never a reconstruction of business SQL.
NativeLogicalPlan native_rank_plan(duckdb::Connection &,const NativeRankContract &,
                                  const std::vector<NativeFragmentSource> &);
}
