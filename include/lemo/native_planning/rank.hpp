#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
namespace lemo {
// Fixed native metadata/ranking AST, never a reconstruction of business SQL.
NativeLogicalPlan native_rank_plan(duckdb::Connection &,const NativeRankContract &,
                                  const std::vector<NativeFragmentSource> &);
}
