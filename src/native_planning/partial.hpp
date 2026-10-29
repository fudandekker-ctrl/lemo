#pragma once
#include "cspark/native_planning/stage.hpp"
namespace cspark {
std::optional<ExecutionPlan> try_native_partial_aggregate(duckdb::Connection &owner,
    const NativeLogicalPlan &plan,const std::vector<NativeSourceFiles> &sources,Schema output,uint32_t buckets,JoinStrategy strategy,const NativeJoinSelector &join_selector);
}
