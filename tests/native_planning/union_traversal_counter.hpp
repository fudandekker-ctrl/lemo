#pragma once
#include "cspark/plan/rdd.hpp"
namespace cspark::test::union_walk {
extern bool enabled;
extern std::map<physical::NodeId,size_t> visits;
physical::NodeId record(physical::NodeId);
}
