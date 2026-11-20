#pragma once
#include "lemo/plan/rdd.hpp"
namespace lemo::test::union_walk {
extern bool enabled;
extern std::map<physical::NodeId,size_t> visits;
physical::NodeId record(physical::NodeId);
}
