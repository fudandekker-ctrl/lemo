#include "union_traversal_counter.hpp"
namespace lemo::test::union_walk {
bool enabled=false;
std::map<physical::NodeId,size_t> visits;
physical::NodeId record(physical::NodeId id) {
    if(enabled)++visits[id];
    return id;
}
}
// Instrument only this test host's copy of the actual RDD implementation.
// No production counter, callback or alternate partition decision is added.
#define node(...) node(lemo::test::union_walk::record(__VA_ARGS__))
#include "../../plan/src/physical_rdd.cpp"
#undef node
