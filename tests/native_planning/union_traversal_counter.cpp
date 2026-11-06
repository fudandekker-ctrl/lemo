#include "union_traversal_counter.hpp"
namespace cspark::test::union_walk {
bool enabled=false;
std::map<physical::NodeId,size_t> visits;
physical::NodeId record(physical::NodeId id) {
    if(enabled)++visits[id];
    return id;
}
}
// Instrument only this test host's copy of the actual RDD implementation.
// No production counter, callback or alternate partition decision is added.
#define node(...) node(cspark::test::union_walk::record(__VA_ARGS__))
#include "../../src/plan/physical_rdd.cpp"
#undef node
