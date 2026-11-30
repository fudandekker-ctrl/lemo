#pragma once
#include "lemo/plan/native_query.hpp"
namespace duckdb { class Connection; }
namespace lemo::native_query_detail {
struct BoundSampleControls {
    double percentage;
    std::optional<uint64_t> seed;
};
// Binder-only evaluation of independent constants. Never draws a random seed.
BoundSampleControls bind_sample_controls(duckdb::Connection &,const NativeQuerySample &);
}
