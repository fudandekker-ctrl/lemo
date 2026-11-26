#pragma once
#include <cstdint>
#include <map>
#include <set>
namespace duckdb { class LogicalOperator; }
namespace lemo::native_query_detail {
enum class DemandKind { None, Prefix, Unknown, Complete };
struct EvaluationDemand {
    DemandKind kind = DemandKind::None;
    uint64_t rows = 0;
    bool finite_origin = false;
    bool may_skip = false;
};
struct EvaluationDemands {
    std::map<const duckdb::LogicalOperator *, EvaluationDemand> outputs;
    std::map<uint64_t, EvaluationDemand> shared;
    std::set<const duckdb::LogicalOperator *> closures;
};
} // namespace lemo::native_query_detail
