#pragma once

#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"
#include <functional>
#include <optional>

namespace duckdb { class LogicalOperator; }
namespace lemo { struct DuckDBProjection; }

namespace lemo::duckdb_frontend {
struct PreparedRead {
    NativeQuery query;
    LogicalSchema output;
    bool explain = false;
};
using ResolveSources = std::function<std::vector<SourceBinding>(const std::vector<std::string> &)>;
// Synchronous, in-process only. All references expire with the Binder.
// Decline before consuming anything to get the ordinary wire request from
// this same binding. An exception never triggers a second attempt.
struct ProjectionBinding {
    // The exporter may temporarily substitute the scan during serialization.
    duckdb::LogicalOperator &plan;
    const std::string &environment;
    const DuckDBProjection &projection;
    const BoundRelation &source;
    const LogicalSchema &output;
    bool explain;
};
using ConsumeProjection = std::function<bool(const ProjectionBinding &)>;
std::optional<PreparedRead> bind_read(const std::string &sql, const ResolveSources &resolve,
    const ConsumeProjection &consume, const std::string &managed_schema = {});
PreparedRead prepare_read(const std::string &sql, const ResolveSources &resolve, const std::string &managed_schema = {});
} // namespace lemo::duckdb_frontend
