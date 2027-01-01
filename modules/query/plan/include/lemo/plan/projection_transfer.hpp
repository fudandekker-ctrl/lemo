#pragma once
#include "lemo/plan/logical.hpp"
#include <memory>
#include <utility>

namespace duckdb { class LogicalOperator; }
namespace lemo {
struct DuckDBProjection;
// All references expire with the frontend Binder.
struct BoundProjectionView {
    // The exporter may temporarily substitute the scan during serialization.
    duckdb::LogicalOperator &plan;
    const std::string &environment;
    const DuckDBProjection &projection;
    const BoundRelation &source;
    const LogicalSchema &output;
    bool explain;
};

class ProjectionTickets;

// Only the Master ticket verifier can introduce serialized bytes into
// native planning. The source is from the original authorized ReadContext.
class VerifiedProjection final {
public:
    bool explain() const { return explain_; }
    const BoundRelation &source() const { return source_; }
    const LogicalSchema &output() const { return output_; }
    const std::string &environment() const { return environment_; }
    const std::string &plan() const { return plan_; }
private:
    friend class ProjectionTickets;
    VerifiedProjection(bool explain, BoundRelation source, LogicalSchema output, std::string environment, std::string plan)
        : explain_(explain), source_(std::move(source)), output_(std::move(output)), environment_(std::move(environment)),
          plan_(std::move(plan)) {}
    bool explain_;
    BoundRelation source_;
    LogicalSchema output_;
    std::string environment_, plan_;
};
} // namespace lemo
