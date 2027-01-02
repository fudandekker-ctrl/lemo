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
    const BoundRelation *right = nullptr;
};

class ProjectionTickets;

// Only the Master ticket verifier can introduce serialized bytes into
// native planning. The source is from the original authorized ReadContext.
class VerifiedProjection final {
public:
    bool shared_join_allowed() const { return shared_join_allowed_; }
    bool explain() const { return explain_; }
    const BoundRelation &source() const { return sources_.front(); }
    const BoundRelation *right() const { return sources_.size() == 2 ? &sources_.back() : nullptr; }
    const LogicalSchema &output() const { return output_; }
    const std::string &environment() const { return environment_; }
    const std::string &plan() const { return plan_; }
private:
    friend class ProjectionTickets;
    VerifiedProjection(bool explain, bool shared_join_allowed, std::vector<BoundRelation> sources,
            LogicalSchema output, std::string environment, std::string plan)
        : explain_(explain), shared_join_allowed_(shared_join_allowed), sources_(std::move(sources)),
          output_(std::move(output)), environment_(std::move(environment)), plan_(std::move(plan)) {}
    bool explain_, shared_join_allowed_;
    std::vector<BoundRelation> sources_;
    LogicalSchema output_;
    std::string environment_, plan_;
};
} // namespace lemo
