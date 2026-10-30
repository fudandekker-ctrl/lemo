#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <vector>
#include <utility>
#include "cspark/master/relational_statistics.hpp"

namespace cspark {
enum class CostUnit { EstimatedTransferBytes, EstimatedIntermediateBytes };
enum class CostReason {
    NotCompared, Disabled, ExplicitStrategy, UnsupportedOperator, UnsupportedKeys,
    MissingRows, UpperBoundRows, MissingLogicalBytes, MissingRowBound, RowLimit,
    PayloadLimit, ReplicationLimit, VariableWidth, BuildSide, NoStrictSaving,
    Selected, SearchBoundary, UnsafeRegion, CoveredByParent, TooFewRelations,
    NoConnectedPlan, CostOverflow, CandidateInvalid
};
inline const char *cost_reason_name(CostReason reason) {
    switch(reason) {
#define CSPARK_COST_REASON(value,name) case CostReason::value:return name;
    CSPARK_COST_REASON(NotCompared,"not-compared") CSPARK_COST_REASON(Disabled,"disabled")
    CSPARK_COST_REASON(ExplicitStrategy,"explicit-strategy") CSPARK_COST_REASON(UnsupportedOperator,"unsupported-operator")
    CSPARK_COST_REASON(UnsupportedKeys,"unsupported-keys") CSPARK_COST_REASON(MissingRows,"missing-rows")
    CSPARK_COST_REASON(UpperBoundRows,"upper-bound-rows") CSPARK_COST_REASON(MissingLogicalBytes,"missing-logical-bytes")
    CSPARK_COST_REASON(MissingRowBound,"missing-row-bound") CSPARK_COST_REASON(RowLimit,"row-limit")
    CSPARK_COST_REASON(PayloadLimit,"payload-limit") CSPARK_COST_REASON(ReplicationLimit,"replication-limit")
    CSPARK_COST_REASON(VariableWidth,"variable-width") CSPARK_COST_REASON(BuildSide,"build-side")
    CSPARK_COST_REASON(NoStrictSaving,"no-strict-saving") CSPARK_COST_REASON(Selected,"selected")
    CSPARK_COST_REASON(SearchBoundary,"search-boundary") CSPARK_COST_REASON(UnsafeRegion,"unsafe-region")
    CSPARK_COST_REASON(CoveredByParent,"covered-by-parent") CSPARK_COST_REASON(TooFewRelations,"too-few-relations")
    CSPARK_COST_REASON(NoConnectedPlan,"no-connected-plan") CSPARK_COST_REASON(CostOverflow,"cost-overflow")
    CSPARK_COST_REASON(CandidateInvalid,"candidate-invalid")
#undef CSPARK_COST_REASON
    }
    return "invalid";
}
struct CostCandidateDiagnostic {
    std::string candidate;
    std::optional<uint32_t> build_side;
    bool legal = true, eligible = false, selected = false;
    CostReason reason = CostReason::NotCompared;
    std::optional<long double> estimated_cost = {};
};
struct CostInputDiagnostic {
    std::optional<uint32_t> node;
    CountEstimate rows, logical_bytes;
    std::optional<uint64_t> rows_upper_bound;
    std::optional<bool> hash_satisfied;
};
struct CostDecisionDiagnostic {
    uint32_t node = 0, pass = 0, rewrite_index = 0;
    std::string scope, model;
    CostUnit unit = CostUnit::EstimatedTransferBytes;
    CostReason reason = CostReason::NotCompared;
    std::optional<uint32_t> evidence_side;
    std::vector<CostCandidateDiagnostic> candidates;
    std::vector<CostInputDiagnostic> inputs;
    uint32_t relations = 0, states = 0, attempts = 0;
    uint32_t disconnected = 0, uncosted = 0, overflowed = 0;
    std::vector<uint32_t> selected_order;
    std::string boundary_detail; // Only existing internal limit messages; bounded on insertion.
};
struct CostDiagnostics {
    uint32_t limit = 256;
    uint64_t omitted = 0;
    std::vector<CostDecisionDiagnostic> decisions;
};
// Observation budget only. The caller still performs the complete decision.
inline CostDecisionDiagnostic *record_cost_decision(CostDiagnostics &log, CostDecisionDiagnostic decision) {
    if(log.decisions.size()>=log.limit) {++log.omitted;return nullptr;}
    if(decision.boundary_detail.size()>160)decision.boundary_detail.resize(160);
    log.decisions.push_back(std::move(decision));return &log.decisions.back();
}
} // namespace cspark
