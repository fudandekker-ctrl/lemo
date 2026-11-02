#include "cspark/optimizer/physical.hpp"

namespace cspark::physical {
PhysicalExchangeReusePlan select_physical_exchange_reuse(const PreparedPhysicalPlan &prepared,
        const PartitionedPhysicalPlan &partitioned, const ExchangeReuseAnalysis &proof,
        const ExchangeReuseProofVerifier &verify) {
    validate_physical_exchange_reuse_analysis(prepared,partitioned,proof,verify);
    PhysicalExchangeReusePlan selected(proof);
    for(const auto &candidate:proof.candidates)selected.references_.emplace(candidate.requested,candidate.representative);
    return selected;
}
} // namespace cspark::physical
