// C++ adaptation of Spark 4.0.1 AQEPropagateEmptyRelation.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/optimizer/propagate_empty_relation.hpp"
#include "cspark/execution/adaptive/broadcast_query_stage_exec.hpp"
namespace cspark::execution::adaptive {
class AQEPropagateEmptyRelation final : public catalyst::PropagateEmptyRelationBase {
public:
    // Optional native broadcast fact adapter. No JVM HashedRelation, row state
    // or arbitrary native callback enters the planning graph. Without this
    // fact provider the NAAJ-specific optional rewrite stays disabled.
    using AllNullKeys = catalyst::PlanningClosure<bool(PlanningBorrow<const BroadcastQueryStageExec>)>;
private:
    using StoredFact = catalyst::FieldCodec<AllNullKeys>::Stored;
    struct GCArgs { BaseGCArgs base; std::tuple<StoredFact, bool> fields; };
    friend struct catalyst::NodeFactory<AQEPropagateEmptyRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, AllNullKeys = {}, bool optimize_null_aware_anti_join = true,
        catalyst::CastSupport::CastFactory = {}, catalyst::AliasProjectionOptions = {});
public:
    AQEPropagateEmptyRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PropagateEmptyRelationBase(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { PropagateEmptyRelationBase::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool is_empty(const Ptr &) const override;
    bool non_empty(const Ptr &) const override;
    Ptr empty(const Ptr &) const override;
    bool user_specified_repartition(const Ptr &) const override;
    bool can_execute_without_join(const Ptr &) const override;
    Ptr apply_internal(const Ptr &) const override;
private:
    std::optional<catalyst::BigInt> estimated_rows(const Ptr &) const;
    bool all_null_keys(const Ptr &) const;
    catalyst::PlanningFields<StoredFact, bool> fields_;
};
} // namespace cspark::execution::adaptive
