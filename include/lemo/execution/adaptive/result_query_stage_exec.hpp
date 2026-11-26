// C++ adaptation of Spark 4.0.1 QueryStageExec.scala:285-314,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::execution::adaptive {
class ResultQueryStageExec final : public QueryStageExec {
public:
    // Owner-local submission callback only. It dispatches execution work and
    // returns its actual managed Future; it must not block this owner.
    using Handler = catalyst::PlanningClosure<MaterializationFuture(SparkPlan::Ptr)>;
private:
    using StoredHandler = catalyst::FieldCodec<Handler>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredHandler> fields; };
    friend struct catalyst::NodeFactory<ResultQueryStageExec>;
    static GCArgs prepare(PlanningOwnerAccess &, int32_t, Ptr, Handler);
public:
    ResultQueryStageExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : QueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void reset_metrics() const override { plan()->reset_metrics(); }
    catalyst::Statistics get_runtime_statistics() const override { return catalyst::Statistics::dummy(); }
    std::string node_name() const override { return "ResultQueryStage"; }
    void Trace(cppgc::Visitor *visitor) const override { QueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    MaterializationFuture do_materialize() const override { return handler()(plan()); }
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    friend class AdaptiveSparkPlanExec;
    // Source withFinalPlanUpdate consumes resultOption and clears its Stage
    // reference. Exchange publications must never be cleared by this action.
    NativeMaterializationResult take_result() const { return publication()->take_result(); }
    Handler handler() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredHandler>::read(access, fields_.get<0>());
    }
    catalyst::PlanningFields<StoredHandler> fields_;
};
// Explicit external event/controller handle, never stored in a managed field.
// Its private construction binds the exact stage to the Future returned by this
// invocation, so publication cannot be redirected to another handler/stage.
class ResultQueryStageSubmission final {
    struct Envelope;
public:
    ResultQueryStageSubmission() = default;
    static ResultQueryStageSubmission start(PlanningOwnerAccess &, PlanningBorrow<const ResultQueryStageExec>);
    bool valid() const noexcept { return bool(envelope_); }
    MaterializationHandle future() const;
    // AQE event owner invokes this after observing readiness. No job submission
    // or blocking wait occurs here; only this submission's actual result/error
    // enters the original Stage publication cells.
    void publish() const;
private:
    explicit ResultQueryStageSubmission(std::shared_ptr<Envelope> value) : envelope_(std::move(value)) {}
    std::shared_ptr<Envelope> envelope_;
};
} // namespace lemo::execution::adaptive
