#include "cspark/execution/adaptive/result_query_stage_exec.hpp"
namespace cspark::execution::adaptive {
ResultQueryStageExec::GCArgs ResultQueryStageExec::prepare(PlanningOwnerAccess &access,
        int32_t id, Ptr plan, Handler handler) {
    if (!handler) throw std::invalid_argument("ResultQueryStage requires its actual resultHandler");
    auto stored = catalyst::FieldCodec<Handler>::store(access, handler);
    return {prepare_handler_stage(access, id, plan, "ResultQueryStageExec"), {std::move(stored)}};
}
SparkPlan::Ptr ResultQueryStageExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ResultQueryStage remains a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ResultQueryStageExec>::make(access, id(), plan(), handler());
}
bool ResultQueryStageExec::same_parameters(const SparkPlan &other) const {
    auto access = catalyst::CurrentAccess::get();
    return QueryStageExec::same_parameters(other) && access.same_identity(handler().state(),
        static_cast<const ResultQueryStageExec &>(other).handler().state());
}
size_t ResultQueryStageExec::parameter_hash() const {
    auto access = catalyst::CurrentAccess::get();
    return QueryStageExec::parameter_hash() * 31U + access.identity_hash(handler().state());
}
struct ResultQueryStageSubmission::Envelope {
    PlanningDispatcher owner;
    PlanningRoot<const ResultQueryStageExec> stage;
    MaterializationHandle future;
};
ResultQueryStageSubmission ResultQueryStageSubmission::start(PlanningOwnerAccess &access,
        PlanningBorrow<const ResultQueryStageExec> stage) {
    if (!stage) throw std::invalid_argument("Result submission requires its actual stage");
    (void)access.member(stage);
    const auto future = stage->materialize();
    auto handle = MaterializationHandle::export_handle(access, future.outcome());
    auto root = access.export_root(stage);
    return ResultQueryStageSubmission(std::make_shared<Envelope>(Envelope{
        access.dispatcher(), std::move(root), std::move(handle)}));
}
MaterializationHandle ResultQueryStageSubmission::future() const {
    if (!envelope_) throw std::logic_error("empty Result query stage submission");
    return envelope_->future;
}
void ResultQueryStageSubmission::publish() const {
    if (!envelope_) throw std::logic_error("empty Result query stage submission");
    const auto envelope = envelope_;
    envelope->owner.invoke([envelope](PlanningOwnerAccess &access) {
        const auto stage = access.borrow(envelope->stage);
        const auto future = envelope->future.owner_future(access);
        if (!future.ready()) throw std::logic_error("Result query stage submission is pending");
        if (const auto failure = future.outcome()->failure()) {
            if (stage->is_materialized()) throw std::logic_error("materialized Result query stage cannot accept failure");
            if (const auto previous = stage->error()) {
                if (previous != failure) throw std::logic_error("Result query stage failure conflicts with publication");
            } else stage->publish_error(failure);
        } else {
            if (stage->has_failed()) throw std::logic_error("failed Result query stage cannot accept success");
            const auto result = future.get_ready();
            if (stage->is_materialized()) {
                if (!stage->publication()->result().same_instance(result))
                    throw std::logic_error("Result query stage success conflicts with publication");
            } else stage->publish_result(result);
        }
    });
}
} // namespace cspark::execution::adaptive
