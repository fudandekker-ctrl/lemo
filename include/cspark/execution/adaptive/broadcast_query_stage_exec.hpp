// C++ adaptation of Spark 4.0.1 QueryStageExec.scala:223-249,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/execution/adaptive/query_stage_exec.hpp"
#include "cspark/execution/exchange/broadcast_exchange_exec.hpp"
namespace cspark::execution::adaptive {
class BroadcastExchangeRuntime {
public:
    using BroadcastPtr = PlanningBorrow<const exchange::BroadcastExchangeLike>;
    virtual ~BroadcastExchangeRuntime() = default;
    virtual NativeMaterializationSignal signal() const = 0;
    virtual NativeMaterializationSignal submit_broadcast_job(const BroadcastPtr &) = 0;
    virtual void cancel_broadcast_job(const BroadcastPtr &, const std::string &) = 0;
    virtual catalyst::Statistics runtime_statistics(const BroadcastPtr &) const = 0;
};
class NativeBroadcastRuntime final {
public:
    template<class T> static NativeBroadcastRuntime make(catalyst::QualifiedNative<std::shared_ptr<T>> value) {
        static_assert(std::is_base_of_v<BroadcastExchangeRuntime, T>, "native Broadcast provider role mismatch");
        if (!value.get()) throw std::invalid_argument("BroadcastQueryStage requires its execution-local runtime");
        return NativeBroadcastRuntime(value.get());
    }
    const std::shared_ptr<BroadcastExchangeRuntime> &get() const { return value_; }
private:
    explicit NativeBroadcastRuntime(std::shared_ptr<BroadcastExchangeRuntime> value) noexcept : value_(std::move(value)) {}
    std::shared_ptr<BroadcastExchangeRuntime> value_;
};
class BroadcastQueryStageExec final : public ExchangeQueryStageExec {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const exchange::BroadcastExchangeLike>,
        catalyst::QualifiedNative<NativeBroadcastRuntime>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<BroadcastQueryStageExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr, Ptr, NativeBroadcastRuntime,
        MaterializationOutcome::Ptr, MaterializationPublication::Ptr = {});
public:
    BroadcastQueryStageExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    BroadcastExchangeRuntime::BroadcastPtr broadcast() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<BroadcastExchangeRuntime> &runtime() const { return fields_.get<1>().get().get(); }
    catalyst::Statistics get_runtime_statistics() const override;
    PlanningBorrow<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const override;
    std::string node_name() const override { return "BroadcastQueryStage"; }
    void Trace(cppgc::Visitor *visitor) const override { ExchangeQueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    MaterializationFuture do_materialize() const override;
    void do_cancel(const std::string &) const override;
    Ptr copy_with_children(Children) const override;
private:
    const NativeBroadcastRuntime &native_runtime() const { return fields_.get<1>().get(); }
    catalyst::PlanningFields<cppgc::Member<const exchange::BroadcastExchangeLike>,
        catalyst::QualifiedNative<NativeBroadcastRuntime>> fields_;
};
// Invoked by the AQE event owner after the source settles its managed outcome.
class BroadcastQueryStageCompletion final {
public:
    static void success(const BroadcastQueryStageExec &, NativeMaterializationResult);
    static void failure(const BroadcastQueryStageExec &, catalyst::PlanningFailure::Ptr);
    static void failure(const BroadcastQueryStageExec &, std::exception_ptr);
};
} // namespace cspark::execution::adaptive
namespace cspark::catalyst {
template<> struct NativeQualification<execution::adaptive::NativeBroadcastRuntime> {
    static execution::adaptive::NativeBroadcastRuntime prepare(execution::adaptive::NativeBroadcastRuntime value) { return value; }
    static void validate(const execution::adaptive::NativeBroadcastRuntime &value) {
        if (!value.get()) throw std::invalid_argument("invalid native Broadcast runtime witness");
    }
};
}
