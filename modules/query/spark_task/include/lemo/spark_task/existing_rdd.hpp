// Apache Spark 4.0.1 LogicalRDD/RDDScanExec input adaptation; Apache-2.0.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/existing_rdd_descriptions.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"

namespace lemo {
// A traced reference to an existing owner-local view. It creates no RDD id,
// partition, dependency, selected output or recovery state. The consumer still
// authenticates the actual Context/services, slots and physical guarantees.
class NativeExistingRDDDescription final : public execution::InternalRowRDDDescription {
    struct GCArgs { cppgc::Member<const NativeBatchPlanningRDD> input; };
    friend struct catalyst::NodeFactory<NativeExistingRDDDescription>;
    static GCArgs prepare(execution::PlanningOwnerAccess &access, NativeBatchPlanningRDD::Ptr input) {
        if (!input) throw std::invalid_argument("native ExistingRDD requires its actual planning RDD");
        return {access.member(input)};
    }
public:
    NativeExistingRDDDescription(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InternalRowRDDDescription(access), input_(args.input) {}
    NativeBatchPlanningRDD::Ptr input() const { return catalyst::CurrentAccess::get().local(input_); }
    std::optional<std::string> name() const override { return input()->core()->name(); }
    bool same_rdd(const InternalRowRDDDescription &other) const override {
        const auto *native = dynamic_cast<const NativeExistingRDDDescription *>(&other);
        return native && input()->core() == native->input()->core();
    }
    size_t rdd_hash() const override { return std::hash<const void *>{}(input()->core().get()); }
    void Trace(cppgc::Visitor *visitor) const override {
        InternalRowRDDDescription::Trace(visitor); visitor->Trace(input_);
    }
private:
    const cppgc::Member<const NativeBatchPlanningRDD> input_;
};
} // namespace lemo
