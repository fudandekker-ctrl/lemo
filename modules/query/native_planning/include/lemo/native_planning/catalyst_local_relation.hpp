#pragma once
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
namespace lemo {
// A closed snapshot lease strips the caller's wrapper control block while
// sharing the exact immutable DuckDB collection and controlled Connection.
class NativeLocalRelationSnapshot final {
public:
    static NativeLocalRelationSnapshot acquire(std::shared_ptr<const NativeLocalRelationData> data) {
        if (!data || !data->has_controlled_native_owner())
            throw std::invalid_argument("planning LocalRelation requires its controlled native Connection");
        for (const auto &type : data->types()) catalyst::NativeQualification<duckdb::LogicalType>::validate(type);
        return NativeLocalRelationSnapshot(std::make_shared<NativeLocalRelationData>(*data));
    }
    const std::shared_ptr<const NativeLocalRelationData> &get() const noexcept { return data_; }
private:
    explicit NativeLocalRelationSnapshot(std::shared_ptr<const NativeLocalRelationData> data) noexcept
        : data_(std::move(data)) {}
    const std::shared_ptr<const NativeLocalRelationData> data_;
};
} // namespace lemo
namespace lemo::catalyst {
template<> struct NativeQualification<NativeLocalRelationSnapshot> {
    static NativeLocalRelationSnapshot prepare(NativeLocalRelationSnapshot value) { validate(value); return value; }
    static void validate(const NativeLocalRelationSnapshot &value) {
        if (!value.get() || !value.get()->has_controlled_native_owner())
            throw std::invalid_argument("invalid native LocalRelation snapshot lease");
    }
};
} // namespace lemo::catalyst
namespace lemo {
// Upper adapter: Catalyst remains absent from the native collection library.
execution::PlanningBorrow<const catalyst::LocalRelationData> catalyst_local_relation_data(
    std::shared_ptr<const NativeLocalRelationData>);
std::shared_ptr<const NativeLocalRelationData> native_local_relation_data(const catalyst::LocalRelationData &);
class NativeLocalRelationEvaluator final : public catalyst::LocalRelationEvaluator {
    using GCArgs = std::tuple<catalyst::QualifiedNative<NativePlanningConnection>>;
    friend struct catalyst::NodeFactory<NativeLocalRelationEvaluator>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, NativePlanningConnection owner) {
        return {catalyst::qualify_native(std::move(owner))};
    }
    const NativePlanningConnection &connection() const { return fields_.get<0>().get(); }
public:
    NativeLocalRelationEvaluator(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LocalRelationEvaluator(access), fields_(std::move(args)) {}
    execution::PlanningBorrow<const catalyst::LocalRelationData> project(const catalyst::Project &, const catalyst::LocalRelation &) const override;
    execution::PlanningBorrow<const catalyst::LocalRelationData> try_project(const catalyst::Project &, const catalyst::LocalRelation &) const override;
    execution::PlanningBorrow<const catalyst::LocalRelationData> filter(const catalyst::Filter &, const catalyst::LocalRelation &) const override;
    execution::PlanningBorrow<const catalyst::LocalRelationData> limit(const catalyst::LocalRelation &, int32_t) const override;
    void Trace(cppgc::Visitor *visitor) const override { LocalRelationEvaluator::Trace(visitor); fields_.Trace(visitor); }
private:
    execution::PlanningBorrow<const catalyst::LocalRelationData> evaluate_project(const catalyst::Project &,
        const catalyst::LocalRelation &, bool speculative) const;
    catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>> fields_;
};
} // namespace lemo
