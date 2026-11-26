// Spark 4.0.1 PushedDownOperators.scala and TableSampleInfo.scala; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/expressions/aggregate/aggregation.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::execution::datasources::v2 {
struct TableSampleInfo {
    double lower_bound, upper_bound;
    bool with_replacement;
    int64_t seed;
};
} // namespace lemo::execution::datasources::v2
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::v2::TableSampleInfo> {
    using Sample = execution::datasources::v2::TableSampleInfo;
    static Sample prepare(Sample sample) noexcept { return sample; }
    // Exact source product: four primitive metadata fields, no graph or IO.
    static void validate(const Sample &) noexcept {}
};
}
namespace lemo::execution::datasources::v2 {
class PushedDownOperators final : public PlanningHeapObject {
    using Aggregate = catalyst::connector::aggregate::Aggregation;
    using Ordering = std::vector<PlanningBorrow<const catalyst::connector::SortOrder>>;
    using Predicates = std::vector<catalyst::connector::filter::Predicate::Ptr>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::connector::SortOrder>>;
    using StoredPredicates = std::vector<cppgc::Member<const catalyst::connector::filter::Predicate>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const Aggregate>, std::optional<catalyst::QualifiedNative<TableSampleInfo>>,
        std::optional<int32_t>, std::optional<int32_t>,
        std::vector<cppgc::Member<const catalyst::connector::SortOrder>>,
        std::vector<cppgc::Member<const catalyst::connector::filter::Predicate>>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<PushedDownOperators>;
    static GCArgs prepare(PlanningOwnerAccess &access, Aggregate::Ptr aggregate, std::optional<TableSampleInfo> sample,
            std::optional<int32_t> limit, std::optional<int32_t> offset, Ordering ordering, Predicates predicates) {
        if (!limit && !ordering.empty()) throw std::logic_error("pushed sort ordering requires a pushed limit");
        std::vector<cppgc::Member<const catalyst::connector::SortOrder>> orders;
        std::vector<cppgc::Member<const catalyst::connector::filter::Predicate>> filters;
        for (auto order : ordering) {
            if (!order) throw std::invalid_argument("null pushed ordering");
            orders.push_back(access.member(order));
        }
        for (auto predicate : predicates) {
            if (!predicate) throw std::invalid_argument("null pushed predicate");
            filters.push_back(access.member(predicate));
        }
        std::optional<catalyst::QualifiedNative<TableSampleInfo>> stored_sample;
        if (sample) stored_sample.emplace(catalyst::qualify_native(*sample));
        return {Fields({access.member(aggregate), std::move(stored_sample), limit, offset, std::move(orders), std::move(filters)})};
    }
public:
    using Ptr = PlanningBorrow<const PushedDownOperators>;
    PushedDownOperators(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    Aggregate::Ptr aggregation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    std::optional<TableSampleInfo> sample() const { const auto &sample = fields_.get<1>(); return sample ? std::optional<TableSampleInfo>(sample->get()) : std::nullopt; }
    std::optional<int32_t> limit() const { return fields_.get<2>(); }
    std::optional<int32_t> offset() const { return fields_.get<3>(); }
    Ordering sort_values() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOrdering>::read(access, fields_.get<4>()); }
    Predicates pushed_predicates() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredPredicates>::read(access, fields_.get<5>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    const Fields fields_;
};
} // namespace lemo::execution::datasources::v2
