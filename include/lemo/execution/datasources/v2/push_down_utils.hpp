// Apache Spark 4.0.1 PushDownUtils.scala; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/read/push_down_interfaces.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/execution/datasources/base_relation.hpp"
#include <variant>
namespace lemo::execution::datasources::v2 {
// V1 external Filter representations are a compatibility policy boundary.
// This owner-local adapter retains the source leaf mapping/rebuild contract;
// it cannot evaluate a predicate or enter a Task closure.
class LegacyFilterTranslation : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const LegacyFilterTranslation>;
    using Mapping = std::vector<std::pair<sql::sources::Filter::Ptr, catalyst::Expression::Ptr>>;
    virtual sql::sources::Filter::Ptr translate_with_mapping(catalyst::Expression::Ptr, Mapping &,
        bool nested_predicate_pushdown_enabled) const = 0;
    virtual catalyst::Expression::Ptr rebuild(sql::sources::Filter::Ptr, const Mapping &) const = 0;
protected:
    explicit LegacyFilterTranslation(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Native counterpart of FileScanBuilder's engine-owned filter implementation.
// Concrete Parquet/ORC scanning stays with the single local engine provider;
// this is not a fabricated source FileScanBuilder implementation.
class FileScanFilterPushdown : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual catalyst::Expression::Children push_file_filters(const catalyst::Expression::Children &) const = 0;
    virtual catalyst::SupportsPushDownV2Filters::Predicates pushed_file_filters() const = 0;
};
class PushDownUtils {
public:
    using Expressions = catalyst::Expression::Children;
    using V1Filters = catalyst::SupportsPushDownFilters::Filters;
    using V2Filters = catalyst::SupportsPushDownV2Filters::Predicates;
    struct FiltersResult {
        std::variant<V1Filters, V2Filters> pushed;
        Expressions post_scan;
    };
    struct PrunedColumns { catalyst::Scan::Ptr scan; catalyst::LogicalPlan::Attributes output; };
    static FiltersResult push_filters(PlanningBorrow<const catalyst::ScanBuilder>, const Expressions &, LegacyFilterTranslation::Ptr = {});
    static bool push_table_sample(PlanningBorrow<const catalyst::ScanBuilder>, double, double, bool, int64_t);
    static std::pair<bool, bool> push_limit(PlanningBorrow<const catalyst::ScanBuilder>, int32_t);
    static bool push_offset(PlanningBorrow<const catalyst::ScanBuilder>, int32_t);
    static std::pair<bool, bool> push_top_n(PlanningBorrow<const catalyst::ScanBuilder>,
        const catalyst::SupportsPushDownTopN::Ordering &, int32_t);
    static PrunedColumns prune_columns(PlanningBorrow<const catalyst::ScanBuilder>,
        PlanningBorrow<const catalyst::DataSourceV2Relation>, const std::vector<catalyst::NamedExpressionPtr> &,
        const Expressions &);
    static catalyst::LogicalPlan::Attributes to_output_attrs(const catalyst::PlanSchema &,
        PlanningBorrow<const catalyst::DataSourceV2Relation>);
};
} // namespace lemo::execution::datasources::v2
