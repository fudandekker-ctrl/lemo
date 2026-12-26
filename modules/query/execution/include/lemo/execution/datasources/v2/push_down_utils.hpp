// Apache Spark 4.0.1 PushDownUtils.scala; fixed 29434ea, Apache 2.0.
#pragma once
#include "lemo/catalyst/connector/read/push_down_interfaces.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
namespace lemo::execution::datasources::v2 {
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
    using V2Filters = catalyst::SupportsPushDownV2Filters::Predicates;
    struct FiltersResult {
        V2Filters pushed;
        Expressions post_scan;
    };
    struct PrunedColumns { catalyst::Scan::Ptr scan; catalyst::LogicalPlan::Attributes output; };
    static FiltersResult push_filters(PlanningBorrow<const catalyst::ScanBuilder>, const Expressions &);
    static bool push_table_sample(PlanningBorrow<const catalyst::ScanBuilder>, double, double, bool, int64_t);
    static std::pair<bool, bool> push_limit(PlanningBorrow<const catalyst::ScanBuilder>, int32_t);
    static bool push_offset(PlanningBorrow<const catalyst::ScanBuilder>, int32_t);
    static std::pair<bool, bool> push_top_n(PlanningBorrow<const catalyst::ScanBuilder>,
        const catalyst::SupportsPushDownTopN::Ordering &, int32_t);
    static PrunedColumns prune_columns(PlanningBorrow<const catalyst::ScanBuilder>,
        PlanningBorrow<const catalyst::DataSourceRelation>, const std::vector<catalyst::NamedExpressionPtr> &,
        const Expressions &);
    static catalyst::LogicalPlan::Attributes to_output_attrs(const catalyst::PlanSchema &,
        PlanningBorrow<const catalyst::DataSourceRelation>);
};
} // namespace lemo::execution::datasources::v2
