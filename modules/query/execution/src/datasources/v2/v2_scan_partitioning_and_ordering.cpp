// Spark 4.0.1 V2ScanPartitioningAndOrdering.scala and its resolved
// V2ExpressionUtils.scala conversion dependencies. Apache-2.0.
#include "lemo/execution/datasources/v2/v2_scan_partitioning_and_ordering.hpp"
#include "lemo/catalyst/connector/read/supports_report_partitioning.hpp"
#include "lemo/catalyst/connector/read/supports_report_ordering.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/execution/datasources/v2/v2_expression_utils.hpp"

namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
namespace v2 = catalyst::connector;


V2ScanPartitioningAndOrdering::Ptr V2ScanPartitioningAndOrdering::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null V2ScanPartitioningAndOrdering input");
    auto partitioned = plan->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        auto scan = access.cast<const c::DataSourceV2ScanRelation>(node);
        if (!scan || scan->key_grouped_partitioning()) return {};
        auto report = access.cast<const c::SupportsReportPartitioning>(scan->scan());
        if (!report) return {};
        auto reported = report->output_partitioning();
        if (!reported) throw std::invalid_argument("SupportsReportPartitioning returned null");
        std::optional<c::LogicalPlan::Expressions> keys;
        if (auto grouped = access.cast<const v2::KeyGroupedPartitioning>(reported)) {
            bool complete = true;
            c::LogicalPlan::Expressions converted;
            for (auto key : grouped->keys()) {
                auto expression = V2ExpressionUtils::to_catalyst_opt(key, scan->relation(), scan->relation()->fun_catalog());
                if (!expression) complete = false;
                converted.push_back(expression);
            }
            if (complete) {
                for (auto expression : converted) {
                    if (!expression->references().subset_of(scan->output_set())) complete = false;
                }
                if (complete) keys = std::move(converted);
            }
        }
        // UnknownPartitioning and other connector partitioning reports are
        // deliberately ignored. A source-reported guarantee is never guessed.
        auto result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, scan->relation(), scan->scan(),
            scan->output(), std::move(keys), scan->ordering());
        result->copy_tags_from(*scan);
        return result;
    });
    return partitioned->transform_down([](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        auto scan = access.cast<const c::DataSourceV2ScanRelation>(node);
        if (!scan) return {};
        auto report = access.cast<const c::SupportsReportOrdering>(scan->scan());
        if (!report) return {};
        c::SortOrder::Ordering ordering;
        for (auto sort : report->output_ordering()) {
            // Source ordering intentionally does not pass relation.funCatalog.
            // Unsupported transform orderings therefore fail analysis.
            auto converted = V2ExpressionUtils::to_catalyst(sort, scan->relation());
            auto order = access.cast<const c::SortOrder>(converted);
            if (!order) throw std::logic_error("connector ordering conversion lost SortOrder");
            ordering.push_back(order);
        }
        auto result = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, scan->relation(), scan->scan(),
            scan->output(), scan->key_grouped_partitioning(), std::optional<c::SortOrder::Ordering>(std::move(ordering)));
        result->copy_tags_from(*scan);
        return result;
    });
}

} // namespace lemo::execution::datasources::v2
