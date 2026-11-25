// Spark 4.0.1 GroupBasedRowLevelOperationScanPlanning.scala; Apache 2.0.
#include "lemo/execution/datasources/v2/group_based_row_level_operation_scan_planning.hpp"
#include "lemo/catalyst/planning/group_based_row_level_operation.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/execution/datasources/data_source_utils.hpp"

namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
GroupBasedRowLevelOperationScanPlanning::GCArgs GroupBasedRowLevelOperationScanPlanning::prepare(
        PlanningOwnerAccess &access, c::CollapseProjectOptions options, LegacyFilterTranslation::Ptr legacy) {
    return {access.member(c::NodeFactory<c::PhysicalOperation>::make(access, std::move(options))), access.member(legacy)};
}
GroupBasedRowLevelOperationScanPlanning::Ptr GroupBasedRowLevelOperationScanPlanning::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null group-based scan planning input");
    auto access = c::CurrentAccess::get();
    const auto operation = access.local(operation_);
    const auto legacy = access.local(legacy_);
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto matched = c::GroupBasedRowLevelOperation::unapply(node);
        if (!matched) return {};
        const auto relation = access.cast<const c::DataSourceV2Relation>(matched->read_relation);
        if (!relation) return {};
        if (!matched->condition->deterministic())
            throw std::logic_error("row-level operation conditions must be deterministic");
        const auto table = access.cast<const c::connector::RowLevelOperationTable>(relation->table());
        if (!table) throw std::invalid_argument("group-based scan requires RowLevelOperationTable");
        const auto builder = table->new_scan_builder(relation->options());
        if (!builder) throw std::logic_error("row-level operation returned no ScanBuilder");

        c::AttributeSet table_attributes;
        for (auto attribute : relation->output()) table_attributes = table_attributes.added(attribute);
        c::Expression::Children filters;
        for (const auto &filter : c::PredicateHelper::split_conjunctive_predicates(matched->condition))
            if (filter->references().subset_of(table_attributes)) filters.push_back(filter);
        const auto normalized = DataSourceUtils::normalize_exprs(filters, relation->output());
        c::Expression::Children without_subqueries;
        for (const auto &filter : normalized)
            if (!c::SubqueryExpression<c::LogicalPlan>::has_subquery(*filter)) without_subqueries.push_back(filter);
        const auto pushed = PushDownUtils::push_filters(builder, without_subqueries, legacy);
        const c::ExpressionSet residual(pushed.post_scan);
        c::Expression::Children evaluated;
        for (const auto &filter : without_subqueries) if (!residual.contains(filter)) evaluated.push_back(filter);
        const c::ExpressionSet evaluated_set(evaluated);
        const auto output = relation->output();
        const auto pruned = PushDownUtils::prune_columns(builder, relation,
            std::vector<c::NamedExpressionPtr>(output.begin(), output.end()), {});
        // Build exactly once. UPDATE's UNION occurrences receive the SAME scan,
        // with output IDs rebuilt against each occurrence's actual attributes.
        return matched->command->transform_down([&](const Ptr &child) -> std::optional<Ptr> {
            if (matched->command->operation()->command() == c::connector::RowLevelOperation::Command::MERGE && !evaluated.empty()) {
                const auto join = access.cast<const c::Join>(child);
                if (join && join->condition()) {
                    const auto left = operation->unapply(join->left());
                    const auto read = left ? access.cast<const c::DataSourceV2Relation>(left->child) : PlanningBorrow<const c::DataSourceV2Relation>{};
                    if (read && access.same_identity(read->table(), table)) {
                        c::Expression::Children remaining;
                        for (const auto &filter : c::PredicateHelper::split_conjunctive_predicates(*join->condition()))
                            if (!evaluated_set.contains(filter)) remaining.push_back(filter);
                        c::Expression::Ptr condition = c::Literal::true_literal();
                        if (!remaining.empty()) {
                            condition = remaining.front();
                            for (size_t i = 1; i < remaining.size(); ++i)
                                condition = c::NodeFactory<c::And>::make(access, condition, remaining[i]);
                        }
                        const auto replacement = c::NodeFactory<c::Join>::make(access, join->left(), join->right(),
                            join->join_type(), std::optional<c::Expression::Ptr>(condition), join->hint());
                        replacement->copy_tags_from(*join);
                        return replacement;
                    }
                }
            }
            const auto read = access.cast<const c::DataSourceV2Relation>(child);
            if (!read || !access.same_identity(read->table(), table)) return {};
            const auto replacement = c::NodeFactory<c::DataSourceV2ScanRelation>::make(access, read,
                pruned.scan, PushDownUtils::to_output_attrs(pruned.scan->read_schema(), read));
            replacement->copy_tags_from(*read);
            return replacement;
        });
    });
}
} // namespace lemo::execution::datasources::v2
