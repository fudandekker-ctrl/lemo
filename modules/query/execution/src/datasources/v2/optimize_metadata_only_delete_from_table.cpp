// Spark 4.0.1 OptimizeMetadataOnlyDeleteFromTable.scala, complete batch rule.
// Apache-2.0; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/optimize_metadata_only_delete_from_table.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/execution/datasources/data_source_utils.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "lemo/catalyst/catalog/supports_delete_v2.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::execution::datasources::v2 {
namespace c = catalyst;
OptimizeMetadataOnlyDeleteFromTable::Ptr OptimizeMetadataOnlyDeleteFromTable::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeMetadataOnlyDeleteFromTable input");
    return plan->transform([this](const Ptr &node) -> std::optional<Ptr> {
        auto access = c::CurrentAccess::get();
        // The source extractor accepts these two rewritten command classes only.
        PlanningBorrow<const c::RowLevelWrite> row_level;
        if (auto replace = access.cast<const c::ReplaceData>(node)) row_level = replace;
        else if (auto delta = access.cast<const c::WriteDelta>(node)) row_level = delta;
        else return {};
        if (row_level->operation()->command() != c::connector::RowLevelOperation::Command::DELETE) return {};
        auto relation = access.cast<const c::DataSourceV2Relation>(row_level->original_table());
        if (!relation) return {};
        const auto condition = row_level->condition();
        auto deletable = access.cast<const c::SupportsDeleteV2>(relation->table());
        if (deletable && !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*condition)) {
            const auto conjuncts = split_conjunctive_predicates(condition);
            const auto normalized = DataSourceUtils::normalize_exprs(conjuncts, relation->output());
            c::SupportsDeleteV2::Predicates filters;
            // Preserve flatMap's evaluation of every normalized conjunct. An
            // unsupported predicate only disables this optimization; unrelated
            // connector/conversion exceptions propagate unchanged.
            for (auto predicate : normalized) {
                auto filter = DataSourceV2Strategy::translate_filter_v2(predicate);
                if (filter) filters.push_back(filter);
            }
            if (normalized.size() == filters.size() && deletable->can_delete_where(filters))
                return c::NodeFactory<c::DeleteFromTableWithFilters>::make(access, relation, std::move(filters));
            return node; // Source case selected: no subsequent truncate fallback.
        }
        if (access.cast<const c::TruncatableTable>(relation->table()) && condition->fast_equals(*c::Literal::true_literal()))
            return c::NodeFactory<c::DeleteFromTable>::make(access, relation, condition);
        return node;
    });
}
} // namespace lemo::execution::datasources::v2
