// Apache Spark 4.0.1 ColumnResolutionHelper.scala:583-742, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/column_resolution_helper.hpp"
#include "lemo/catalyst/analysis/unresolved_data_frame_star.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <limits>
namespace lemo::catalyst {
Expression::Ptr ColumnResolutionHelper::try_resolve_data_frame_columns(const Expression::Ptr &expression,
        const std::vector<LogicalPlan::Ptr> &plans) const {
    if (!expression) throw std::invalid_argument("null DataFrame column expression");
    auto access = CurrentAccess::get();
    if (const auto attribute = access.cast<const UnresolvedAttribute>(expression)) {
        const auto resolved = resolve_data_frame_column(attribute, plans);
        return resolved ? Expression::Ptr(*resolved) : expression;
    }
    if (const auto star = access.cast<const UnresolvedDataFrameStar>(expression)) {
        const auto resolved = resolve_data_frame_star_by_plan_id(star, star->plan_id(), plans);
        if (!resolved) throw QueryCompilationErrors::cannot_resolve_data_frame_column(*star);
        return resolved;
    }
    if (expression->tree_pattern_bits().contains_any_pattern(
            {TreePattern::UNRESOLVED_ATTRIBUTE, TreePattern::UNRESOLVED_DF_STAR}))
        return expression->map_children([&](const Expression::Ptr &child) {
            return try_resolve_data_frame_columns(child, plans);
        });
    return expression;
}
std::optional<NamedExpressionPtr> ColumnResolutionHelper::resolve_data_frame_column(
        const PlanningBorrow<const UnresolvedAttribute> &attribute, const std::vector<LogicalPlan::Ptr> &plans) const {
    const auto id = attribute->get_tag_value(LogicalPlan::plan_id_tag);
    if (!id) return {};
    const bool metadata = bool(attribute->get_tag_value(LogicalPlan::is_metadata_col_tag));
    const auto result = resolve_data_frame_column_by_plan_id(attribute, *id, metadata, plans, 0);
    if (!result.second) throw QueryCompilationErrors::cannot_resolve_data_frame_column(*attribute);
    return result.first ? std::optional<NamedExpressionPtr>{result.first->first} : std::nullopt;
}
ColumnResolutionHelper::DataFrameResult ColumnResolutionHelper::resolve_data_frame_column_by_plan_id(
        const PlanningBorrow<const UnresolvedAttribute> &attribute, int64_t id, bool metadata,
        const std::vector<LogicalPlan::Ptr> &plans, int32_t depth) const {
    std::vector<DataFrameCandidate> candidates;
    bool matched = false;
    // Evaluate every sibling before the source merge, including siblings whose
    // candidates may later lose to a depth-zero result.
    for (const auto &plan : plans) {
        const auto result = resolve_data_frame_column_recursively(attribute, id, metadata, plan, depth);
        if (result.first) candidates.push_back(*result.first);
        matched = matched || result.second;
    }
    std::stable_sort(candidates.begin(), candidates.end(), [](const auto &left, const auto &right) {
        return left.second < right.second;
    });
    std::optional<DataFrameCandidate> merged;
    for (const auto &candidate : candidates) {
        if (!merged) merged = candidate;
        else if (!(merged->second == 0 && candidate.second != 0))
            throw QueryCompilationErrors::ambiguous_column_references(*attribute);
    }
    return {std::move(merged), matched};
}
ColumnResolutionHelper::DataFrameResult ColumnResolutionHelper::resolve_data_frame_column_recursively(
        const PlanningBorrow<const UnresolvedAttribute> &attribute, int64_t id, bool metadata,
        const LogicalPlan::Ptr &plan, int32_t depth) const {
    DataFrameResult result;
    if (plan->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>{id}) {
        result.second = true;
        try {
            NamedExpressionPtr resolved;
            if (!metadata) resolved = plan->resolve(attribute->name_parts(), column_resolution_settings().name_comparator);
            else if (attribute->name_parts().size() == 1)
                resolved = plan->get_metadata_attribute_by_name_opt(attribute->name_parts()[0], column_resolution_settings().name_comparator);
            if (resolved) result.first = DataFrameCandidate{resolved, depth};
        } catch (const AnalysisException &) {
            // A matching identity with an unresolved column is allowed to use
            // the normal missing-column path later. Non-analysis failures escape.
        } catch (const NameResolutionError &) {
            // Native AttributeSeq's typed equivalent of source AnalysisException.
        }
    } else {
        auto access = CurrentAccess::get();
        // Source treats Union as a leaf only for columns, not for DataFrame *.
        const auto children = access.cast<const Union>(plan) ? std::vector<LogicalPlan::Ptr>{} : plan->children().to_vector();
        if (depth == std::numeric_limits<int32_t>::max()) throw std::overflow_error("DataFrame column depth exceeds Int domain");
        result = resolve_data_frame_column_by_plan_id(attribute, id, metadata, children, depth + 1);
    }
    if (result.first) {
        auto visible = plan->output_set();
        if (metadata) {
            for (const auto &candidate : plan->metadata_output()) visible = visible.added(candidate);
        }
        if (!result.first->first->references().subset_of(visible)) result.first.reset();
    }
    // Preserve matched even if a parent projection hides the attribute. This
    // distinguishes a missing column from an illegal cross-DataFrame reference.
    return result;
}
PlanningBorrow<const ResolvedStar> ColumnResolutionHelper::resolve_data_frame_star_by_plan_id(
        const PlanningBorrow<const UnresolvedDataFrameStar> &star, int64_t id,
        const std::vector<LogicalPlan::Ptr> &plans) const {
    PlanningBorrow<const ResolvedStar> merged;
    for (const auto &plan : plans) {
        const auto result = resolve_data_frame_star_recursively(star, id, plan);
        if (merged && result) throw QueryCompilationErrors::ambiguous_column_references(*star);
        if (!merged) merged = result;
    }
    return merged;
}
PlanningBorrow<const ResolvedStar> ColumnResolutionHelper::resolve_data_frame_star_recursively(
        const PlanningBorrow<const UnresolvedDataFrameStar> &star, int64_t id, const LogicalPlan::Ptr &plan) const {
    PlanningBorrow<const ResolvedStar> result;
    if (plan->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>{id}) {
        auto access = CurrentAccess::get();
        const auto output = plan->output();
        result = NodeFactory<ResolvedStar>::make(access, ResolvedStar::Expressions(output.begin(), output.end()));
    } else result = resolve_data_frame_star_by_plan_id(star, id, plan->children().to_vector());
    if (result) {
        auto visible = plan->output_set();
        for (const auto &candidate : plan->metadata_output()) visible = visible.added(candidate);
        for (const auto &expression : result->expressions())
            if (!expression->references().subset_of(visible)) return {};
    }
    return result;
}
} // namespace lemo::catalyst
