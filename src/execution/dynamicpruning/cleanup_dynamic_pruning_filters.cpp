// Spark 4.0.1 CleanupDynamicPruningFilters.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/execution/dynamicpruning/cleanup_dynamic_pruning_filters.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include <functional>
namespace lemo::execution::dynamicpruning {
namespace c = catalyst;
namespace {
bool has_subquery(const c::TreePatternBits &bits) {
    return bits.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY);
}
bool has_pruning(const c::TreePatternBits &bits) {
    return has_subquery(bits) || bits.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_EXPRESSION);
}
c::Expression::Children equality_expressions(c::Expression::Ptr condition) {
    c::Expression::Children result;
    auto access = c::CurrentAccess::get();
    std::function<void(c::Expression::Ptr)> visit = [&](c::Expression::Ptr node) {
        c::Expression::Ptr left, right;
        if (auto equal = access.cast<const c::EqualTo>(node)) {
            left = equal->left();
            right = equal->right();
        } else if (auto equal = access.cast<const c::EqualNullSafe>(node)) {
            left = equal->left();
            right = equal->right();
        }
        if (left) {
            if (left->deterministic() && right->foldable()) {
                result.push_back(left);
            } else if (right->deterministic() && left->foldable()) {
                result.push_back(right);
            }
        }
        for (auto child : node->children()) {
            visit(child);
        }
    };
    for (auto conjunct : c::PredicateHelper::split_conjunctive_predicates(condition)) {
        visit(conjunct);
    }
    return result;
}
}
CleanupDynamicPruningFilters::Ptr CleanupDynamicPruningFilters::remove_unnecessary_dynamic_pruning_subquery(Ptr plan) {
    auto access = c::CurrentAccess::get();
    return plan->transform_with_pruning(has_subquery, c::unknown_rule_id,[&](const Ptr &node)->std::optional<Ptr> {
        auto filter = access.cast<const c::Filter>(node);
        if (!filter) return {};
        std::optional<c::ExpressionSet> unnecessary;
        auto condition = filter->condition()->transform_with_pruning(has_subquery, c::unknown_rule_id,
            [&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr> {
                const auto pruning = access.cast<const c::DynamicPruningSubquery>(expression);
                if (!pruning) return {};
                if (pruning->pruning_key()->references().empty()) return c::Literal::true_literal();
                if (!unnecessary) unnecessary.emplace(equality_expressions(filter->condition()));
                if (unnecessary->contains(pruning->pruning_key())) return c::Literal::true_literal();
                return {};
            });
        return c::NodeFactory<c::Filter>::make(access, condition, filter->child());
    });
}
CleanupDynamicPruningFilters::Ptr CleanupDynamicPruningFilters::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("CleanupDynamicPruningFilters requires its logical plan");
    if (!conf()->dynamic_partition_pruning_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    return plan->transform_with_pruning(has_pruning, c::unknown_rule_id,[&](const Ptr &node)->std::optional<Ptr> {
        // The extractor stops at nondeterministic projects/filters. Preserve
        // only source-supported scan chains, never any arbitrary scan wrapper.
        const auto leaf = c::NodeWithOnlyDeterministicProjectAndFilter::unapply(node);
        bool supported = bool(access.cast<const c::HiveTableRelation>(leaf)) ||
            bool(access.cast<const c::DataSourceV2ScanRelation>(leaf));
        if (auto relation = access.cast<const datasources::LogicalRelation>(leaf)) {
            supported = bool(access.cast<const datasources::HadoopFsRelation>(relation->relation()));
        }
        if (supported) return remove_unnecessary_dynamic_pruning_subquery(node);
        if (auto filter = access.cast<const c::Filter>(node)) {
            const auto condition = filter->condition()->transform_with_pruning(has_pruning, c::unknown_rule_id,
                [&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr> {
                    if (dynamic_cast<const c::DynamicPruningMarker *>(&*expression)) return c::Literal::true_literal();
                    return {};
                });
            return c::NodeFactory<c::Filter>::make(access, condition, filter->child());
        }
        return {};
    });
}
}
