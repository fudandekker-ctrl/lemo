// C++ translation of Spark 4.0.1 RowLevelOperationRuntimeGroupFiltering.scala; Apache 2.0.
#include "lemo/execution/dynamicpruning/row_level_operation_runtime_group_filtering.hpp"
#include "lemo/catalyst/planning/group_based_row_level_operation.hpp"
#include "lemo/catalyst/plans/logical/resolve_connector_references.hpp"
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/catalyst/connector/write/row_level_operation_table.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>

namespace lemo::execution::dynamicpruning {
namespace c = catalyst;
using Command = c::connector::RowLevelOperation::Command;
RowLevelOperationRuntimeGroupFiltering::GCArgs RowLevelOperationRuntimeGroupFiltering::prepare(
        PlanningOwnerAccess &access, PlanningBorrow<const LogicalRule> optimize_subqueries,
        c::PredicateSubqueryRewriteOptions options) {
    if (!optimize_subqueries) throw std::invalid_argument("runtime group filtering requires OptimizeSubqueries");
    return {access.member(optimize_subqueries),
        access.member(c::NodeFactory<c::RewritePredicateSubquery>::make(access, std::move(options)))};
}
RowLevelOperationRuntimeGroupFiltering::Ptr RowLevelOperationRuntimeGroupFiltering::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null runtime group filtering input");
    auto access = c::CurrentAccess::get();
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        const auto matched = c::GroupBasedRowLevelOperation::unapply(node);
        if (!matched || !matched->group_filter_condition) return {};
        const auto relation = access.cast<const c::DataSourceV2ScanRelation>(matched->read_relation);
        if (!relation) return {};
        const auto scan = access.cast<const c::SupportsRuntimeV2Filtering>(relation->scan());
        const auto condition = *matched->group_filter_condition;
        if (!scan || !sql::internal::SQLConf::get()->runtime_row_level_operation_group_filter_enabled() ||
            condition->fast_equals(*c::Literal::true_literal()) || scan->filter_attributes().empty()) return {};
        const auto query = matched->command->query()->transform_up([&](const Ptr &child) -> std::optional<Ptr> {
            const auto read = access.cast<const c::DataSourceV2ScanRelation>(child);
            if (!read || !access.same_identity(read->scan(), scan)) return {};
            const auto table = access.cast<const c::connector::RowLevelOperationTable>(read->relation()->table());
            if (!table) throw std::invalid_argument("group filter scan requires its RowLevelOperationTable");
            // The group-filter query reads the ORIGINAL table in ordinary batch
            // mode; it must not recursively invoke the row-level operation scan.
            const auto original = read->relation();
            const auto batch_relation = c::NodeFactory<c::DataSourceV2Relation>::make(access, table->table(),
                original->output(), original->catalog(), original->identifier(), original->options());
            batch_relation->copy_tags_from(*original);
            const auto matching = build_matching_rows_plan(batch_relation, condition,
                matched->command->table()->output(), matched->command->operation()->command());
            const auto references = scan->filter_attributes();
            const auto resolve_attributes = [&](const Ptr &target) {
                c::LogicalPlan::Attributes attributes;
                for (const auto &named : c::resolve_connector_references(references, target)) {
                    const auto attribute = access.cast<const c::Attribute>(named);
                    if (!attribute) throw std::invalid_argument("runtime group filter reference must resolve to an Attribute");
                    attributes.push_back(attribute);
                }
                return attributes;
            };
            const auto build_keys = resolve_attributes(matching);
            const auto pruning_keys = resolve_attributes(read);
            return c::NodeFactory<c::Filter>::make(access,
                build_dynamic_pruning_condition(matching, build_keys, pruning_keys), read);
        });
        // Planning only. Actual runtime filtering/materialization belongs to
        // the existing subquery/scan execution chain and its providers.
        return matched->command->with_new_query(access.local(optimize_subqueries_)->apply(query));
    });
}
RowLevelOperationRuntimeGroupFiltering::Ptr RowLevelOperationRuntimeGroupFiltering::build_matching_rows_plan(
        PlanningBorrow<const c::DataSourceV2Relation> relation, c::Expression::Ptr condition,
        const c::LogicalPlan::Attributes &table_attributes, Command command) const {
    auto access = c::CurrentAccess::get();
    Ptr matching;
    switch (command) {
    case Command::DELETE:
        matching = c::NodeFactory<c::Filter>::make(access, condition, relation);
        break;
    case Command::UPDATE: {
        // Analyzer freshens one UNION branch; rebind the operation condition
        // to that occurrence before cloning the independent batch relation.
        const auto mapping = build_table_to_scan_attribute_map(table_attributes, relation->output());
        const auto transformed = condition->transform([&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
            const auto attribute = access.cast<const c::AttributeReference>(expression);
            if (attribute) if (const auto value = mapping.get(*attribute)) return *value;
            return {};
        });
        matching = c::NodeFactory<c::Filter>::make(access, transformed, relation);
        break;
    }
    case Command::MERGE:
        matching = access.local(rewrite_predicate_subquery_)->apply(c::NodeFactory<c::Filter>::make(access, condition, relation));
        break;
    default:
        throw std::invalid_argument("unknown row-level operation command");
    }
    return matching->transform_up_with_new_output([&](const Ptr &node)
            -> std::optional<std::pair<Ptr, c::LogicalPlan::AttrMapping>> {
        const auto read = access.cast<const c::DataSourceV2Relation>(node);
        if (!read || !access.same_identity(read, relation)) return {};
        const auto fresh = read->new_instance();
        const auto before = read->output(), after = fresh->output();
        if (before.size() != after.size()) throw std::logic_error("row-level filter relation clone changed output arity");
        c::LogicalPlan::AttrMapping mapping;
        for (size_t i = 0; i < before.size(); ++i) mapping.emplace_back(before[i], after[i]);
        return std::make_pair(fresh, std::move(mapping));
    });
}
c::Expression::Ptr RowLevelOperationRuntimeGroupFiltering::build_dynamic_pruning_condition(Ptr matching,
        const c::LogicalPlan::Attributes &build_keys, const c::LogicalPlan::Attributes &pruning_keys) {
    if (build_keys.empty() || pruning_keys.empty()) throw std::logic_error("runtime group filtering requires nonempty keys");
    auto access = c::CurrentAccess::get();
    const auto build = c::NodeFactory<c::Aggregate>::make(access,
        c::Expression::Children(build_keys.begin(), build_keys.end()),
        std::vector<c::NamedExpressionPtr>(build_keys.begin(), build_keys.end()), matching);
    const auto query = c::NodeFactory<c::ListQuery>::make(access, build, c::Expression::Children{},
        c::ExprId::new_expr_id(), static_cast<int32_t>(build->output().size()));
    const auto predicate = c::NodeFactory<c::InSubquery>::make(access,
        c::Expression::Children(pruning_keys.begin(), pruning_keys.end()), query);
    return c::NodeFactory<c::DynamicPruningExpression>::make(access, predicate);
}
c::AttributeMap<c::AttributePtr> RowLevelOperationRuntimeGroupFiltering::build_table_to_scan_attribute_map(
        const c::LogicalPlan::Attributes &table_attributes, const c::LogicalPlan::Attributes &scan_attributes) {
    const bool sensitive = sql::internal::SQLConf::get()->case_sensitive_analysis();
    c::AttributeMap<c::AttributePtr>::Entries mapping;
    for (const auto &attribute : table_attributes) {
        const auto found = std::find_if(scan_attributes.begin(), scan_attributes.end(), [&](const auto &scan_attribute) {
            return sensitive ? scan_attribute->name() == attribute->name() :
                duckdb::Identifier(scan_attribute->name()) == duckdb::Identifier(attribute->name());
        });
        if (found == scan_attributes.end()) {
            std::string names;
            for (const auto &scan_attribute : scan_attributes) {
                if (!names.empty()) names += ',';
                names += scan_attribute->simple_string(25);
            }
            throw c::AnalysisException("_LEGACY_ERROR_TEMP_3075", "",
                {{"tableAttr", attribute->simple_string(25)}, {"scanAttrs", names}}, attribute->origin(),
                "Cannot map row-level table attribute " + attribute->name() + " to scan attributes " + names);
        }
        mapping.emplace_back(attribute, *found);
    }
    return c::AttributeMap<c::AttributePtr>(std::move(mapping));
}
} // namespace lemo::execution::dynamicpruning
