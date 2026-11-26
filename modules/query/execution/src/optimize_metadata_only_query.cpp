// Spark 4.0.1 OptimizeMetadataOnlyQuery.scala; Apache-2.0.
#include "lemo/execution/optimize_metadata_only_query.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/catalyst/plans/logical/hive_table_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/plan_expression.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <duckdb/common/string_util.hpp>
#include <unordered_map>

namespace lemo::execution {
namespace c = catalyst;
namespace ds = datasources;
namespace {

using Attributes = c::LogicalPlan::Attributes;
using Expr = c::Expression::Ptr;
using Exprs = c::Expression::Children;

Attributes partition_attributes(const std::vector<std::string> &columns, c::LogicalPlan::Ptr relation) {
    std::unordered_map<std::string, c::AttributePtr> names;
    for (auto attribute : relation->output()) names.insert_or_assign(duckdb::StringUtil::Lower(attribute->name()), attribute);
    Attributes result;
    for (const auto &column : columns) {
        auto found = names.find(duckdb::StringUtil::Lower(column));
        if (found == names.end()) {
            std::string actual;
            for (auto attribute : relation->output()) {
                if (!actual.empty()) actual += ',';
                actual += attribute->name();
            }
            throw c::AnalysisException("_LEGACY_ERROR_TEMP_1300", "42703",
                {{"colName", column}, {"actualColumns", actual}}, c::Origin{},
                "Cannot find " + column + " in relation output: " + actual);
        }
        result.push_back(found->second);
    }
    return result;
}

std::vector<std::string> partition_names(ds::HadoopFsRelation::Ptr relation) {
    std::vector<std::string> names;
    for (const auto &field : relation->partition_schema().fields) names.push_back(field.name);
    return names;
}

std::optional<c::AttributeSet> partitioned_relation(c::LogicalPlan::Ptr relation) {
    auto access = c::CurrentAccess::get();
    if (auto logical = access.cast<const ds::LogicalRelation>(relation)) {
        if (auto filesystem = access.cast<const ds::HadoopFsRelation>(logical->relation())) {
            const auto names = partition_names(filesystem);
            if (names.empty()) return {};
            auto attributes = partition_attributes(names, relation);
            return c::AttributeSet::from_expressions(Exprs(attributes.begin(), attributes.end()));
        }
    }
    if (auto hive = access.cast<const c::HiveTableRelation>(relation)) {
        const auto &names = hive->table_meta().partition_column_names;
        if (names.empty()) return {};
        auto attributes = partition_attributes(names, relation);
        return c::AttributeSet::from_expressions(Exprs(attributes.begin(), attributes.end()));
    }
    return {};
}

bool has_subquery(const c::Expression &expression) {
    // The template family's zero-field marker avoids an expression-library
    // dependency on a concrete LogicalPlan instantiation.
    return expression.exists([](const Expr &node) {
        return dynamic_cast<const c::SubqueryExpressionMarker *>(&*node) != nullptr;
    });
}

} // namespace

OptimizeMetadataOnlyQuery::GCArgs OptimizeMetadataOnlyQuery::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const c::SessionCatalog> catalog, MetadataOnlyQueryHost::Ptr host) {
    return {"org.apache.spark.sql.execution.OptimizeMetadataOnlyQuery", access.member(catalog), access.member(host)};
}

OptimizeMetadataOnlyQuery::Ptr OptimizeMetadataOnlyQuery::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeMetadataOnlyQuery input");
    if (!sql::internal::SQLConf::get()->optimizer_metadata_only()) return plan;
    auto access = c::CurrentAccess::get();
    auto operation = c::NodeFactory<c::PhysicalOperation>::make(access);
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        auto aggregate = access.cast<const c::Aggregate>(node);
        if (!aggregate) return {};
        const auto child = operation->unapply(aggregate->child());
        if (!child) return {};
        const auto partitions = partitioned_relation(child->child);
        if (!partitions) return {};
        std::vector<c::AttributeSet> references;
        for (auto project : child->projects) references.push_back(project->references());
        for (auto filter : child->filters) references.push_back(filter->references());
        if (!c::AttributeSet::from_attribute_sets(references).subset_of(*partitions)) return {};
        bool all_distinct = true;
        for (auto expression : aggregate->aggregate_expressions()) {
            expression->foreach([&](const Expr &nested) {
                if (!all_distinct) return;
                auto call = access.cast<const c::AggregateExpression>(nested);
                if (!call || call->is_distinct()) return;
                // Source matches only Max/Min/First/Last. A foreign UDAF name
                // or broad duplicate_agnostic property is not that evidence.
                auto provider = host();
                if (!provider || !provider->supports_aggregate(*call->aggregate_function())) all_distinct = false;
            });
        }
        if (!all_distinct) return {};
        // Preserve the opt-in source behavior, including partition metadata
        // that may describe empty data files. Do not add a file-content scan.
        auto replacement = replace_table_scan_with_partition_metadata(aggregate->child(), child->child, child->filters);
        return aggregate->with_new_children({replacement});
    });
}

OptimizeMetadataOnlyQuery::Ptr OptimizeMetadataOnlyQuery::replace_table_scan_with_partition_metadata(
        Ptr child, Ptr relation, const Exprs &filters) const {
    auto access = c::CurrentAccess::get();
    Exprs normalized;
    for (auto filter : filters) {
        auto rewritten = filter->transform_down([&](const Expr &node) -> std::optional<Expr> {
            auto attribute = access.cast<const c::AttributeReference>(node);
            if (!attribute) return {};
            for (auto actual : relation->output()) {
                if (actual->semantic_equals(*attribute)) return attribute->with_name(actual->name());
            }
            throw std::logic_error("partition filter attribute absent from its analyzed relation");
        });
        if (!has_subquery(*rewritten)) normalized.push_back(rewritten);
    }
    return child->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        if (!access.same_identity(node, relation)) return {};
        auto provider = host();
        if (!provider) throw std::logic_error("metadata-only query requires an actual native partition data provider");
        if (auto logical = access.cast<const ds::LogicalRelation>(relation)) {
            if (auto filesystem = access.cast<const ds::HadoopFsRelation>(logical->relation())) {
                auto attributes = partition_attributes(partition_names(filesystem), relation);
                const auto directories = filesystem->location()->list_files(normalized, {});
                MetadataOnlyQueryHost::Values values;
                for (const auto &directory : directories) values.push_back(directory.values);
                auto data = provider->from_partition_values(attributes, values);
                if (!data) throw std::logic_error("metadata-only native provider returned no completed data");
                c::LocalRelation::validate_data_output(attributes, data);
                return c::NodeFactory<c::LocalRelation>::make(access, std::move(attributes), data, logical->is_streaming());
            }
        }
        if (auto hive = access.cast<const c::HiveTableRelation>(relation)) {
            auto attributes = partition_attributes(hive->table_meta().partition_column_names, relation);
            c::CaseInsensitiveStringMap properties(hive->table_meta().storage.properties);
            auto zone = properties.get("timeZone");
            const auto timezone = zone ? *zone : sql::internal::SQLConf::get()->session_local_time_zone();
            auto partitions = hive->pruned_partitions();
            if (!partitions) {
                auto metadata_catalog = catalog();
                if (!metadata_catalog) throw std::logic_error("Hive partition listing requires the actual SessionCatalog");
                // Source selects this branch using the ORIGINAL filter list,
                // even when every normalized filter was a removed subquery.
                partitions = filters.empty() ? metadata_catalog->list_partitions(hive->table_meta().identifier) :
                    metadata_catalog->list_partitions_by_filter(hive->table_meta().identifier, normalized);
            }
            auto data = provider->from_catalog_partitions(attributes, *partitions, timezone);
            if (!data) throw std::logic_error("metadata-only native provider returned no completed catalog data");
            c::LocalRelation::validate_data_output(attributes, data);
            return c::NodeFactory<c::LocalRelation>::make(access, std::move(attributes), data);
        }
        throw std::logic_error("unrecognized table scan node; turn off spark.sql.optimizer.metadataOnly and try again");
    });
}

} // namespace lemo::execution
