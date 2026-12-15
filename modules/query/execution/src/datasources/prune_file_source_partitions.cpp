// Spark 4.0.1 PruneFileSourcePartitions.scala, full batch rule.
// Licensed under Apache 2.0; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/prune_file_source_partitions.hpp"
#include "lemo/execution/datasources/catalog_file_index.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/execution/datasources/hadoop_fs_relation.hpp"
#include "lemo/execution/datasources/data_source_utils.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/stats_estimation/filter_estimation.hpp"

namespace lemo::execution::datasources {
namespace c = catalyst;
PruneFileSourcePartitions::GCArgs PruneFileSourcePartitions::prepare(PlanningOwnerAccess &access,
        c::CollapseProjectOptions options, c::StatisticsOptions statistics) {
    auto operation = c::NodeFactory<c::PhysicalOperation>::make(access, std::move(options));
    return {access.member(operation), c::FieldCodec<c::StatisticsOptions>::store(access, std::move(statistics))};
}
PruneFileSourcePartitions::Ptr PruneFileSourcePartitions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PruneFileSourcePartitions requires a logical plan");
    auto access = c::CurrentAccess::get();
    const auto operation = access.local(operation_);
    const auto statistics = c::FieldRead<Stats>::read(access, statistics_);
    return plan->transform_down([&](const Ptr &node) -> std::optional<Ptr> {
        auto matched = operation->unapply(node);
        if (!matched || matched->filters.empty()) return {};
        auto relation = access.cast<const LogicalRelation>(matched->child);
        if (!relation) return {};
        auto filesystem = access.cast<const HadoopFsRelation>(relation->relation());
        if (!filesystem || filesystem->partition_schema().fields.empty()) return {};
        auto index = access.cast<const CatalogFileIndex>(filesystem->location());
        if (!index) return {};
        c::Expression::Children eligible;
        for (auto filter : matched->filters) {
            if (filter->deterministic() && !c::SubqueryExpression<c::LogicalPlan>::has_subquery(*filter))
                eligible.push_back(filter);
            // The JVM NativeScalarUDF AST has no producer in this native batch tree;
            // it is not replaced by a name-based marker or a native UDF guess.
        }
        auto normalized = DataSourceUtils::normalize_exprs(eligible, relation->output());
        const auto partition_schema = filesystem->partition_schema();
        duckdb::child_list_t<duckdb::LogicalType> fields;
        for (const auto &field : partition_schema.fields) fields.emplace_back(field.name, field.data_type);
        auto type = duckdb::LogicalType::STRUCT(std::move(fields));
        c::AnnotatedType annotated(type, c::TypeAnnotations::struct_type(type, partition_schema.fields));
        const auto filters = DataSourceUtils::get_partition_filters_and_data_filters(annotated, normalized).first;
        if (filters.empty()) return {};
        const auto pruned = index->filter_partitions(filters);
        const auto replacement = c::NodeFactory<HadoopFsRelation>::make(access, pruned,
            partition_schema, filesystem->data_schema(), filesystem->bucket_spec(), filesystem->file_format(),
            filesystem->options(), filesystem->spark_session());
        auto condition = filters.front();
        for (size_t i = 1; i < filters.size(); ++i) condition = c::NodeFactory<c::And>::make(access, condition, filters[i]);
        const auto filter = c::NodeFactory<c::Filter>::make(access, condition, relation);
        const auto estimated = c::FilterEstimation::estimate(*filter, statistics);
        std::map<std::string, c::CatalogColumnStat> columns;
        if (estimated) {
            for (const auto &entry : estimated->attribute_stats.iterator())
                columns.insert_or_assign(entry.first->name(), entry.second.to_catalog_column_stat(entry.first->name(), entry.first->data_type()));
        }
        auto table = relation->catalog_table();
        if (table) table->stats = c::CatalogStatistics{c::BigInt(pruned->size_in_bytes()),
            estimated ? estimated->row_count : std::optional<c::BigInt>{}, std::move(columns)};
        auto leaf = c::NodeFactory<LogicalRelation>::make(access, replacement, relation->output(), table,
            relation->is_streaming(), relation->get_stream());
        leaf->copy_tags_from(*relation);
        Ptr child = leaf;
        // Retain ORIGINAL filters, including pruning predicates, for physical
        // planning and residual evaluation. Normalization is not query removal.
        if (!matched->filters.empty()) {
            condition = matched->filters.front();
            for (size_t i = 1; i < matched->filters.size(); ++i)
                condition = c::NodeFactory<c::And>::make(access, condition, matched->filters[i]);
            child = c::NodeFactory<c::Filter>::make(access, condition, child);
        }
        return c::NodeFactory<c::Project>::make(access, matched->projects, child);
    });
}
} // namespace lemo::execution::datasources
