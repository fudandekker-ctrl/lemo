#include "lemo/common/ndv.hpp"
#include "query_internal.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "../shared/fixed_source.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <set>
#include <stdexcept>

namespace lemo::native_query_detail {
namespace d = duckdb;
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
}
namespace {
// Compile-only projection metadata. Fixed source types/identity/statistics stay
// in the existing connection-local native source registry, not a catalog view.
struct QuerySourceState : d::ClientContextState {
    using Projection = std::vector<std::pair<std::string,std::string>>;
    std::map<uint32_t,Projection> projections;
};
constexpr const char *query_sources_key = "lemo_native_query_sources_v1";
}
d::unique_ptr<d::TableRef> logical_source(d::Connection &connection,uint32_t port) {
    const auto sources=connection.context->registered_state->Get<QuerySourceState>(query_sources_key);
    require(sources && sources->projections.count(port),"native query source not registered");
    const auto &projection=sources->projections.at(port);
    const auto input_alias=d::Identifier("__lemo_source_input_"+std::to_string(port));
    auto function=d::make_uniq<d::FunctionExpression>(d::Identifier(native_source_function(port)),
        d::vector<d::unique_ptr<d::ParsedExpression>>{});
    function->SetQualifiedName(d::QualifiedName("system","main",d::Identifier(native_source_function(port))));
    auto input=d::make_uniq<d::TableFunctionRef>();input->function=std::move(function);input->alias=input_alias;
    auto select=d::make_uniq<d::SelectNode>();select->from_table=std::move(input);
    if(projection.empty())select->select_list.push_back(d::make_uniq<d::StarExpression>());
    else for(const auto &column:projection) {
        // Qualify internal columns: a missing physical column must never bind
        // to an enclosing query's same-named column.
        auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(column.first),input_alias);
        value->SetAlias(d::Identifier(column.second));select->select_list.push_back(std::move(value));
    }
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(select);
    return d::make_uniq<d::SubqueryRef>(std::move(statement));
}
namespace {
struct SourceStatistics {
    std::optional<uint64_t> estimated_rows;
    NativeSourceRanges ranges;
};

SourceStatistics source_statistics(const TableDefinition &fixed, uint32_t port,
        const NativeSourceLayout *layout = nullptr, std::optional<size_t> routing_key = {},
        std::optional<size_t> group_key = {}) {
    std::optional<uint64_t> estimated_rows;
    if (fixed.statistics && fixed.statistics->rows_known) {
        require(!fixed.empty_source || fixed.statistics->rows == 0, "empty native source has nonzero row statistics");
        estimated_rows = fixed.statistics->rows;
    }
    NativeSourceRanges ranges;
    if (fixed.statistics) for (size_t index = 0; index < fixed.schema.size(); ++index) {
        const auto &field = fixed.schema.at(index);
        const auto found = fixed.statistics->columns.find(field.id);
        // DuckDB may introduce an internal compression function below
        // GROUP BY when a key has tight bounds. Join and grouping can use
        // different keys of the same input. Exchange lineage requires
        // a direct scan column. Keep cardinality and all other ranges.
        const bool usable = routing_key != index && group_key != index &&
            found != fixed.statistics->columns.end() &&
            statistics_has_exact_range(found->second, field.type);
        log_planning_decision("source_statistics","source_range_decision",[&](LogRecord &record) {
            record.field("source_port",uint64_t(port)).field("column_id",uint64_t(field.id))
                .field("column",field.name).field("usable",uint64_t(usable));
            if (fixed.snapshot && !fixed.file_statistics.empty()) {
                uint64_t ranges = 0, nulls = 0, ndvs = 0;
                for (const auto &[path, stats] : fixed.file_statistics) {
                    const auto it = stats.columns.find(field.id);
                    if (it == stats.columns.end() || it->second.type != field.type) continue;
                    const auto &column = it->second;
                    ranges += statistics_has_exact_range(column, field.type) ||
                              statistics_has_exact_decimal_range(column, field.type);
                    nulls += column.null_count.has_value();
                    ndvs += Ndv::source(stats, field).exact().has_value();
                }
                record.field("fixed_files", uint64_t(fixed.file_statistics.size()))
                    .field("files_with_exact_range", ranges)
                    .field("files_with_null_count", nulls)
                    .field("files_with_distinct_count", ndvs);
            }
            if(found==fixed.statistics->columns.end()) {
                record.field("reason","missing-column-statistics")
                    .field("evidence",statistics_unavailable_name(fixed.statistics->column_evidence.unavailable));
                return;
            }
            if (routing_key == index || group_key == index) record.field("reason", "direct_routing_key");
            const auto &column=found->second;
            record.field("has_minimum",uint64_t(column.minimum.has_value()))
                .field("has_maximum",uint64_t(column.maximum.has_value()))
                .field("range_exact",uint64_t(column.range_exact))
                .field("evidence",statistics_unavailable_name(column.range_evidence.unavailable))
                .field("origin",uint64_t(column.range_evidence.origin));
        });
        if (found == fixed.statistics->columns.end()) continue;
        const auto &column = found->second;
        if (!usable) continue;
        const auto position = layout ? layout->logical_to_physical[index] : index;
        const auto type = decode_duckdb_type(field.type);
        const auto bound = [&](int64_t value) {
            return type == d::LogicalType::DATE ? d::Value::DATE(d::date_t(static_cast<int32_t>(value))) :
                d::Value::BIGINT(value).DefaultCastAs(type);
        };
        ranges.emplace(static_cast<uint32_t>(position), std::make_pair(bound(*column.minimum), bound(*column.maximum)));
    }
    return {estimated_rows, std::move(ranges)};
}

void install_source(d::Connection &connection, const NativeFragmentSource &source,
        const SourceStatistics &statistics, QuerySourceState::Projection projection = {}) {
    auto sources = connection.context->registered_state->GetOrCreate<QuerySourceState>(query_sources_key);
    require(!sources->projections.count(source.port), "native query source already registered");
    register_native_fragment_source(connection, source, statistics.estimated_rows, statistics.ranges);
    sources->projections.emplace(source.port, std::move(projection));
}
} // namespace

void check_fixed_source(const BoundRelation &relation, const TableCatalog &catalog) {
    const auto &fixed = require_fixed_native_source(relation, catalog);
    const auto stats = source_statistics(fixed, relation.id);
    validate_native_fragment_source(native_source_definition(bound_task_source(relation)), stats.ranges);
}

RestoredScan::RestoredScan(d::Connection &connection, const BoundRelation &relation)
    : connection_(connection), relation_(relation), task_(bound_task_source(relation)),
      proxy_(native_source_definition(task_)) {
    register_native_fragment_source(connection_, proxy_);
}

NativeTaskSource RestoredScan::bind(const TableCatalog &catalog, std::optional<size_t> routing_key,
        std::optional<size_t> group_key) && {
    // A proxy lacks field IDs, nullability and snapshot identity. Check
    // the complete original relation before using any receiver statistics.
    const auto &fixed = require_fixed_native_source(relation_, catalog);
    install_source(connection_, proxy_, source_statistics(fixed, task_.port, nullptr, routing_key, group_key));
    return std::move(task_);
}

NativeTaskSource bind_fixed_source(d::Connection &connection, const BoundRelation &relation,
        const TableCatalog &catalog, bool analysis_only, const NativePlanningOptions &options) {
    const auto &fixed = require_fixed_native_source(relation, catalog, analysis_only);
    auto physical = bound_task_source(relation);
    auto layout = options.source_layout ? options.source_layout(physical.identity, fixed) : std::optional<NativeSourceLayout>{};
    QuerySourceState::Projection projection;
    if (layout) {
        validate_table_storage_schema(layout->physical_schema);
        require(layout->logical_to_physical.size() == physical.schema.size(), "native source layout mapping width");
        projection.reserve(physical.schema.size());
        std::set<uint32_t> used;
        for (size_t index = 0; index < physical.schema.size(); ++index) {
            const auto position = layout->logical_to_physical[index];
            require(position < layout->physical_schema.size() && used.insert(position).second,
                "native source layout mapping position");
            const auto &field = layout->physical_schema[position];
            const auto &expected = physical.schema[index];
            require(field.name == expected.name && field.type == expected.type && (!field.nullable || expected.nullable),
                "native source layout logical field mismatch");
            projection.emplace_back(field.name, expected.name);
        }
    }
    const auto stats = source_statistics(fixed, physical.port, layout ? &*layout : nullptr);
    if (layout) physical.schema = std::move(layout->physical_schema);
    install_source(connection, native_source_definition(physical), stats, std::move(projection));
    return physical;
}

std::vector<NativeTaskSource> bind_sources(d::Connection &connection, const NativeQuery &query,
        const TableCatalog &fixed, const NativePlanningOptions &options) {
    std::vector<NativeTaskSource> sources;
    sources.reserve(query.relational->relations.size());
    for (const auto &relation : query.relational->relations)
        sources.push_back(bind_fixed_source(connection, relation, fixed, query.native_analysis_only, options));
    return sources;
}
} // namespace lemo::native_query_detail
