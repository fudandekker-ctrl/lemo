#include "native_fragment_binding_fixture.hpp"
#pragma once
#include "native_query_fixture.hpp"
#include "../modules/query/native_planning/src/query/query_internal.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include "lemo/native_planning/task.hpp"
#include <duckdb/main/relation.hpp>
#include <algorithm>
#include <stdexcept>

namespace lemo::test {
// Scheduling fan-in fixtures consume every parent in one Task. A real global
// order preserves the row bag and supplies a complete-input contract; a plain
// UNION may instead be proven partition-local by the production compiler.
inline NativeQuery ordered_dependency_query_fixture(NativeQuery query) {
    const auto schema = query.native_blocks.at(query.native_root - 1).output_schema;
    NativeQueryBlock ordered;
    ordered.inputs = {{0, query.native_root, "dependency", schema}};
    ordered.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; ordered.join_root = 1;
    ordered.output_schema = schema;
    for (const auto &field : schema) {
        const auto value = bind_column(1, "dependency", schema, field.name);
        ordered.projections.push_back({field.name, value});
        ordered.order.push_back({value, false, false});
    }
    query.native_blocks.push_back(std::move(ordered)); query.native_root = query.native_blocks.size();
    return query;
}
// Fixed Task fixtures own their input/output domain. Bind the query with the
// production compiler and encode its complete native tree; do not select a
// distributed strategy, construct a Stage graph, or translate LocalPlan nodes.
inline NativeTaskFragment fixed_task_fragment(const NativeQuery &query, const TableCatalog &tables,
    const std::string &time_zone = {}) {
    validate_native_query(query);
    duckdb::DBConfig config;
    config.SetOptionByName(duckdb::Identifier("enable_external_access"),duckdb::Value::BOOLEAN(false));
    config.SetOptionByName(duckdb::Identifier("autoload_known_extensions"),duckdb::Value::BOOLEAN(false));
    config.SetOptionByName(duckdb::Identifier("autoinstall_known_extensions"),duckdb::Value::BOOLEAN(false));
    configure_native_planning_kernel(config);
    duckdb::DuckDB database(nullptr,&config);
    duckdb::Connection connection(database);
    if (!time_zone.empty()) {
        const auto result = connection.Query("SET TimeZone = " + duckdb::Value(time_zone).ToSQLString());
        if (result->HasError()) throw std::invalid_argument(result->GetError());
    }
    native_query_detail::register_public_sum_result(connection);
    const auto available = native_query_detail::bind_sources(connection,query,tables);
    auto statement = duckdb::make_uniq<duckdb::SelectStatement>();
    statement->node = native_query_detail::build_query(connection,query);
    auto logical = bind_fragment(connection, std::move(statement));
    const auto used = native_fragment_sources(*logical.root);
    std::vector<NativeTaskSource> sources;
    std::vector<NativeFragmentInput> bindings;
    for (const auto &source : used) {
        const auto found = std::find_if(available.begin(),available.end(),[&](const auto &value) {
            return value.port == source.port && value.identity == source.identity;
        });
        if (found == available.end()) throw std::invalid_argument("fixture native source contract missing");
        sources.push_back(*found);
        bindings.push_back({source,connection.TableFunction(native_source_function(source.port))->GetQueryNode()});
    }
    rebind_native_fragment_inputs(connection,logical,bindings);
    return native_task_fragment(serialize_native_fragment(connection,logical),std::move(sources),
        scalar_storage_schema(query.native_blocks.at(query.native_root-1).output_schema));
}
} // namespace lemo::test
