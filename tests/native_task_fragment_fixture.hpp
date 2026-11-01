#pragma once
#include "native_query_fixture.hpp"
#include "cspark/native_planning/physical.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb/main/relation.hpp>
#include <algorithm>
#include <stdexcept>

namespace cspark::test {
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
inline NativeTaskFragment fixed_task_fragment(const NativeQuery &query, const TableCatalog &tables) {
    auto build = build_native_physical_query(query,tables);
    auto logical = build.session->copy_logical_plan();
    const auto used = native_fragment_sources(*logical.root);
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    std::vector<NativeTaskSource> sources;
    std::vector<NativeFragmentInput> bindings;
    for (const auto &source : used) {
        const auto &available = build.session->source_bindings();
        const auto found = std::find_if(available.begin(),available.end(),[&](const auto &value) {
            return value.proxy.port == source.port && value.proxy.identity == source.identity;
        });
        if (found == available.end()) throw std::invalid_argument("fixture native source contract missing");
        sources.push_back(found->proxy);
        register_native_fragment_source(connection,native_source_definition(found->proxy));
        bindings.push_back({source,connection.TableFunction(native_source_function(source.port))->GetQueryNode()});
    }
    rebind_native_fragment_inputs(connection,logical,bindings);
    return native_task_fragment(serialize_native_fragment(connection,logical),std::move(sources),
        query.native_blocks.at(query.native_root-1).output_schema);
}
} // namespace cspark::test
