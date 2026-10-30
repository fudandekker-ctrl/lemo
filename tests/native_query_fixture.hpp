#pragma once
#include "cspark/plan/native_query.hpp"
#include "cspark/plan/source_binding.hpp"

namespace cspark::test {
inline NativeQuery scan_query_fixture(const std::string &name, const TableDefinition &source) {
    NativeQuery query; query.native_query = true; query.native_query_version = 19;
    query.native_root = 1; query.relational = LogicalPlan{};
    TableDefinition fixed({}, source.schema); fixed.snapshot = source.snapshot;
    query.relational->relations = {{1, name, "s", fixed}};
    NativeQueryBlock block; block.inputs = {{1, 0, "s", source.schema}};
    block.joins = {{1, 0, 0, NativeJoinKind::Inner, {}}}; block.join_root = 1;
    for (const auto &field : source.schema) {
        block.projections.push_back({field.name, bind_column(1, "s", source.schema, field.name)});
        auto output = field; output.id = block.output_schema.size() + 1;
        block.output_schema.push_back(output);
    }
    query.relational->output_schema = block.output_schema;
    query.native_blocks = {block}; validate_native_query(query); return query;
}
} // namespace cspark::test
