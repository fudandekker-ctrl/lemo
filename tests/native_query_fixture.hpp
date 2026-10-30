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
// Typed query data only. All binding, validation and planning use production APIs.
inline Expression query_column(const NativeQuery &query, uint32_t input, const std::string &name) {
    const auto &source=query.native_blocks.at(0).inputs.at(input-1);
    return bind_column(input,source.alias,source.schema,name);
}
inline void query_outputs(NativeQuery &query, const std::vector<BoundProjection> &outputs) {
    auto &block=query.native_blocks.at(0);block.projections=outputs;block.output_schema.clear();
    for(const auto &output:outputs)block.output_schema.push_back({static_cast<uint32_t>(block.output_schema.size()+1),output.name,output.expression->type,output.expression->nullable});
    query.relational->output_schema=block.output_schema;
}
inline Expression join_key_fixture(Expression left, Expression right, bool null_safe=false) {
    return null_safe?scalar_expression("not",{scalar_expression("distinct_from",{left,right})}):comparison_expression("=",left,right);
}
inline NativeQuery join_query_fixture(const TableCatalog &tables, const std::string &left,
                                      const std::string &right, NativeJoinKind kind=NativeJoinKind::Inner,
                                      bool null_safe=false) {
    auto query=scan_query_fixture(left,tables.at(left));auto &block=query.native_blocks[0];
    const auto &source=tables.at(right);
    TableDefinition fixed({},source.schema);fixed.snapshot=source.snapshot;
    query.relational->relations.push_back({2,right,"r",fixed});block.inputs.push_back({2,0,"r",source.schema});
    block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
    block.joins.push_back({0,1,2,kind,join_key_fixture(query_column(query,1,"k"),query_column(query,2,"k"),null_safe)});block.join_root=3;
    return query;
}
inline Expression aggregate_reference(const DataType &type, uint32_t slot, bool nullable=true) {
    BoundExpression value{ExpressionKind::Scalar,type,nullable};value.name="__cspark_native_aggregate";value.integer=slot;
    return std::make_shared<const BoundExpression>(value);
}
} // namespace cspark::test
