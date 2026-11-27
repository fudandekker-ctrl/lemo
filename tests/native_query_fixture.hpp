#include "expression_builders.hpp"
#pragma once
#include "lemo/plan/native_query.hpp"
#include "lemo/plan/source_binding.hpp"

namespace lemo::test {
inline NativeQuery scan_query_fixture(const std::string &name, const TableDefinition &source) {
    NativeQuery query;  query.native_query_version = 19;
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

}
// Profile 0: whole partition; 1: ROWS prefix; 2: RANGE peer prefix.
inline NativeQuery basic_aggregate_window_query(const TableDefinition &source,bool partitioned,unsigned profile) {
    auto query=scan_query_fixture("window_source",source);query.native_query_version=20;
    auto &block=query.native_blocks[0];auto outputs=block.projections;
    const std::vector<std::string> names{"count_star","count","sum","avg","min","max"};
    for(size_t i=0;i<names.size();++i) {
        NativeQueryWindow window;window.function=names[i];
        window.type=i==2?DataType{TypeKind::Decimal,38,0}:i==3?DataType{TypeKind::Double}:DataType{TypeKind::BigInt};
        if(i)window.arguments={query_column(query,1,"value")};
        if(partitioned)window.partitions={query_column(query,1,"grp")};
        if(profile) {
            window.order={{query_column(query,1,"key"),false,true}};
            if(profile==1)window.order.push_back({query_column(query,1,"value"),false,true});
            window.end=NativeWindowBoundary::CurrentRow;
            window.frame_unit=profile==2?NativeWindowFrameUnit::Range:NativeWindowFrameUnit::Rows;
        } else window.end=NativeWindowBoundary::UnboundedFollowing;
        block.windows.push_back(window);
        BoundExpression slot{ExpressionKind::Scalar,window.type,i>1};slot.name="__cspark_native_window";slot.integer=i+1;
        outputs.push_back({"w"+std::to_string(i),std::make_shared<const BoundExpression>(std::move(slot))});
    }
    query_outputs(query,outputs);return query;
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
// The two filter branches deliberately reference the same two-port Union.
inline NativeQuery diamond_query_fixture(const TableDefinition &source) {
    auto query=scan_query_fixture("diamond_left",source);auto &blocks=query.native_blocks;
    blocks[0].output_schema=source.schema;
    query.relational->relations.push_back({2,"diamond_right","s",TableDefinition({},source.schema)});
    auto right=blocks[0];right.inputs[0].source=2;blocks.push_back(right);
    NativeQueryBlock combined;combined.kind=NativeQueryKind::UnionAll;combined.left=1;combined.right=2;combined.output_schema=source.schema;
    blocks.push_back(combined);
    for(bool upper:{false,true}) {
        NativeQueryBlock branch;branch.inputs={{0,3,"shared",source.schema}};
        branch.joins={{1,0,0,NativeJoinKind::Inner,{}}};branch.join_root=1;branch.output_schema=source.schema;
        const auto key=bind_column(1,"shared",source.schema,"k");
        branch.filter=comparison_expression(upper?"<=":">=",key,integer_expression(upper?2:1));
        for(const auto &field:source.schema)branch.projections.push_back({field.name,bind_column(1,"shared",source.schema,field.name)});
        blocks.push_back(branch);
    }
    combined.left=4;combined.right=5;blocks.push_back(combined);query.native_root=6;return query;
}
inline Expression aggregate_reference(const DataType &type, uint32_t slot, bool nullable=true) {
    BoundExpression value{ExpressionKind::Scalar,type,nullable};value.name="__cspark_native_aggregate";value.integer=slot;
    return std::make_shared<const BoundExpression>(value);
}
} // namespace lemo::test
