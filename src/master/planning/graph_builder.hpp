#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/storage/uri.hpp"
#include <algorithm>
#include <functional>
#include <numeric>
#include <stdexcept>

namespace cspark::typed_lowering {
inline void require(bool ok,const char *message) {
    if(!ok)throw std::invalid_argument(std::string("typed lowering: ")+message);
}
inline Expression column(const ColumnField &field,uint32_t child=0) {
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Column,field.type,field.nullable,child,field.id,{},field.name,0,{}});
}
inline Expression cast(Expression expression,DataType type) {
    if(expression->type==type)return expression;
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Cast,type,expression->nullable,0,0,{},{},0,{expression}});
}
inline Expression coalesce(Expression expression,Expression fallback) {
    require(expression->type==fallback->type,"coalesce type mismatch");
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Coalesce,expression->type,
        expression->nullable && fallback->nullable,0,0,{},{},0,{expression,fallback}});
}
inline Expression rewrite(const Expression &expression,const std::function<Expression(const BoundExpression &)> &bind) {
    if(!expression)return {};
    if(expression->kind==ExpressionKind::Column)return bind(*expression);
    auto result=*expression;result.qualifier.clear();result.children.clear();
    for(const auto &child:expression->children)result.children.push_back(rewrite(child,bind));
    return std::make_shared<const BoundExpression>(std::move(result));
}
inline Expression local(const Expression &expression) {
    return rewrite(expression,[](const BoundExpression &e) {auto result=e;result.relation_id=0;result.qualifier.clear();return std::make_shared<const BoundExpression>(std::move(result));});
}
inline std::vector<uint32_t> domain(uint32_t count) {std::vector<uint32_t> result(count);std::iota(result.begin(),result.end(),0);return result;}
class GraphBuilder {
public:
    explicit GraphBuilder(ScanPlanningOptions scan = {}) : scan_(scan) {scan_.validate();graph.format_version=2;}
    DatasetGraph graph;
    const PartitionedDataset &dataset(uint32_t id) const {
        auto found=std::find_if(graph.datasets.begin(),graph.datasets.end(),[&](const auto &d){return d.id==id;});
        require(found!=graph.datasets.end(),"unknown Dataset");return *found;
    }
    uint32_t source(const TableDefinition &source,const Schema &schema) {
        PartitionedDataset result;result.id=next_dataset_++;result.schema=schema;
        std::vector<PlanInput> files;
        for(const auto &file:source.files) {require(!file.empty(),"empty source file");files.push_back({std::filesystem::absolute(file).lexically_normal(),{}});}
        for(const auto &uri:source.object_uris){validate_object_uri(uri);files.push_back({{},{},uri});}
        require(source.files.empty() || source.object_uris.empty(),"mixed file/object source");
        if(source.empty_source){require(files.empty(),"empty source carries files");files.push_back({{},{},{},true});}
        require(!files.empty(),"source has no ranges");
        const auto target=scan_target_bytes(files,scan_,source.file_statistics);
        if(scan_.max_partition_bytes!=128ULL*1024*1024 || scan_.open_cost_bytes!=4ULL*1024*1024 || scan_.minimum_partitions) {
            if(!graph.strategy_reason.empty())graph.strategy_reason+="; ";
            graph.strategy_reason+="scan dataset="+std::to_string(result.id)+" target_bytes="+std::to_string(target)+
                " max_bytes="+std::to_string(scan_.max_partition_bytes)+" open_cost_bytes="+std::to_string(scan_.open_cost_bytes)+
                " minimum_partitions="+std::to_string(scan_.minimum_partitions);
        }
        bool ordinal_collision=false;
        for(const auto &field:schema) {
            auto name=field.name;
            for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            ordinal_collision|=name=="file_row_number";
        }
        std::vector<PlanInput> whole_files;
        std::vector<std::vector<PlanInput>> splits;
        for(const auto &file:files) {
            const auto identity=file.uri.empty()?file.file.string():file.uri;
            const auto metadata=source.file_row_groups.find(identity);
            const auto statistics=source.file_statistics.find(identity);
            if(ordinal_collision || file.empty || metadata==source.file_row_groups.end() ||
                metadata->second.size()<2 || statistics==source.file_statistics.end() || statistics->second.data_bytes<target) {
                whole_files.push_back(file);continue;
            }
            uint64_t next_row=0,begin=0,bytes=0;
            std::vector<std::vector<PlanInput>> ranges;
            const auto flush=[&] {
                if(begin==next_row)return;
                auto input=file;input.range=ParquetReadRange{begin,next_row};ranges.push_back({std::move(input)});
                begin=next_row;bytes=0;
            };
            for(const auto &group:metadata->second) {
                require(group.row_start==next_row && group.rows<=uint64_t(INT64_MAX)-next_row,"invalid fixed row-group coverage");
                if(!group.rows)continue;
                if(begin!=next_row && (group.compressed_bytes>target || bytes>target-group.compressed_bytes))flush();
                next_row+=group.rows;
                bytes=group.compressed_bytes>UINT64_MAX-bytes?UINT64_MAX:bytes+group.compressed_bytes;
            }
            flush();
            require(next_row==statistics->second.rows,"row groups differ from fixed file statistics");
            // Preserve whole-file fallback for unsplittable/small compressed
            // content or plans whose ranges would exceed metadata bounds.
            if(ranges.size()<2 || splits.size()+ranges.size()+files.size()>10000)whole_files.push_back(file);
            else for(auto &range:ranges)splits.push_back(std::move(range));
        }
        auto groups=group_source_inputs(whole_files,target,scan_.open_cost_bytes,source.file_statistics);
        for(auto &split:splits)groups.push_back(std::move(split));
        for(size_t i=0;i<groups.size();++i){result.logical_partitions.push_back(i);result.source_partitions.push_back({static_cast<uint32_t>(i),std::move(groups[i])});}
        if(source.snapshot)graph.snapshots.push_back(*source.snapshot);
        graph.datasets.push_back(result);return result.id;
    }
    std::vector<uint32_t> apply(LocalPlan plan,std::vector<DatasetDependency> inputs,const std::vector<uint32_t> &partitions) {
        DatasetOperator op;op.id=next_operator_++;op.local_plan=std::move(plan);op.inputs=std::move(inputs);
        std::vector<uint32_t> outputs;
        for(const auto &port:op.local_plan.outputs) {
            auto root=std::find_if(op.local_plan.nodes.begin(),op.local_plan.nodes.end(),[&](const auto &n){return n.id==port.node;});
            require(root!=op.local_plan.nodes.end(),"missing local output root");
            PartitionedDataset d;d.id=next_dataset_++;d.schema=root->schema;d.logical_partitions=partitions;
            outputs.push_back(d.id);op.outputs.push_back({port.id,d.id});graph.datasets.push_back(std::move(d));
        }
        graph.operators.push_back(std::move(op));return outputs;
    }
    uint32_t unary(uint32_t parent,LocalPlanNode node,std::optional<DatasetDependency> dependency={},std::vector<uint32_t> partitions={}) {
        const auto schema=dataset(parent).schema;
        if(partitions.empty())partitions=dataset(parent).logical_partitions;
        LocalPlan plan;plan.inputs={{0,schema}};
        LocalPlanNode input;input.id=0;input.schema=schema;
        node.id=1;node.children={0};node.input_port=0;
        plan.nodes={input,node};plan.outputs={{0,1,true}};
        auto dep=dependency.value_or(DatasetDependency{parent,DependencyKind::Narrow,0,{},0});
        dep.dataset_id=parent;dep.port=0;
        return apply(std::move(plan),{dep},partitions).front();
    }
    uint32_t filter(uint32_t parent,Expression predicate) {
        LocalPlanNode node;node.kind=LocalNodeKind::Filter;node.schema=dataset(parent).schema;node.predicate=std::move(predicate);
        return unary(parent,std::move(node));
    }
    uint32_t exchange(uint32_t parent,ExchangeKind kind,uint32_t buckets=1,uint32_t key=0) {
        auto id=next_exchange_++;graph.exchanges.push_back({id,parent,kind,buckets,key});return id;
    }
    DatasetGraph finish(uint32_t result) {graph.result_dataset=result;validate_dataset_graph(graph);return std::move(graph);}
private:
    ScanPlanningOptions scan_;
    uint32_t next_dataset_=1,next_operator_=1,next_exchange_=1;
};
struct AggregateGroup {ColumnField field;Expression expression;};
struct AggregateSpec {LocalAggregateKind function;ColumnField field;std::optional<Expression> argument;};
struct AggregateQuery {
    std::optional<AggregateGroup> group;
    std::vector<AggregateSpec> aggregates;
    Expression having;
    Schema output_schema;
    std::vector<Expression> outputs;
};
uint32_t append_aggregation(GraphBuilder &builder,uint32_t input,const AggregateQuery &query,uint32_t partitions,
    bool already_partitioned=false);
} // namespace cspark::typed_lowering
