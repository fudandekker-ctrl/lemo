#include "cspark/catalog/metadata_client.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
#include <algorithm>
#include <fstream>
#include <iostream>
#include <unistd.h>


namespace {
cspark::BoundPlan native_rows(const cspark::TableDefinition &source) {
    using namespace cspark;
    BoundPlan plan;plan.format_version=3;plan.native_query=true;plan.native_query_version=19;plan.native_root=1;plan.relational=LogicalPlan{};
    TableDefinition binding;binding.schema=source.schema;binding.snapshot=source.snapshot;
    plan.relational->relations={{1,"t","s1",binding}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source.schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=source.schema;
    for(const auto &field:source.schema)block.projections.push_back({field.name,bind_column(1,"s1",source.schema,field.name)});
    plan.native_blocks={block};plan.relational->output_schema=source.schema;return plan;
}
}

int main(int argc,char **argv) {
    using namespace cspark;
    try {
        if((argc!=5 && argc!=6) || (argc==6 && std::string(argv[5])!="--native"))throw std::invalid_argument("parquet|metadata INPUT rows|key-two|key-999 OUTPUT");
        TableDefinition source;
        if(std::string(argv[1])=="parquet")source=discover_parquet_table({argv[2]});
        else if(std::string(argv[1])=="metadata"){
            MetadataClient client(Endpoint::parse(argv[2]));MetadataTable table{"local","default","orders"};
            const auto id="test-fixture-"+std::to_string(getpid());auto read=client.acquire(table,id);
            struct Release{MetadataClient &client;MetadataTable table;std::string id;~Release(){try{client.release(table,id);}catch(...){}}} release{client,table,id};
            source.schema=read.schema;source.snapshot=SourceSnapshot{read.table_id,read.revision,read.metadata,read.snapshot};
        }else throw std::invalid_argument("unknown source mode");
        auto plan=argc==6?native_rows(source):source_binding("t",source);const std::string shape=argv[3];
        if(shape!="rows"){
            if(shape!="key-two"&&shape!="key-999")throw std::invalid_argument("unknown metadata fixture shape");
            const auto field=std::find_if(source.schema.begin(),source.schema.end(),[](const auto &f){return f.name=="user_id";});
            if(field==source.schema.end())throw std::invalid_argument("missing user_id");
            if(plan.native_query)plan.native_blocks[0].filter=comparison_expression("=",bind_column(1,"s1",source.schema,field->name),cast_expression(integer_expression(shape=="key-two"?2:999),field->type));
            else {
            auto &root=plan.nodes.back();root.id=3;root.input=2;BoundPlanNode filter;filter.id=2;filter.input=1;filter.kind=BoundNodeKind::Filter;
            filter.predicate=PlanExpression{BoundExprKind::Compare,{TypeKind::Boolean},0,"=",{
                {BoundExprKind::Column,field->type,field->id,{},{}},{BoundExprKind::Integer,{},0,shape=="key-two"?"2":"999",{}}}};
            plan.nodes.insert(plan.nodes.begin()+1,filter);
            }
        }
        validate_bound_plan(plan);std::ofstream out(argv[4]);out<<encode_bound_plan(plan);if(!out)throw std::runtime_error("cannot write metadata fixture");return 0;
    }catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}
}
