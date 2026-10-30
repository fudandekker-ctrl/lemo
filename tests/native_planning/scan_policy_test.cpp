#include "cspark/plan/native_query.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/table/table.hpp"
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <unistd.h>

namespace fs = std::filesystem;
using namespace cspark;
namespace {
void check(bool value,const std::string &message){if(!value)throw std::runtime_error(message);}
NativeQuery query(const Schema &schema) {
    TableDefinition binding;binding.schema=schema;
    NativeQuery result;result.format_version=3;result.native_query=true;result.native_query_version=19;result.native_root=1;result.relational=LogicalPlan{};
    result.relational->relations={{1,"scan","s1",binding}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",schema}};block.joins={{1,0,0,NativeJoinKind::Inner,{}}};block.join_root=1;block.output_schema=schema;
    for(const auto &field:schema)block.projections.push_back({field.name,bind_column(1,"s1",schema,field.name)});
    result.native_blocks={block};result.relational->output_schema=schema;return result;
}
size_t source_tasks(const ExecutionPlan &plan) {
    size_t tasks=0;for(const auto &stage:plan.stages)for(const auto &task:stage.tasks)
        if(std::any_of(task.inputs.begin(),task.inputs.end(),[](const auto &input){return !input.producer && !input.empty;}))++tasks;
    return tasks;
}
}
int main() {
    const auto root=fs::temp_directory_path()/("cspark-native-scan-policy-"+std::to_string(getpid()));
    try {
        check(fs::create_directory(root),"test directory exists");
        DuckDBExecutor writer((root/"writer").string());const auto large=root/"row groups.parquet";
        writer.query("COPY (SELECT i::INTEGER AS id FROM range(6144) t(i)) TO "+sql_string(large.string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
        const auto fixed=discover_parquet_table({large});check(fixed.file_row_groups.at(large.string()).size()==3,"fixture needs three row groups");
        const auto bound=query(fixed.schema);
        const auto run=[&](const TableDefinition &source,const ScanPlanningOptions &scan,const std::string &name){
            const auto partitioned=plan_source_partitions(source,scan);NativePlanningOptions options;
            options.source_partitioner=[scan](const TableDefinition &table){return plan_source_partitions(table,scan);};
            const auto native=compile_native_query(bound,{{"scan",source}},2,options);
            check(source_tasks(native)==partitioned.groups.size(),name+": native compiler ignored scan partition callback");
            if(!partitioned.reason.empty())check(describe_plan(native).find(partitioned.reason)!=std::string::npos,"native plan lost configured scan reason");
            return partitioned;
        };
        check(run(fixed,{},"default").groups.size()==1,"default scan grouping changed");
        const auto split=run(fixed,{1,0,0},"split");check(split.groups.size()==3,"small scan target did not split row groups");
        check(split.groups[0][0].range && split.groups[0][0].range->begin==0 && split.groups[2][0].range->end==6144,"split ranges lost fixed coverage");
        run(fixed,{128ULL*1024*1024,0,3},"minimum");
        const auto second=root/"second.parquet";writer.query("COPY (SELECT 7::INTEGER AS id) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
        const auto multiple=discover_parquet_table({large,second});run(multiple,{128ULL*1024*1024,128ULL*1024*1024,0},"open-cost");
        check(compile_native_query(bound,{{"scan",fixed}},2).stages.size()>0,"default native API no longer works without callback");
        fs::remove_all(root);std::cout<<"PASS native scan policy, fixed row groups and production partition callback\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<"\nretained "<<root<<'\n';return 1;}
}
