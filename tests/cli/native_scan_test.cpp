#include "../native_planning/raw_query_fixture.hpp"
#include "cspark/plan/native_query.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/table/table.hpp"
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <spawn.h>
#include <sstream>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;
namespace fs = std::filesystem;
using namespace cspark;
namespace {
void check(bool value,const std::string &message) {if(!value)throw std::runtime_error(message);}
std::string read(const fs::path &file) {std::ifstream in(file);return {std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};}
std::string explain(const std::string &binary,const fs::path &bound,const std::vector<fs::path> &files,
                    const ScanPlanningOptions &options,const fs::path &log) {
    std::vector<std::string> args{binary,"explain","--native-query",bound.string(),"--scan-max-bytes",std::to_string(options.max_partition_bytes),
        "--scan-open-cost-bytes",std::to_string(options.open_cost_bytes),"--scan-min-partitions",std::to_string(options.minimum_partitions)};
    for(const auto &file:files){args.push_back("--table");args.push_back("scan="+file.string());}
    std::vector<char *> argv;for(auto &arg:args)argv.push_back(arg.data());argv.push_back(nullptr);
    posix_spawn_file_actions_t actions;check(posix_spawn_file_actions_init(&actions)==0,"spawn actions init");
    const auto opened=posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,log.c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
    const auto redirected=posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
    pid_t pid=-1;const auto spawned=opened?opened:redirected?redirected:posix_spawn(&pid,binary.c_str(),&actions,nullptr,argv.data(),environ);
    posix_spawn_file_actions_destroy(&actions);check(spawned==0,"cannot launch native scan CLI");
    int status=0;pid_t waited;do {waited=waitpid(pid,&status,0);}while(waited<0 && errno==EINTR);
    const auto output=read(log);check(waited==pid && WIFEXITED(status) && WEXITSTATUS(status)==0,"native scan CLI failed: "+output);return output;
}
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
size_t explained_tasks(const std::string &text) {size_t count=0;std::istringstream in(text);std::string line;while(std::getline(in,line))if(line.rfind("task ",0)==0)++count;return count;}
}
int main(int argc,char **argv) {
    const auto root=fs::temp_directory_path()/("cspark-native-scan-cli-"+std::to_string(getpid()));
    try {
        check(argc==2,"native_scan_cli requires cspark executable");check(fs::create_directory(root),"test directory exists");
        DuckDBExecutor writer((root/"writer").string());const auto large=root/"row groups.parquet";
        writer.query("COPY (SELECT i::INTEGER AS id FROM range(6144) t(i)) TO "+sql_string(large.string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
        const auto fixed=discover_parquet_table({large});check(fixed.file_row_groups.at(large.string()).size()==3,"fixture needs three row groups");
        const auto bound=query(fixed.schema);const auto wire=root/"query.bound";{std::ofstream out(wire);out<<encode_native_query(bound);}
        const auto run=[&](const TableDefinition &source,const ScanPlanningOptions &scan,const std::string &name){
            const auto partitioned=plan_source_partitions(source,scan);NativePlanningOptions options;
            options.source_partitioner=[scan](const TableDefinition &table){return plan_source_partitions(table,scan);};
            const auto native=compile_native_query(bound,{{"scan",source}},2,options);
            const auto raw=compile_native_sql("SELECT id FROM scan",{{"scan",source}},2,options);
            check(source_tasks(native)==partitioned.groups.size() && source_tasks(raw)==partitioned.groups.size(),"bound/raw native API ignored source partition callback");
            const auto output=explain(argv[1],wire,source.files,scan,root/(name+".log"));
            check(explained_tasks(output)==partitioned.groups.size(),"CLI ignored native scan option: "+output);
            if(!partitioned.reason.empty())check(output.find(partitioned.reason)!=std::string::npos,"CLI lost configured scan reason");
            return partitioned;
        };
        check(run(fixed,{},"default").groups.size()==1,"default scan grouping changed");
        const auto split=run(fixed,{1,0,0},"split");check(split.groups.size()==3,"small scan target did not split row groups");
        check(split.groups[0][0].range && split.groups[0][0].range->begin==0 && split.groups[2][0].range->end==6144,"split ranges lost fixed coverage");
        run(fixed,{128ULL*1024*1024,0,3},"minimum");
        const auto second=root/"second.parquet";writer.query("COPY (SELECT 7::INTEGER AS id) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
        const auto multiple=discover_parquet_table({large,second});run(multiple,{128ULL*1024*1024,128ULL*1024*1024,0},"open-cost");
        check(compile_native_query(bound,{{"scan",fixed}},2).stages.size()>0,"default native API no longer works without callback");
        fs::remove_all(root);std::cout<<"PASS CLI native scan options, fixed row groups and bound/raw compile callback\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<"\nretained "<<root<<'\n';return 1;}
}
