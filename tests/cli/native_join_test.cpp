#include "cspark/master/planning.hpp"
#include "cspark/native_planning/query.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/table/table.hpp"
#include "cspark/worker/server.hpp"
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
namespace fs=std::filesystem;
using namespace cspark;
namespace {
void check(bool value,const std::string &reason){if(!value)throw std::runtime_error(reason);}
std::string read(const fs::path &file){std::ifstream in(file);return {std::istreambuf_iterator<char>(in),std::istreambuf_iterator<char>()};}
std::pair<int,std::string> launch(std::vector<std::string> args,const fs::path &log){
    std::vector<char *> argv;for(auto &arg:args)argv.push_back(arg.data());argv.push_back(nullptr);
    posix_spawn_file_actions_t actions;check(posix_spawn_file_actions_init(&actions)==0,"spawn actions init");
    const auto opened=posix_spawn_file_actions_addopen(&actions,STDOUT_FILENO,log.c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
    const auto redirected=posix_spawn_file_actions_adddup2(&actions,STDOUT_FILENO,STDERR_FILENO);
    pid_t pid=-1;const auto error=opened?opened:redirected?redirected:posix_spawn(&pid,args.front().c_str(),&actions,nullptr,argv.data(),environ);
    posix_spawn_file_actions_destroy(&actions);check(error==0,"cannot launch native Join CLI");int status=0;pid_t waited;
    do{waited=waitpid(pid,&status,0);}while(waited<0 && errno==EINTR);
    check(waited==pid && WIFEXITED(status),"native Join CLI terminated abnormally");return {WEXITSTATUS(status),read(log)};
}
BoundPlan query(const Schema &source,NativeJoinKind kind){
    TableDefinition definition;definition.schema=source;BoundPlan plan;plan.format_version=3;plan.native_query=true;plan.native_query_version=19;plan.native_root=1;plan.relational=LogicalPlan{};
    plan.relational->relations={{1,"left_input","s1",definition},{2,"right_input","s2",definition}};
    NativeQueryBlock block;block.inputs={{1,0,"s1",source},{2,0,"s2",source}};
    block.joins={{1,0,0,NativeJoinKind::Inner,{}},{2,0,0,NativeJoinKind::Inner,{}},{0,1,2,kind,comparison_expression("=",bind_column(1,"s1",source,"k"),bind_column(2,"s2",source,"k"))}};block.join_root=3;
    for(uint32_t side=1;side<=2;++side)for(const auto &field:source){const auto name=(side==1?"l":"r")+field.name;block.output_schema.push_back({uint32_t(block.output_schema.size()+1),name,field.type,true});block.projections.push_back({name,bind_column(side,"s"+std::to_string(side),source,field.name)});}
    plan.native_blocks={block};plan.relational->output_schema=block.output_schema;return plan;
}
std::pair<size_t,size_t> exchanges(const std::string &text){
    size_t hashes=0,broadcasts=0;std::istringstream in(text);std::string line;
    while(std::getline(in,line))if(line.rfind("exchange ",0)==0){std::istringstream row(line);std::string tag;uint32_t id,port,kind;row>>tag>>id>>tag>>port>>tag>>kind;if(kind==unsigned(ExchangeKind::Hash))++hashes;if(kind==unsigned(ExchangeKind::Broadcast))++broadcasts;}
    return {hashes,broadcasts};
}
}
int main(int argc,char **argv){
    const auto root=fs::temp_directory_path()/("cspark-native-join-cli-"+std::to_string(getpid()));
    try{
        check(argc==2,"native_join_cli requires cspark executable");check(fs::create_directory(root),"test directory exists");
        DuckDBExecutor oracle((root/"oracle").string());const auto left=root/"left.parquet",right=root/"right.parquet",empty=root/"empty.parquet";
        const std::string left_rows="(VALUES (1::BIGINT,10::BIGINT),(1,10),(2,11),(NULL,12),(3,NULL)) t(k,v)";
        const std::string right_rows="(VALUES (1::BIGINT,20::BIGINT),(1,20),(2,NULL),(NULL,22),(4,23)) t(k,v)";
        oracle.query("COPY (SELECT * FROM "+left_rows+") TO "+sql_string(left.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM "+right_rows+") TO "+sql_string(right.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM "+right_rows+" WHERE false) TO "+sql_string(empty.string())+" (FORMAT PARQUET)");
        const auto schema=discover_parquet_table({left}).schema;
        {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"first"),second({"127.0.0.1",0},"127.0.0.1",root/"second");first.start();second.start();
            const auto run=[&](NativeJoinKind kind,const std::string &strategy,bool empty_build,const std::string &name){
                const auto bound=root/(name+".bound");{std::ofstream out(bound);out<<encode_bound_plan(query(schema,kind));}
                const auto build=empty_build?empty:right;
                const std::vector<std::string> options{"--bound-plan",bound.string(),"--table","left_input="+left.string(),"--table","left_input="+left.string(),"--table","right_input="+build.string(),"--partitions","3","--scan-max-bytes","1","--scan-open-cost-bytes","0","--join-strategy",strategy};
                std::vector<std::string> explain{argv[1],"explain"};explain.insert(explain.end(),options.begin(),options.end());const auto shown=launch(explain,root/(name+"-explain.log"));check(shown.first==0,"native Join explain failed: "+shown.second);
                if(!empty_build && (kind==NativeJoinKind::Inner || kind==NativeJoinKind::Left)){
                    const auto counts=exchanges(shown.second);if(strategy=="broadcast-right")check(counts.second>=1 && !counts.first,"forced broadcast not reflected in Exchanges: "+shown.second);else check(counts.first>=2 && !counts.second,"forced Shuffle not reflected in Exchanges: "+shown.second);
                }
                const auto job=root/name;std::vector<std::string> execute{argv[1],"sql",job.string()};execute.insert(execute.end(),options.begin(),options.end());execute.insert(execute.end(),{"--worker",first.endpoint().str(),"--worker",second.endpoint().str()});const auto done=launch(execute,root/(name+"-execute.log"));check(done.first==0,"native Join execution failed: "+done.second);
                const auto operation=kind==NativeJoinKind::Inner?" JOIN ":kind==NativeJoinKind::Left?" LEFT JOIN ":kind==NativeJoinKind::Right?" RIGHT JOIN ":" FULL JOIN ";
                const auto expected="SELECT l.k,l.v,r.k,r.v FROM read_parquet(["+sql_string(left.string())+","+sql_string(left.string())+"]) l"+operation+"read_parquet("+sql_string(build.string())+") r ON l.k=r.k";
                const auto actual="SELECT * FROM read_parquet("+sql_string((job/"result.parquet").string())+")";int64_t differences=-1;
                oracle.query("SELECT count(*)::BIGINT FROM (("+expected+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+expected+")) d",[&](duckdb_data_chunk chunk){differences=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;});check(differences==0,"native Join lost NULL/duplicate/empty-build bag semantics");
                return shown.second;
            };
            for(const auto &strategy:{"shuffle","broadcast-right"})for(const auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left})run(kind,strategy,false,std::string(strategy)+(kind==NativeJoinKind::Inner?"-inner":"-left"));
            const auto automatic=run(NativeJoinKind::Inner,"auto",false,"auto-inner");check(automatic.find("Auto")!=std::string::npos && automatic.find("conservative")!=std::string::npos,"Auto Join implied an unimplemented size threshold");
            run(NativeJoinKind::Inner,"broadcast-right",true,"empty-inner");run(NativeJoinKind::Left,"broadcast-right",true,"empty-left");
            for(const auto kind:{NativeJoinKind::Right,NativeJoinKind::Full}){const auto shown=run(kind,"broadcast-right",false,kind==NativeJoinKind::Right?"right-fallback":"full-fallback");check(!exchanges(shown).second,"illegal right build used broadcast");check((shown.find("BroadcastRight")!=std::string::npos || shown.find("broadcast-right")!=std::string::npos) && shown.find("fallback")!=std::string::npos,"illegal right-build hint lost its fallback explanation");}
            auto single=query(schema,NativeJoinKind::Inner);single.relational->relations.resize(1);auto &single_block=single.native_blocks[0];single_block.inputs.resize(1);single_block.joins.resize(1);single_block.join_root=1;single_block.projections.resize(2);single_block.output_schema.resize(2);single.relational->output_schema=single_block.output_schema;
            const auto single_file=root/"single.bound";{std::ofstream out(single_file);out<<encode_bound_plan(single);}
            const auto refused=launch({argv[1],"explain","--bound-plan",single_file.string(),"--table","left_input="+left.string(),"--join-strategy","broadcast-right"},root/"single.log");check(refused.first!=0 && (refused.second.find("Join")!=std::string::npos || refused.second.find("join")!=std::string::npos),"single-source broadcast hint was silently ignored");
        }
        fs::remove_all(root);std::cout<<"PASS native CLI Join strategies, actual Exchanges and two-Worker NULL/duplicate/empty bags\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<"\nretained "<<root<<'\n';return 1;}
}
