#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/cli/query_planning.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/server.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <unistd.h>
using namespace lemo;
namespace fs=std::filesystem;
namespace {
void check(bool ok,const char *message){if(!ok)throw std::runtime_error(message);}
using Rows=std::vector<std::vector<std::optional<std::string>>>;
Rows rows(DuckDBExecutor &db,const std::string &sql) {
    Rows result;
    db.query(sql,[&](duckdb_data_chunk chunk) {
        auto &data=*reinterpret_cast<duckdb::DataChunk *>(chunk);
        for(duckdb::idx_t r=0;r<data.size();++r) {
            std::vector<std::optional<std::string>> row;
            for(duckdb::idx_t c=0;c<data.ColumnCount();++c) {
                const auto value=data.GetValue(c,r);row.push_back(value.IsNull()?std::nullopt:std::optional<std::string>(value.ToString()));
            }
            result.push_back(std::move(row));
        }
        return true;
    });return result;
}
bool local_topn(const NativeTaskFragment &fragment) {
    if(fragment.topn && fragment.topn->role==NativeTopNRole::Local)return true;
    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)
        if(local_topn(node.fragment))return true;
    return false;
}
std::map<uint32_t,std::pair<uint64_t,uint64_t>> statistics(const fs::path &path) {
    std::ifstream input(path);check(bool(input),"missing current stage statistics");
    std::map<uint32_t,std::pair<uint64_t,uint64_t>> result;
    std::string line;uint32_t stage=0;bool active=false;
    while(std::getline(input,line)) {
        std::istringstream in(line);std::string kind;in>>kind;
        if(kind=="stage"){check(bool(in>>stage),"invalid stage statistics identity");active=true;result.emplace(stage,std::pair<uint64_t,uint64_t>{});}
        else if(kind=="end_stage")active=false;
        else if(kind=="partition") {
            uint32_t partition;std::string row_label,byte_label;uint64_t count,bytes;
            check(active && bool(in>>partition>>row_label>>count>>byte_label>>bytes) && row_label=="rows" && byte_label=="stored_bytes",
                "invalid selected partition statistics");
            result.at(stage).first+=count;result.at(stage).second+=bytes;
        }
    }
    return result;
}
void run(DuckDBExecutor &db,const fs::path &root,WorkerServer &first,WorkerServer &second) {
    constexpr uint64_t total=3000,limit=5;
    const Schema schema{{1,"id",{},false},{2,"payload",{TypeKind::Varchar},false}};
    for(unsigned partitions:{1u,3u,6u}) {
        std::vector<fs::path> files;std::string source="read_parquet([";
        for(unsigned part=0;part<partitions;++part) {
            auto file=root/("data-"+std::to_string(partitions)+"-"+std::to_string(part)+".parquet");
            db.query("COPY (SELECT i::BIGINT id,repeat(md5(i::VARCHAR),4) payload FROM range(3000) t(i) WHERE i%"+
                std::to_string(partitions)+"="+std::to_string(part)+") TO "+sql_string(file.string())+" (FORMAT PARQUET)");
            if(part)source+=",";source+=sql_string(file.string());files.push_back(file);
        }
        source+="])";
        const TableCatalog tables{{"deep",TableDefinition(files,schema)}};
        for(uint64_t offset:{0u,100u,1000u,4000u,10000u}) {
            const auto expected=rows(db,"SELECT * FROM "+source+" ORDER BY id LIMIT 5 OFFSET "+std::to_string(offset));
            const auto expected_count=offset>=total?0:std::min(limit,total-offset);
            check(expected.size()==expected_count,"reference slice count differs from arithmetic");
            for(bool enabled:{false,true}) {
                auto query=test::scan_query_fixture("deep",tables.at("deep"));
                query.native_blocks[0].order={{test::query_column(query,1,"id"),false,false}};
                query.native_blocks[0].has_slice=true;query.native_blocks[0].limit=limit;query.native_blocks[0].offset=offset;
                NativePlanningOptions options;options.optimizer.rules[NativeOptimizerRule::DistributedTopN]=enabled;
                if (!enabled && partitions > 1 && offset <= 4000) {
                    bool rejected = false;
                    try { (void)compile_native_query(query,tables,partitions,options); }
                    catch (const physical::PhysicalCapabilityUnavailable &error) {
                        rejected = std::string(error.what()).find("global TopN would gather input rows") != std::string::npos;
                    }
                    check(rejected,"disabled TopN allowed complete multi-partition source input");
                    std::cout << "TOPN_OFFSET partitions=" << partitions << " offset=" << offset
                              << " enabled=0 planning_rejected=1\n";
                    continue;
                }
                const auto plan=compile_native_query(query,tables,partitions,options);
                std::set<uint32_t> candidates;
                for(const auto &stage:plan.stages)if(stage.native_fragment && local_topn(*stage.native_fragment)) {
                    check(stage.tasks.size()==partitions,"candidate input partition count changed");candidates.insert(stage.id);
                }
                check(candidates.size()<=1 && (enabled || candidates.empty()),"TopN switch/candidate stage identity changed");
                if(enabled && offset<=4000)check(candidates.size()==1,"candidate measurement did not exercise distributed TopN");
                // The 10000 control may select another legal family in the
                // pinned kernel; do not report its output as local TopN data.
                const bool local_candidates=!candidates.empty();
                const auto job=root/("query-"+std::to_string(partitions)+"-"+std::to_string(offset)+"-"+std::to_string(enabled));
                test::RegisteredCoordinator coordinator(job,{first.endpoint(),second.endpoint()});
                const auto began=std::chrono::steady_clock::now();const auto artifact=coordinator.execute(plan);
                const auto elapsed=std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now()-began).count();
                const auto actual=rows(db,"SELECT * FROM read_parquet("+sql_string(artifact.string())+")");
                check(actual==expected,"distributed deep OFFSET differs from ordered reference");
                for(size_t i=0;i<actual.size();++i)check(actual[i][0]==std::to_string(offset+i),"OFFSET applied more than once or changed rank");
                const auto stats=statistics(job/"stage-statistics.txt");
                uint64_t candidate_rows=0,candidate_bytes=0;
                for(auto id:candidates){candidate_rows+=stats.at(id).first;candidate_bytes+=stats.at(id).second;}
                if(local_candidates)check(candidate_rows==partitions*std::min(total/partitions,limit+offset),"local candidate count differs from independent bound");
                std::cout<<"TOPN_OFFSET partitions="<<partitions<<" offset="<<offset<<" enabled="<<enabled
                    <<" input_rows="<<total<<" result_rows="<<actual.size()<<" local_candidate_rows=";
                if(local_candidates)std::cout<<candidate_rows;else std::cout<<"NA";
                std::cout<<" candidate_encoded_bytes=";
                if(local_candidates)std::cout<<candidate_bytes;else std::cout<<"NA";
                std::cout<<" execute_us="<<elapsed<<'\n';
            }
        }
    }
}
}
int main() {
    fs::path root;
    try {
        auto pattern=(fs::temp_directory_path()/"lemo-topn-offset-XXXXXX").string();const auto path=::mkdtemp(pattern.data());
        check(path!=nullptr,"cannot create TopN measurement root");root=path;
        {
            DuckDBExecutor db((root/"oracle").string());
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",root/"worker-a"),second({"127.0.0.1",0},"127.0.0.1",root/"worker-b");
            first.start();second.start();run(db,root,first,second);
        }
        fs::remove_all(root);return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<" artifacts="<<root<<'\n';return 1;}
}
