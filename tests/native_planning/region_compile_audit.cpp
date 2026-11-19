#include "cspark/cli/query_planning.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/native_planning/physical.hpp"
#include "cspark/master/planning.hpp"
#include "../../src/master/planning/physical_compilation.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <new>
#include <sys/resource.h>
#include <unistd.h>

// Fixture-only observer. This does not cover malloc, DuckDB's private allocator,
// mmap, live memory or RSS. Counts are collected separately from timing rounds.
namespace allocation_probe {
std::atomic<bool> enabled{false};
std::atomic<uint64_t> calls{0}, bytes{0};
void record(size_t n) noexcept {
    if(enabled.load(std::memory_order_relaxed)) {
        calls.fetch_add(1,std::memory_order_relaxed);bytes.fetch_add(n,std::memory_order_relaxed);
    }
}
}
void *operator new(std::size_t n) {
    if(auto *p=std::malloc(n?n:1)){allocation_probe::record(n);return p;}throw std::bad_alloc();
}
void *operator new[](std::size_t n){return ::operator new(n);}
void operator delete(void *p) noexcept {std::free(p);}
void operator delete[](void *p) noexcept {std::free(p);}
void operator delete(void *p,std::size_t) noexcept {std::free(p);}
void operator delete[](void *p,std::size_t) noexcept {std::free(p);}
void *operator new(std::size_t n,std::align_val_t a) {
    void *p=nullptr;if(posix_memalign(&p,static_cast<size_t>(a),n?n:1))throw std::bad_alloc();
    allocation_probe::record(n);return p;
}
void *operator new[](std::size_t n,std::align_val_t a){return ::operator new(n,a);}
void operator delete(void *p,std::align_val_t) noexcept {std::free(p);}
void operator delete[](void *p,std::align_val_t) noexcept {std::free(p);}
void operator delete(void *p,std::size_t,std::align_val_t) noexcept {std::free(p);}
void operator delete[](void *p,std::size_t,std::align_val_t) noexcept {std::free(p);}

namespace {
using namespace cspark;
namespace fs=std::filesystem;
namespace p=cspark::physical;
using Clock=std::chrono::steady_clock;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
double cpu_ms(){rusage u{};check(!getrusage(RUSAGE_SELF,&u),"getrusage");return
    1000.0*(u.ru_utime.tv_sec+u.ru_stime.tv_sec)+(u.ru_utime.tv_usec+u.ru_stime.tv_usec)/1000.0;}
TableDefinition source(const std::string &name,unsigned width) {
    Schema schema{{1,"k",{TypeKind::BigInt},true},{2,"v",{TypeKind::BigInt},true}};
    for(unsigned i=2;i<width;++i)schema.push_back({i+1,"c"+std::to_string(i),{TypeKind::BigInt},true});
    TableDefinition result({},schema);
    for(unsigned i=0;i<16;++i)result.files.push_back("/mock-region-audit/"+name+"-"+std::to_string(i)+".parquet");
    return result;
}
void audit(const fs::path &directory) {
    fs::create_directories(directory);std::ofstream output(directory/"samples.json");output<<"{\"allocation_domain\":\"observable process C++ new requests; not all DuckDB allocations\",\"samples\":[";
    bool first=true;
    for(const std::string name:{"scan","wide_projection","join","diamond"}) {
        TableCatalog tables{{"l",source("l",name=="wide_projection"?48:8)},{"r",source("r",8)}};
        NativeQuery query;
        if(name=="join")query=test::join_query_fixture(tables,"l","r");
        else if(name=="diamond") {tables["diamond_left"]=tables.at("l");tables["diamond_right"]=tables.at("l");query=test::diamond_query_fixture(tables.at("l"));}
        else {
            query=test::scan_query_fixture("l",tables.at("l"));
            if(name=="wide_projection") {
                std::vector<BoundProjection> columns;
                for(const auto &column:tables.at("l").schema)columns.push_back({column.name,
                    arithmetic_expression(ExpressionKind::Add,test::query_column(query,1,column.name),integer_expression(7))});
                test::query_outputs(query,columns);
            }
        }
        auto build=build_native_physical_query(query,tables);
        auto session=std::shared_ptr<NativePlanningSession>(std::move(build.session));
        if(name=="scan") {
            bool rejected=false;
            try {(void)prepare_native_adaptive_fragment(session,{});}
            catch(const std::invalid_argument &error) {
                rejected=std::string(error.what())=="missing checked adaptive computation";
            }
            check(rejected,"adaptive inspection accepted a missing checked computation");
        }
        auto prepared=p::prepare_physical_plan(std::move(build.plan));
        const auto partitions=p::lower_physical_partitions(prepared);
        std::vector<p::FragmentRequest> requests;
        std::vector<std::shared_ptr<const TaskComputationBase>> leaves;
        const auto lowered=p::lower_physical_stages(prepared,partitions,[&](const p::FragmentRequest &request) {
            requests.push_back(request);
            auto encoded=encode_native_region(*session,request);
            // Match the production CLI factory: the encoder may return a raw
            // fragment, so establish evidence before handing it to lowering.
            encoded.checked=make_task_computation_base(encoded.fragment);
            leaves.push_back(encoded.checked);
            return encoded;
        });
        check(!requests.empty()&&!lowered.execution.stages.empty(),"empty mock compiler input");
        if(name=="scan") {
            namespace c=p::compilation;
            const auto source_request=std::find_if(requests.begin(),requests.end(),[](const auto &r){return bool(r.source);});
            check(source_request!=requests.end(),"singleton fixture has no source");
            auto encoded=encode_native_region(*session,*source_request);
            NativeExecutionRegionNode node{71,encoded.fragment,{}};
            for(const auto &port:encoded.ports)node.inputs.push_back({port.native_port,0,port.native_port,{}});
            encoded.fragment=make_native_region_base({{node},{{0,1}}},encoded.fragment.sources)->fragment();
            // Legal whitespace is deliberately not canonical. A final singleton
            // must keep the factory value, not merely an equivalent decoded DAG.
            encoded.fragment.payload+=" \n";
            encoded.checked=make_task_computation_base(encoded.fragment);
            const auto original=encoded.checked;
            c::PhysicalComputationPlan graph;
            graph.identity=prepared.plan().identity();graph.session=prepared.plan().session();
            graph.execution.result_stage=1;
            c::PhysicalComputation computation;computation.id=1;computation.request=*source_request;
            computation.partitions.push_back({});graph.computations.push_back(std::move(computation));
            unsigned calls=0;
            auto selected=c::plan_execution_regions(std::move(graph),prepared);
            auto compiled=c::compile_execution_regions(std::move(selected),[&](const auto &){++calls;return encoded;});
            const auto final=c::expand_execution_tasks(std::move(compiled));
            check(calls==1 && final.execution.stages.size()==1,"singleton changed factory work or stage count");
            check(final.execution.stages[0].checked_computations.at(0)==original &&
                same_native_task_fragment(*final.execution.stages[0].native_fragment,original->fragment()),
                "already-final factory region was reencoded");
        }
        size_t retained_leaves=0;
        for(const auto &stage:lowered.execution.stages) {
            check(stage.checked_computations.size()==stage.native_variants.size()+1,
                "final region lost a checked variant");
            for(size_t variant=0;variant<stage.checked_computations.size();++variant) {
                const auto &checked=stage.checked_computations[variant];
                const auto &fragment=variant?stage.native_variants.at(variant-1):*stage.native_fragment;
                check(same_native_task_fragment(checked->fragment(),fragment),"final variant differs from its evidence");
                const auto verify_leaf=[&](const auto &leaf) {
                    check(std::find(leaves.begin(),leaves.end(),leaf)!=leaves.end(),
                        "region rebuilt a leaf instead of retaining factory evidence");
                    ++retained_leaves;
                };
                if(const auto &region=checked->region()) {
                    check(region->nodes.size()==checked->children().size(),"region child proof count changed");
                    for(size_t i=0;i<region->nodes.size();++i) {
                        verify_leaf(checked->children()[i]);
                        check(same_native_task_fragment(region->nodes[i].fragment,checked->children()[i]->fragment()),
                            "region changed a leaf encoding");
                    }
                } else verify_leaf(checked);
            }
        }
        check(retained_leaves>=leaves.size(),"region lost a compiled computation");
        // This is a complete protocol value, useful for baseline/candidate
        // comparison; fixed query identity excludes diagnostic timing.
        const auto final_plan_sha256=fingerprint_bytes(encode_plan(lowered.execution,"region-audit")).sha256;

        // Only descriptors are mocked. No files are created or opened, and no
        // fragments, tasks, Worker, PG, network, or business rows are executed.
        std::vector<NativeTaskFragment> expected;
        for(const auto &request:requests)expected.push_back(p::compilation::compile_fragment(request,[&](const auto &r){return encode_native_region(*session,r);}).fragment);
        for(unsigned round=0;round<8;++round) {
            const bool allocation=round==7;const bool warmup=round<2;
            allocation_probe::calls=0;allocation_probe::bytes=0;allocation_probe::enabled=allocation;
            const auto cpu_begin=cpu_ms();const auto begin=Clock::now();
            std::vector<NativeTaskFragment> actual;
            for(const auto &request:requests)actual.push_back(p::compilation::compile_fragment(request,[&](const auto &r){return encode_native_region(*session,r);}).fragment);
            const auto elapsed=std::chrono::duration<double,std::milli>(Clock::now()-begin).count();const auto cpu=cpu_ms()-cpu_begin;
            allocation_probe::enabled=false;const auto calls=allocation_probe::calls.load(),bytes=allocation_probe::bytes.load();
            check(actual.size()==expected.size(),"fragment work changed");
            for(size_t i=0;i<actual.size();++i) {
                // Repeated independent encodes must keep complete owned values,
                // including payload, local ports, schema and capability contracts.
                check(same_native_task_fragment(actual[i],expected[i]),"repeated encoding changed owned fragment");
                check(actual[i].output_schema==requests[i].output_schema,"output schema changed");
            }
            std::string canonical;
            for(const auto &fragment:actual)canonical+=encode_native_task_fragment(fragment);
            const auto work_sha256=fingerprint_bytes(canonical).sha256;
            if(!first)output<<',';first=false;
            output<<"{\"case\":"<<std::quoted(name)<<",\"round\":"<<round<<",\"warmup\":"<<(warmup?"true":"false")
                <<",\"allocation\":"<<(allocation?"true":"false")<<",\"fragments\":"<<requests.size()
                <<",\"final_plan_sha256\":"<<std::quoted(final_plan_sha256)
                <<",\"wall_ms\":"<<std::setprecision(12)<<elapsed<<",\"cpu_ms\":"<<cpu
                <<",\"work_sha256\":"<<std::quoted(work_sha256)<<",\"new_calls\":"<<calls<<",\"new_requested_bytes\":"<<bytes<<'}';
        }
    }
    output<<"]}\n";output.close();check(bool(output),"audit report write failed");
    std::cout<<"Region compile audit: "<<(directory/"samples.json")<<'\n';
}
}
int main(int argc,char **argv) {
    try {
        check(argc==2,"audit output root required");
        allocation_probe::enabled=true;
        void *calibration=::operator new(4096);
        allocation_probe::enabled=false;
        ::operator delete(calibration);
        check(allocation_probe::calls==1 && allocation_probe::bytes==4096,"C++ allocation observer calibration failed");
        const auto id=std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count())+"-"+std::to_string(getpid());
        audit(fs::path(argv[1])/id);return 0;
    }catch(const std::exception &error){allocation_probe::enabled=false;std::cerr<<error.what()<<'\n';return 1;}
}
