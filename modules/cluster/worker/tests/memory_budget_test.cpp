#include "lemo/common/environment.hpp"
#include "../src/memory_admission.hpp"
#include "../src/task_runtime.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_task_fragment_fixture.hpp"
#include <sys/mman.h>
#include <array>
#include <future>
#include <iostream>
#include <thread>

using namespace lemo;
namespace fs=std::filesystem;
namespace {
constexpr uint64_t mib=1024*1024;
void require(bool value,const std::string &message) {if(!value)throw std::runtime_error(message);}
void verify(const std::shared_ptr<const ManagedBuffer> &bytes,uint64_t size) {
    require(bytes->size()==size,"retained output size changed");std::array<char,65536> chunk;
    for(uint64_t offset=0;offset<size;offset+=chunk.size()) {
        const auto n=std::min<uint64_t>(chunk.size(),size-offset);bytes->read(offset,chunk.data(),n);
        require(std::all_of(chunk.begin(),chunk.begin()+n,[](char c){return c=='x';}),"output bytes changed during migration");
    }
}
std::shared_ptr<const ManagedBuffer> fill(ShuffleBlockStore &store,uint64_t bytes) {
    auto sink=store.create("memory-budget");std::array<char,65536> chunk;chunk.fill('x');
    for(uint64_t i=0;i<bytes;i+=chunk.size())sink->append(chunk.data(),std::min<uint64_t>(chunk.size(),bytes-i));
    return sink->seal();
}
void admission() {
    using worker_detail::MemoryAdmission;
    require(MemoryAdmission::effective_limit(0, 0) == 0, "absent bounds enabled RSS gating");
    require(MemoryAdmission::effective_limit(1024, 0) == 1024, "configured bound ignored");
    require(MemoryAdmission::effective_limit(0, 768) == 768, "cgroup-only bound ignored");
    require(MemoryAdmission::effective_limit(1024, 768) == 768, "larger configured bound displaced cgroup");
    require(MemoryAdmission::effective_limit(512, 768) == 512, "larger cgroup displaced configured bound");
    MemoryAdmission gate(1000);
    require(gate.allow(100,100),"normal admission rejected");
    require(!gate.allow(900),"high watermark admitted work");
    require(!gate.allow(850),"pressure lacked hysteresis");
    require(gate.allow(800),"low watermark did not recover");
    require(!gate.allow(850,51) && gate.allow(850,50),"prospective batch headroom ignored");
    require(!gate.allow({}) && !gate.allow(850) && gate.allow(700),"unknown RSS failed open or never recovered");
    MemoryAdmission disabled(0);require(disabled.allow({},UINT64_MAX),"unconfigured process bound changed behavior");
    using worker_detail::TaskRuntime;
    TaskRuntime runtime;TaskRuntime::Admission ready{false,false,false,true,"",2,1};
    RemoteTask task;task.spec.identity={"memory",0,0,0};
    const auto context=[](auto &entry,const auto &){entry.log_context=std::make_shared<const LogContext>();};
    auto first=runtime.admit_locked(task,"one",ready,context);runtime.start_next_locked();
    ready.resource_ready=false;
    require(!runtime.admit_locked(task,"one",ready,context).inserted,"replay charged pressure twice");
    auto second=task;second.spec.identity.task_id=1;bool busy=false;
    try {runtime.admit_locked(second,"two",ready,context);}catch(const WorkerBusy &){busy=true;}
    require(busy && runtime.running_locked()==1 && first.entry->state()=="running" && !first.entry->cancelled(),
        "pressure terminated running task or admitted new work");
    ready.resource_ready=true;require(runtime.admit_locked(second,"two",ready,context).inserted,"released pressure never admitted work");
}
struct Environment {
    std::vector<std::pair<std::string,std::optional<std::string>>> saved;
    void set(const std::string &key,const std::string &value) {
        const auto old=lemo::get_environment(key.c_str());saved.push_back({key,old?std::optional<std::string>(old):std::nullopt});
        setenv(key.c_str(),value.c_str(),1);
    }
    ~Environment(){for(auto it=saved.rbegin();it!=saved.rend();++it)if(it->second)setenv(it->first.c_str(),it->second->c_str(),1);else unsetenv(it->first.c_str());}
};
void cgroups(const fs::path &root) {
    using worker_detail::MemoryAdmission;
    const auto write=[](const fs::path &file,const std::string &value){fs::create_directories(file.parent_path());std::ofstream(file)<<value;};
    const auto groups=root/"groups",mounts=root/"mountinfo",v1=root/"combined";
    write(groups,"9:cpu,memory:/parent/leaf\n");
    write(mounts,"1 0 0:1 /parent "+v1.string()+" rw - cgroup cgroup rw,cpu,memory\n");
    write(v1/"memory.limit_in_bytes","1024");write(v1/"leaf/memory.limit_in_bytes","768");
    require(MemoryAdmission::cgroup_limit(groups,mounts)==768,"combined mount/subtree mapping missed limit");
    const auto v2=root/"unified space";std::string encoded=v2.string();
    for(size_t at=0;(at=encoded.find(' ',at))!=std::string::npos;at+=4)encoded.replace(at,1,"\\040");
    write(groups,"0::/tenant/leaf\n");write(mounts,"2 0 0:2 / "+encoded+" rw - cgroup2 cgroup rw\n");
    write(v2/"memory.max","max");write(v2/"tenant/memory.max","1536");write(v2/"tenant/leaf/memory.max","4096");
    require(MemoryAdmission::cgroup_limit(groups,mounts)==1536,"unified ancestor/escaped mount limit missed");
    write(groups,"0::/\n");write(mounts,"2 0 0:2 /host/pod "+encoded+" rw - cgroup2 cgroup rw\n");write(v2/"memory.max","512");write(v2/"cgroup.procs",std::to_string(getpid()));
    require(MemoryAdmission::cgroup_limit(groups,mounts)==512,"cgroup namespace root mapping missed limit");
    write(groups,"0::/leaf\n");write(v2/"leaf/memory.max","256");write(v2/"leaf/cgroup.procs",std::to_string(getpid()));
    require(MemoryAdmission::cgroup_limit(groups,mounts)==256,"namespace child mapping missed limit");
    write(v2/"leaf/cgroup.procs","0");
    require(MemoryAdmission::cgroup_limit(groups,mounts)==0,"unrelated subtree mount applied to current process");
    write(groups,"0::/../escape\n");require(MemoryAdmission::cgroup_limit(groups,mounts)==0,"membership escaped mounted subtree");
    Environment environment;environment.set("LEMO_WORKER_PROCESS_MEMORY_BYTES","1024");
    const auto bound = MemoryAdmission::environment_limit();
    require(bound && bound<=1024,"explicit process limit was raised");
    environment.set("LEMO_WORKER_PROCESS_MEMORY_BYTES","0");bool invalid=false;
    try {MemoryAdmission::environment_limit();}catch(const std::invalid_argument &error){invalid=std::string(error.what())=="Worker process memory limit requires a positive decimal byte count";}
    require(invalid,"zero process limit silently disabled protection");
}
void network_pressure(const fs::path &root) {
    const auto resident=worker_detail::MemoryAdmission::rss();require(bool(resident),"RSS unavailable for pressure fixture");
    Environment environment;
    environment.set("LEMO_WORKER_ENGINE_MEMORY_BYTES",std::to_string(32*mib));
    environment.set("LEMO_WORKER_ENGINE_THREADS","2");
    environment.set("LEMO_WORKER_PROCESS_MEMORY_BYTES",std::to_string(*resident+128*mib));
    fs::create_directories(root);
    WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker");server.start();
    DuckDBExecutor db((root/"oracle").string());const auto file=root/"input.parquet";
    db.query("COPY (SELECT 42::BIGINT id) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const StorageSchema fields{{1,"id",{},false}};const TableDefinition source({file},logical_scalar_schema(fields));
    const auto query=lemo::test::scan_query_fixture("input",source);
    RemoteTask task;task.spec.identity={"pressure",0,0,0};
    task.spec.native_fragment=lemo::test::fixed_task_fragment(query,{{"input",source}});
    task.spec.output_directory="/remote/output";task.spec.inputs={{{},0,"file://"+file.string()}};
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};task.files={{}};
    NetworkClient client(server.endpoint(),3000);
    struct Mapping {
        void *data=MAP_FAILED;size_t size=192*mib;
        ~Mapping(){if(data!=MAP_FAILED)munmap(data,size);}
    } pressure;
    pressure.data=mmap(nullptr,pressure.size,PROT_READ|PROT_WRITE,MAP_PRIVATE|MAP_ANONYMOUS,-1,0);
    require(pressure.data!=MAP_FAILED,"pressure mapping failed");
    auto bytes=static_cast<volatile char *>(pressure.data);
    for(size_t i=0;i<pressure.size;i+=4096)bytes[i]=1;
    bool busy=false;try {client.submit(server.incarnation(),task);}catch(const WorkerBusy &){busy=true;}
    require(busy && server.inventory_value().active_attempts.empty(),"RSS pressure accepted or executed new Task");
    munmap(pressure.data,pressure.size);pressure.data=MAP_FAILED;
    client.submit(server.incarnation(),task);
    RemoteStatus status;const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    do {
        status=client.status(server.incarnation(),task.spec.identity);
        require(status.state=="queued" || status.state=="running" || status.state=="succeeded",status.detail());
        require(std::chrono::steady_clock::now()<deadline,"admission did not recover after RSS release");
        if(status.state!="succeeded")std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while(status.state!="succeeded");
    const auto hashes=client.output_hashes(server.incarnation(),*status.result);
    const auto held=client.retain_result(server.incarnation(),*status.result,0,hashes.at(0),30000);
    const auto output=root/"actual.parquet";client.download(held,status.result->outputs.at(0).bytes,output);
    const auto actual="read_parquet("+sql_string(output.string())+")";
    require(db.query("SELECT id FROM "+actual).rows==1 &&
        db.query("SELECT id FROM "+actual+" WHERE id IS DISTINCT FROM 42").rows==0,
        "resumed Task changed its complete row bag or returned NULL");
    require(client.release_result(server.incarnation(),held),"pressure fixture result release failed");
    while(!client.close_query(server.incarnation(),task.spec.identity.query_id)) {
        require(std::chrono::steady_clock::now()<deadline,"pressure fixture query close did not drain");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}
void worker_output_accounting(const fs::path &root) {
    fs::create_directories(root);
    Environment environment;
    environment.set("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",std::to_string(16*mib));
    WorkerNode node(root/"worker",ExecutorResources{2,64*mib,128*mib});
    auto executor=node.open_task();
    const auto input=root/"input.parquet";
    executor->query("COPY (SELECT i::BIGINT id FROM range(128) t(i)) TO "+
                    sql_string(input.string())+" (FORMAT PARQUET)");
    const TableDefinition source({input},LogicalSchema{{1,"id",{},false}});
    const auto query=lemo::test::scan_query_fixture("input",source);
    TaskSpec task;
    task.identity={"output-accounting",0,0,0};
    task.native_fragment=lemo::test::fixed_task_fragment(query,{{"input",source}});
    task.output_directory=root/"output";
    task.inputs={{input,fs::file_size(input)}};
    task.input_ports={{task.native_fragment->sources.at(0).port,{0}}};
    task.output_ports={{0,OutputLayout::Hash,4,0,1}};
    std::vector<MaterializedShuffleBlock> blocks;
    const auto extension_usage=[&] {
        uint64_t bytes=0;
        executor->query("SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag='EXTENSION'",
            [&](duckdb_data_chunk chunk) {
                const auto vector=duckdb_data_chunk_get_vector(chunk,0);
                bytes+=*static_cast<uint64_t *>(duckdb_vector_get_data(vector));
                return true;
            });
        return bytes;
    };
    const auto before=extension_usage();
    node.execute(task,*executor,PartitionWriteMode::Immediate,nullptr,{}, {},false,&blocks);
    const auto result=read_result_manifest(task.output_directory/"manifest.txt");
    validate_result_layout(task,result);
    uint64_t rows=0;
    for(const auto &output:result.outputs)rows+=output.rows;
    require(rows==128 && blocks.size()==4 && node.memory_usage().second>0,
            "fixture did not retain actual encoded Worker Shuffle output");
    require(extension_usage()==before,"Worker Shuffle storage reserved DuckDB EXTENSION memory");
    blocks.clear();
    require(node.memory_usage().second==0,"released Worker Shuffle output kept resident quota");
}
void independent_output_budget(const fs::path &root) {
    auto instance=std::make_shared<DuckDBInstance>((root/"spill").string(),ExecutorResources{2,64*mib,128*mib});
    const auto engine_before=instance->memory_used();
    auto store=std::make_unique<ShuffleBlockStore>(root/"outputs",16*mib,128*mib);
    auto held=fill(*store,8*mib);
    require(store->memory_used()==8*mib && instance->memory_used()==engine_before,
            "encoded Shuffle pages charged the DuckDB budget");
    auto lower=instance->resources();
    lower.memory_bytes=4*mib;
    instance->configure(lower);
    require(instance->resources().memory_bytes==4*mib,"encoded Shuffle pages prevented shrinking DuckDB");
    lower.memory_bytes=64*mib;
    instance->configure(lower);
    verify(held,8*mib);
    std::array<std::future<void>,2> tasks;
    for(auto &task:tasks)task=std::async(std::launch::async,[instance] {
        DuckDBExecutor db(instance);uint64_t rows=0,sum=0;
        db.query("SELECT i::UBIGINT FROM range(100000) t(i) ORDER BY hash(i)",[&](duckdb_data_chunk raw) {
            auto vector=duckdb_data_chunk_get_vector(raw,0);auto data=static_cast<uint64_t *>(duckdb_vector_get_data(vector));
            const auto n=duckdb_data_chunk_get_size(raw);rows+=n;for(uint64_t i=0;i<n;++i)sum+=data[i];return true;
        });
        require(rows==100000 && sum==4999950000ULL,"concurrent task changed result bag");
    });
    for(auto &task:tasks)task.get();
    std::atomic<bool> reading{false},stop_reader{false};
    auto reader=std::async(std::launch::async,[&]{reading=true;while(!stop_reader.load())verify(held,8*mib);});
    struct StopReader {
        std::atomic<bool> &stop;
        ~StopReader(){stop=true;}
    } stop_on_exit{stop_reader};
    const auto reader_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!reading.load()) {
        require(std::chrono::steady_clock::now()<reader_deadline,"migration reader did not start");
        std::this_thread::yield();
    }
    store->request_spill();store->wait_idle();stop_reader=true;reader.get();
    require(store->memory_used()==0,"reader exit failed to return resident quota after migration");
    auto larger=fill(*store,80*mib);store->wait_idle();
    require(store->disk_used()>=80*mib,"output memory limit did not route output to disk");
    verify(held,8*mib);verify(larger,80*mib);
    store->request_spill();store->wait_idle();
    require(store->memory_used()==0,"migration retained resident pages");
    verify(held,8*mib);verify(larger,80*mib);
    held.reset();larger.reset();require(store->disk_used()==0,"output release leaked disk quota");
    std::weak_ptr<DuckDBInstance> weak=instance;
    auto last=fill(*store,1024);store.reset();instance.reset();
    require(weak.expired(),"encoded Shuffle pages retained the database");
    verify(last,1024);
}
}
int main() {
    const auto root=fs::temp_directory_path()/("lemo-memory-budget-"+std::to_string(getpid()));
    try {fs::create_directories(root);admission();cgroups(root/"cgroups");network_pressure(root/"network");independent_output_budget(root);worker_output_accounting(root/"worker-output");
        std::cout<<"PASS independent DuckDB/output quotas, two tasks, spill fallback, retained bytes and admission-only pressure\n";
    } catch(const std::exception &e){std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
    fs::remove_all(root);return 0;
}
