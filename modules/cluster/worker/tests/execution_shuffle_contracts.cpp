#include "lemo/common/wire_namespace.hpp"
#include "execution_fixture.hpp"
#include "lemo/transport/grpc.hpp"
#include "../src/shuffle_inputs.hpp"
#include "../src/shuffle_input_filesystem.hpp"
#include "../src/scan_preparation.hpp"

#include <cerrno>
#include <cstdio>
#include <system_error>
#if defined(__linux__)
#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace lemo::test::worker_contracts {
namespace {
// The deletion fault must never expose an absent path: the reaper may
// legitimately acknowledge deletion there, before hidden files are restored.
void exchange_paths(const std::filesystem::path &left, const std::filesystem::path &right) {
#if defined(__APPLE__)
    const auto result = ::renamex_np(left.c_str(), right.c_str(), RENAME_SWAP);
#elif defined(__linux__)
    const auto result = ::syscall(SYS_renameat2, AT_FDCWD, left.c_str(), AT_FDCWD, right.c_str(), 2 /* RENAME_EXCHANGE */);
#else
#error Worker cleanup contract requires atomic path exchange
#endif
    if (result != 0) throw std::system_error(errno, std::generic_category(), "exchange cleanup fault paths");
}
// Declare after every future, before launching work: release the resource that
// the loader needs before future destructors wait during exception unwinding.
struct ReleaseReadPermit {
    std::shared_ptr<void> &permit;
    ~ReleaseReadPermit() { permit.reset(); }
};
bool has_download_staging(const std::filesystem::path &directory) {
    for(const auto &entry:std::filesystem::directory_iterator(directory))
        if(entry.path().filename().string().rfind(".lemo-download-",0)==0)return true;
    return false;
}
}

void asynchronous_query_close_contract(DuckDBExecutor &executor,const std::filesystem::path &directory) {
    namespace fs=std::filesystem;
    const auto root=directory/"async-close";fs::create_directories(root);
    const auto input=root/"source.parquet";
    executor.query("COPY (SELECT 42::BIGINT k) TO "+sql_string(input.string())+" (FORMAT PARQUET)");
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker.start();
    NetworkClient client(worker.endpoint(),1000);
    const auto wait_closed=[&](const std::string &query) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!client.close_query(worker.incarnation(),query)) {
            require(std::chrono::steady_clock::now()<deadline,"background query cleanup did not finish");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    };
    require(!client.close_query(worker.incarnation(),"empty-close"),"CloseQuery ran physical cleanup inline");
    wait_closed("empty-close");
    require(client.close_query(worker.incarnation(),"empty-close"),"closed replay requeued cleanup");
    const TableDefinition source({input},{{1,"k",{},false}});
    const auto query=test::scan_query_fixture("close_input",source);
    RemoteTask task;task.spec.identity={"delete-failure",1,0,0};
    task.spec.native_fragment=test::fixed_task_fragment(query,{{"close_input",source}});
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    task.spec.inputs={{{},0,"file://"+input.string()}};task.files={RemoteFile{}};
    task.spec.output_directory="/network/output";
    client.submit(worker.incarnation(),task);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(client.status(worker.incarnation(),task.spec.identity).state!="succeeded" || client.capacity(worker.incarnation()).running) {
        require(std::chrono::steady_clock::now()<deadline,"async-close fixture did not exit execution");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    const auto tasks=root/"worker"/ "tmp" / ("session-" +worker.incarnation())/"tasks",saved=root/"saved-tasks";
    fs::create_directory_symlink("tasks",saved);exchange_paths(tasks,saved);
    require(!client.close_query(worker.incarnation(),"delete-failure"),"failed deletion was acknowledged as closed");
    const auto close_many=[&] {
        for(unsigned i=0;i<8;++i)require(!NetworkClient(worker.endpoint(),1000).close_query(worker.incarnation(),"delete-failure"),
            "concurrent close forgot pending deletion");
    };
    auto one=std::async(std::launch::async,close_many),two=std::async(std::launch::async,close_many);
    one.get();two.get();
    require(!fs::is_empty(saved),"close lost files before cleanup confirmed deletion");
    bool fenced=false;
    try {client.submit(worker.incarnation(),task);}
    catch(const RpcStatusError &error) {
        fenced=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
            error.status.error_message()=="network protocol: query is closed";
    }
    require(fenced,"draining query did not reject submission through its query fence");
    require(client.health()==worker.incarnation(),"draining query made the Worker unavailable");
    exchange_paths(tasks,saved);fs::remove(saved);
    wait_closed("delete-failure");
    require(!fs::exists(tasks/remote_task_key(task.spec.identity)),"closed query still owns Task files");
    require(client.close_query(worker.incarnation(),"delete-failure"),"confirmed close is not idempotent");
    task.spec.identity.query_id="after-close";client.submit(worker.incarnation(),task);
    const auto next_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(client.status(worker.incarnation(),task.spec.identity).state!="succeeded") {
        require(std::chrono::steady_clock::now()<next_deadline,"completed cleanup blocked later query");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    wait_closed("after-close");
    // Keep an actual transport reader alive across closure. The payload exceeds
    // the stream's flow-control buffers so the producer cannot finish while
    // the first consumer callback is gated; no production cleanup hook is used.
    const auto reader_input=root/"reader.parquet";
    executor.query("COPY (SELECT (hash(i)%9223372036854775807)::BIGINT k FROM range(3000000) t(i)) TO "+
        sql_string(reader_input.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    const TableDefinition reader_source({reader_input},{{1,"k",{},false}});
    const auto reader_query=test::scan_query_fixture("reader_input",reader_source);
    task.spec.identity.query_id="held-reader";
    task.spec.native_fragment=test::fixed_task_fragment(reader_query,{{"reader_input",reader_source}});
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.inputs={{{},0,"file://"+reader_input.string()}};
    client.submit(worker.incarnation(),task);
    const auto reader_deadline=std::chrono::steady_clock::now()+std::chrono::seconds(15);
    RemoteStatus produced;
    do {
        produced=client.status(worker.incarnation(),task.spec.identity);
        require(!terminal_task_status(produced.state) || produced.state=="succeeded","reader fixture failed");
        require(std::chrono::steady_clock::now()<reader_deadline,"reader fixture did not finish");
        if(produced.state!="succeeded")std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }while(produced.state!="succeeded");
    const auto output=produced.result->outputs.at(0);
    require(output.bytes>8*1024*1024,"held-reader payload did not exceed transport buffering");
    std::promise<void> entered,resume;auto gate=resume.get_future().share();auto ready=entered.get_future();
    std::atomic<bool> first_chunk{true};uint64_t transferred=0;
    auto download=std::async(std::launch::async,[&] {
        RpcClient(worker.endpoint(),30000).read_artifact(remote_task_key(task.spec.identity)+output_suffix(output.port,output.partition),
            output.bytes,[&](const char *,size_t count) {
                transferred+=count;
                if(first_chunk.exchange(false)){entered.set_value();gate.wait();}
            });
    });
    struct ReleaseReader {std::promise<void> &resume;~ReleaseReader(){try{resume.set_value();}catch(...){}}} release_reader{resume};
    require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"transport reader did not start");
    for(unsigned i=0;i<8;++i) {
        require(!client.close_query(worker.incarnation(),"held-reader"),"closure reclaimed an active transport reader");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    require(fs::exists(tasks/remote_task_key(task.spec.identity)),"held reader lost its Task files");
    resume.set_value();download.get();
    require(transferred==output.bytes,"closing query truncated its admitted reader");
    wait_closed("held-reader");
    require(!fs::exists(tasks/remote_task_key(task.spec.identity)),"last reader exit did not wake background cleanup");
}

void normal_shuffle_digest_contract(lemo::DuckDBExecutor &executor,const std::filesystem::path &directory) {
    using namespace lemo;
    const auto selected=directory/"shuffle-selected.parquet",corrupt=directory/"shuffle-same-size.parquet";
    executor.query("COPY (SELECT 1::BIGINT k) TO "+sql_string(selected.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    executor.query("COPY (SELECT 2::BIGINT k) TO "+sql_string(corrupt.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    const auto proof=fingerprint_local_file(selected),changed=fingerprint_local_file(corrupt);
    require(proof.bytes==changed.bytes && proof.sha256!=changed.sha256,"same-length Shuffle corruption fixture invalid");
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-producer");
    producer.publish("selected-block",corrupt);producer.start();
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-consumer");worker.start();
    const StorageSchema schema{{1,"k",{},true}};
    const TableDefinition source({selected},logical_scalar_schema(schema));
    const auto bound=test::scan_query_fixture("digest_input",source);
    RemoteTask task;task.spec.identity={"normal-shuffle-digest",1,0,0};
    task.spec.native_fragment=test::fixed_task_fragment(bound,{{"digest_input",source}});
    task.spec.input_ports={{task.spec.native_fragment->sources.at(0).port,{0}}};
    task.spec.output_ports={{0,OutputLayout::Single,1,0,0}};
    task.spec.inputs={{"/network/input.parquet",proof.bytes}};task.spec.output_directory="/network/output";
    task.files={{producer.endpoint(),"selected-block",proof.bytes,{},{},InputOrigin::ExchangeOutput}};
    task.input_sha256={{0,proof.sha256}};
    const auto saved=decode_remote_task(encode_remote_task(task));
    require(saved.input_sha256==task.input_sha256 && saved.broadcast_inputs.empty(),"ordinary Exchange proof lost in checkpoint");
    NetworkClient client(worker.endpoint(),1000);client.submit(worker.incarnation(),task);
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(;;) {
        const auto status=client.status(worker.incarnation(),task.spec.identity);
        if(terminal_task_status(status.state)) {
            require(status.state=="fetch_failed" && status.failed_input()==0 && !status.result &&
                status.detail().find("digest differs from selected output")!=std::string::npos,
                "ordinary Shuffle accepted same-length corrupt data or lost FetchFailed identity");break;
        }
        require(std::chrono::steady_clock::now()<deadline,"Shuffle digest failure did not finish");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    auto missing=task;missing.spec.identity.attempt_id=1;missing.input_sha256.clear();bool rejected=false;
    try {client.submit(worker.incarnation(),missing);}
    catch(const RpcStatusError &error) {
        rejected=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
            error.status.error_message()=="network protocol: selected Exchange input lacks digest";
    }
    require(rejected,"missing Exchange digest did not reach the selected-proof rejection");
    const auto unchanged=client.status(worker.incarnation(),task.spec.identity);
    require(unchanged.state=="fetch_failed" && unchanged.executions==1 && !unchanged.result &&
        client.health()==worker.incarnation(),"rejected digest changed the prior receipt or Worker health");
    while(!client.close_query(worker.incarnation(),task.spec.identity.query_id)) {
        require(std::chrono::steady_clock::now()<deadline,"failed Shuffle input cleanup did not drain");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    producer.publish("broadcast-good",selected);
    task.spec.identity={"broadcast-worker",2,0,0};task.files[0].key="broadcast-good";
    task.broadcast_inputs=task.input_sha256;
    BroadcastObject object;object.id=std::string(64,'a');object.port=task.spec.input_ports[0].port;
    object.schema=task.spec.native_fragment->sources[0].schema;
    object.blocks={{0,{"broadcast-worker",1,0,0},producer.incarnation(),0,0}};
    object.version=broadcast_version(task,object);task.broadcasts={object};
    const auto run=[&](uint32_t attempt,const char *expected) {
        task.spec.identity.attempt_id=attempt;client.submit(worker.incarnation(),task);
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto status=client.status(worker.incarnation(),task.spec.identity);
            if(terminal_task_status(status.state)) {
                if(status.state!=expected)throw std::runtime_error("Worker broadcast attempt "+std::to_string(attempt)+" expected "+expected+" got "+status.state+": "+status.detail());
                if(status.state=="fetch_failed")require(status.failed_input()==0,"broadcast failure lost original input");
                break;
            }
            require(std::chrono::steady_clock::now()<until,"broadcast Worker task did not finish");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    run(0,"succeeded");
    require(producer.erase_artifacts("broadcast-good"),"producer fixture did not retire");
    run(1,"succeeded"); // Real Worker consumes the shared memory payload with no source left.
    const auto drain=[&](bool destroy) {
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!client.broadcast_lifecycle(worker.incarnation(),"broadcast-worker",object.id,object.version,destroy)) {
            require(std::chrono::steady_clock::now()<until,"object lifecycle did not drain");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    drain(false);run(2,"fetch_failed");
    producer.publish("broadcast-good",selected);run(3,"succeeded");
    drain(true);run(4,"failed");
    auto legacy=task;legacy.spec.identity.attempt_id=5;legacy.broadcasts.clear();
    bool legacy_rejected=false;
    try {client.submit(worker.incarnation(),legacy);}
    catch(const RpcStatusError &error) {
        legacy_rejected=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT &&
            error.status.error_message()=="network protocol: current Worker requires complete Broadcast object descriptors";
    }
    require(legacy_rejected,"legacy block request did not reject incomplete Broadcast descriptors");
    const auto retired_status=client.status(worker.incarnation(),task.spec.identity);
    require(retired_status.state=="failed" && retired_status.executions==1 && !retired_status.result,
        "rejected legacy request changed the retired object's prior Attempt");

    bool stale=false;
    try {client.broadcast_lifecycle("stale-incarnation","broadcast-worker",object.id,object.version,false);}
    catch(const NetworkError &error) {stale=std::string(error.what())=="worker incarnation changed";}
    require(stale && client.health()==worker.incarnation(),
        "broadcast lifecycle did not reject the old incarnation while preserving Worker health");
    const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!client.close_query(worker.incarnation(),"broadcast-worker")) {
        require(std::chrono::steady_clock::now()<until,"broadcast query did not close");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    auto local=task;local.spec.identity={"local-broadcast-close",1,0,0};
    local.spec.inputs={{{},0,"file://"+selected.string()}};local.files={{}};
    local.input_sha256.clear();local.broadcast_inputs.clear();local.broadcasts.clear();
    const auto await_local=[&](const RemoteTask &request) {
        client.submit(worker.incarnation(),request);
        const auto limit=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(;;) {
            const auto status=client.status(worker.incarnation(),request.spec.identity);
            if(terminal_task_status(status.state)) {
                require(status.state=="succeeded" && status.result.has_value(),
                    ("same-Worker broadcast failed: "+status.detail()).c_str());
                return *status.result;
            }
            require(std::chrono::steady_clock::now()<limit,"same-Worker broadcast did not finish");
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    };
    const auto produced=await_local(local);
    const auto hashes=client.output_hashes(worker.incarnation(),produced);
    auto consumer=local;consumer.spec.identity.stage_id=2;
    consumer.spec.inputs={{"/network/local-broadcast.parquet",produced.outputs.at(0).bytes}};
    consumer.files={{worker.endpoint(),remote_task_key(local.spec.identity)+"-port-0-part-0",
        produced.outputs.at(0).bytes,{},{},InputOrigin::ExchangeOutput}};
    consumer.input_sha256={{0,hashes.at(0)}};consumer.broadcast_inputs=consumer.input_sha256;
    auto local_object=object;local_object.blocks={{0,local.spec.identity,worker.incarnation(),0,0}};
    local_object.version=broadcast_version(consumer,local_object);consumer.broadcasts={local_object};
    const auto before=client.stats().files_sent;
    const auto consumed=await_local(consumer);
    require(consumed.outputs.at(0).rows==1 && client.stats().files_sent==before,
        "same-Worker broadcast copied bytes through Download");
    const auto close_until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while(!client.close_query(worker.incarnation(),local.spec.identity.query_id)) {
        require(std::chrono::steady_clock::now()<close_until,"local broadcast reader lease prevented query cleanup");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    auto sparse=local;sparse.spec.identity={"sparse-shuffle",1,0,0};
    sparse.spec.sparse_shuffle=true;sparse.spec.output_ports={{0,OutputLayout::Hash,16,0,1}};
    const auto replay=decode_remote_task(encode_remote_task(sparse));
    require(replay.spec.sparse_shuffle && required_task_protocol(replay.spec)==lemo::current_task_protocol,"sparse capability lost in checkpoint");
    require(!task_protocol_compatible(sparse.spec, lemo::current_task_protocol + 1),"old Worker accepted sparse Shuffle capability");
    const auto sparse_result=await_local(sparse);
    const auto sparse_hashes=client.output_hashes(worker.incarnation(),sparse_result);
    size_t empty=0;auto mixed=local;mixed.spec.identity={"sparse-shuffle",2,0,0};
    mixed.spec.inputs.clear();mixed.files.clear();mixed.input_sha256.clear();mixed.spec.input_ports[0].inputs.clear();
    BroadcastObject sparse_object=object;sparse_object.blocks.clear();
    for(size_t i=0;i<sparse_result.outputs.size();++i) {
        const auto &file=sparse_result.outputs[i];mixed.spec.input_ports[0].inputs.push_back(static_cast<uint32_t>(i));
        if(!file.rows) {
            ++empty;require(!file.bytes && sparse_hashes[i]==fingerprint_bytes("").sha256,"empty bucket retained a Parquet payload");
            mixed.spec.inputs.push_back({{},0,{},true});mixed.files.push_back({});
            sparse_object.empty_blocks.push_back({static_cast<uint32_t>(i),sparse.spec.identity,worker.incarnation(),file.port,file.partition});
        } else {
            mixed.spec.inputs.push_back({"/network/nonempty.parquet",file.bytes});
            mixed.files.push_back({worker.endpoint(),remote_task_key(sparse.spec.identity)+output_suffix(file.port,file.partition),file.bytes,{},{},InputOrigin::ExchangeOutput});
            mixed.input_sha256.emplace(static_cast<uint32_t>(i),sparse_hashes[i]);
            sparse_object.blocks.push_back({static_cast<uint32_t>(i),sparse.spec.identity,worker.incarnation(),file.port,file.partition});
        }
    }
    require(empty==15,"sparse fixture did not exercise empty buckets");
    bool absent=false;
    for(const auto &file:sparse_result.outputs)if(!file.rows) {
        try {client.download(remote_task_key(sparse.spec.identity)+output_suffix(file.port,file.partition),0,directory/"unexpected-empty");}
        catch(const NetworkError &){absent=true;}
        break;
    }
    require(absent,"empty Shuffle bucket published a downloadable artifact");
    mixed.broadcast_inputs=mixed.input_sha256;sparse_object.version=broadcast_version(mixed,sparse_object);mixed.broadcasts={sparse_object};
    const auto mixed_replay=decode_remote_task(encode_remote_task(mixed));
    require(mixed_replay.broadcasts.at(0).empty_blocks.size()==15,"empty producer proofs were lost in checkpoint");
    auto replaced=sparse_object;++replaced.empty_blocks.front().producer.attempt_id;
    require(broadcast_version(mixed,replaced)!=sparse_object.version,"empty producer replacement retained an old Broadcast version");
    require(await_local(mixed).outputs.at(0).rows==1,"mixed empty/nonempty port changed rows");
    auto all_empty=local;all_empty.spec.identity={"sparse-shuffle",3,0,0};
    all_empty.spec.inputs={{{},0,{},true},{{},0,{},true}};all_empty.files={{},{}};
    all_empty.spec.input_ports[0].inputs={0,1};
    auto empty_object=sparse_object;empty_object.blocks.clear();empty_object.empty_blocks.resize(2);
    empty_object.empty_blocks[0].input=0;empty_object.empty_blocks[1].input=1;
    empty_object.version=broadcast_version(all_empty,empty_object);all_empty.broadcasts={empty_object};
    require(await_local(all_empty).outputs.at(0).rows==0,"all-empty port changed native empty semantics");
    auto empty_producer=sparse;empty_producer.spec.identity.stage_id=4;
    empty_producer.spec.inputs={{{},0,{},true}};empty_producer.files={{}};
    const auto empty_result=await_local(empty_producer);
    const auto empty_hashes=client.output_hashes(worker.incarnation(),empty_result);
    require(empty_result.outputs.size()==16 && empty_hashes.size()==16 &&
        std::all_of(empty_result.outputs.begin(),empty_result.outputs.end(),[](const auto &file){return !file.rows && !file.bytes;}),
        "all-empty Shuffle did not retain complete logical bucket coverage");
    while(!client.close_query(worker.incarnation(),"sparse-shuffle")) {
        require(std::chrono::steady_clock::now()<close_until+std::chrono::seconds(5),"sparse Shuffle cleanup did not drain");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

}
void broadcast_object_contract(const std::filesystem::path &directory) {
    const auto payload=directory/"broadcast-object-payload";
    {std::ofstream out(payload);out << "shared-payload";}
    const auto proof=fingerprint_local_file(payload);
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",directory/"broadcast-object-source");
    producer.publish("payload",payload);producer.start();
    RemoteTask task;task.spec.identity.query_id="object-query";
    task.files={{producer.endpoint(),"payload",proof.bytes,{},{},InputOrigin::ExchangeOutput}};
    task.input_sha256={{0,proof.sha256}};
    BroadcastObject object;object.id=std::string(64,'a');object.blocks={{0,{"object-query",1,0,0},"incarnation",0,0}};
    object.version=broadcast_version(task,object);
    ShuffleReadBudget budget(1024,1,1);
    auto memory=std::make_shared<worker_detail::ShuffleInputStore>(proof.bytes,"broadcast-object");
    BroadcastInputCache cache(directory/"broadcast-objects",proof.bytes);
    auto a=cache.acquire(task,object,budget,memory,[]{});
    auto b=cache.acquire(task,object,budget,memory,[]{});
    require(a && b && a->blocks[0].memory && a->blocks[0].memory==b->blocks[0].memory && memory->used()==proof.bytes,
        "broadcast memory copies did not share one reservation");
    require(std::string(a->blocks[0].memory->memory.get(),proof.bytes)=="shared-payload","broadcast memory bytes differ");
    for(unsigned id=1;id<=4;++id) {
        auto consumer=task;consumer.spec.identity.task_id=id;
        auto hit=cache.acquire(consumer,object,budget,memory,[]{},{},
            [](const auto &,const auto &)->std::shared_ptr<worker_detail::ShuffleInputBlock> {
                throw std::runtime_error("ready hit invoked loading resolver");
            });
        require(hit && !hit->blocks[0].downloaded && hit->blocks[0].memory==a->blocks[0].memory && memory->used()==proof.bytes,
            "ready broadcast hit created a separate payload or reservation");
    }
    auto unproven=task;unproven.files[0].origin=InputOrigin::Unknown;
    require(broadcast_version(unproven,object)==object.version,"origin rejection fixture changed content version");
    bool rejected=false;
    try {cache.acquire(unproven,object,budget,memory,[]{});}
    catch(const std::invalid_argument &){rejected=true;}
    require(rejected,"resident broadcast bypassed selected Exchange proof validation");
    bool cancelled_hit=false;
    try {cache.acquire(task,object,budget,memory,[]{throw Cancelled();});}
    catch(const Cancelled &){cancelled_hit=true;}
    require(cancelled_hit && memory->used()==proof.bytes,"cancelled hit changed resident accounting");
    require(!cache.unpersist("object-query",object.id,object.version),"unpersist ignored readers");
    a.reset();b.reset();require(cache.reap_failed() && memory->used()==0,"unpersist retained shared memory");
    auto reloaded=cache.acquire(task,object,budget,memory,[]{});
    require(reloaded && reloaded->blocks[0].downloaded,"unpersist made broadcast invalid");
    auto next=object;next.blocks[0].producer.attempt_id++;next.version=broadcast_version(task,next);
    auto disk=cache.acquire(task,next,budget,memory,[]{});
    {
        auto alias=cache.acquire(task,next,budget,memory,[]{});
        require(disk && alias && disk->blocks[0].physical_identity==alias->blocks[0].physical_identity &&
            disk->blocks[0].physical_identity!=reloaded->blocks[0].physical_identity,
            "disk broadcast lost shared physical identity or aliased another version");
    }
    require(disk && !disk->blocks[0].memory && !disk->blocks[0].path.empty(),"memory pressure did not use shared disk");
    auto disk_again=cache.acquire(task,next,budget,memory,[]{});
    require(disk_again && disk_again->blocks[0].path==disk->blocks[0].path,"disk broadcast was downloaded twice");
    const auto path=disk->blocks[0].path;
    require(!cache.destroy("object-query",next.id,next.version),"destroy ignored active disk readers");
    bool refused=false;try {cache.acquire(task,next,budget,memory,[]{});}catch(const std::runtime_error &e){refused=std::string(e.what())=="broadcast object version retired";}
    require(refused && std::filesystem::exists(path),"destroy reopened object or deleted live payload");
    disk.reset();disk_again.reset();require(cache.reap_failed() && !std::filesystem::exists(path),"destroy did not drain disk");
    // Destroy is exact-version scoped; an earlier valid version is unaffected.
    auto old=cache.acquire(task,object,budget,memory,[]{});require(bool(old),"destroy crossed materialization versions");
    old.reset();reloaded.reset();require(cache.release_query("object-query") && memory->used()==0,"query did not release broadcasts");
    {
        // A barrier makes every bounded acquisition lane observable, including
        // the waiting caller. Resolver calls precede each object's loader.
        for(const size_t count:{size_t(2),size_t(4),size_t(8)}) {
            BroadcastInputCache parallel(directory/("broadcast-parallel-"+std::to_string(count)),0);
            auto parallel_task=task;
            parallel_task.broadcasts.clear();
            for(size_t i=0;i<count;++i) {
                auto next=object;next.id=std::string(64,char('a'+i));
                next.version=broadcast_version(parallel_task,next);parallel_task.broadcasts.push_back(next);
            }
            std::atomic<unsigned> entered{0};
            std::mutex lanes_mutex;std::set<std::thread::id> lanes;
            const auto caller=std::this_thread::get_id();
            const auto together=[&](const ShuffleReadRequest &request,const std::function<void()> &check) {
                {std::lock_guard<std::mutex> lock(lanes_mutex);lanes.insert(std::this_thread::get_id());}
                ++entered;const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
                while(entered<std::min<size_t>(4,count)) {
                    check();require(std::chrono::steady_clock::now()<deadline,"broadcast objects were prepared serially");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                return borrow_local_shuffle_input(producer,request,check);
            };
            auto joined=parallel.acquire_many(parallel_task,budget,memory,[]{},{},together);
            require(joined.size()==count && lanes.size()==std::min<size_t>(4,count) && lanes.count(caller),
                "broadcast group lost caller participation or bounded acquisition lanes");
            for(size_t i=0;i<count;++i)require(joined[i] && joined[i]->blocks[0].local,
                "parallel broadcast preparation lost local leases");
            joined.clear();require(parallel.release_query("object-query"),"parallel object preparation retained readers");
        }
        for(const bool cancel:{false,true}) {
            BroadcastInputCache failing(directory/(cancel?"broadcast-group-cancel":"broadcast-group-failure"),0);
            auto group=task;auto another=object;another.id=std::string(64,'b');
            another.version=broadcast_version(group,another);group.broadcasts={object,another};
            std::atomic<unsigned> entered{0},active{0};std::atomic<bool> cancelled{false};
            const auto check=[&] {if(cancelled)throw Cancelled();};
            const auto fail=[&](const ShuffleReadRequest &,const std::function<void()> &poll) -> std::shared_ptr<worker_detail::ShuffleInputBlock> {
                struct Guard {std::atomic<unsigned> &active;~Guard(){--active;}} guard{active};
                ++active;++entered;
                const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
                while(entered<2) {
                    poll();require(std::chrono::steady_clock::now()<deadline,"failing broadcast group was serialized");
                    std::this_thread::sleep_for(std::chrono::milliseconds(1));
                }
                if(cancel){cancelled=true;throw Cancelled();}
                throw std::runtime_error("broadcast resolver failure");
            };
            bool failed=false;
            try {failing.acquire_many(group,budget,memory,check,{},fail);}
            catch(const Cancelled &){failed=cancel;}
            catch(const std::runtime_error &error){failed=!cancel && std::string(error.what())=="broadcast resolver failure";}
            require(failed && active==0 && entered==2,"broadcast group lost failure/cancellation or returned before draining");
            require(failing.release_query("object-query"),"failed broadcast group retained readers");
        }
        producer.publish_segments({{"local-payload",payload,0,proof.bytes,{},proof.sha256}});
        auto local_task=task;local_task.files[0].key="local-payload";
        auto local_object=object;local_object.version=broadcast_version(local_task,local_object);
        BroadcastInputCache local_cache(directory/"broadcast-local",0);
        const LocalShuffleInputResolver resolve=[&](const auto &request,const auto &check) {
            return borrow_local_shuffle_input(producer,request,check);
        };
        {
            auto pair_task=local_task;pair_task.files.push_back(local_task.files[0]);pair_task.input_sha256[1]=proof.sha256;
            auto pair_object=local_object;pair_object.id=std::string(64,'c');
            pair_object.blocks.push_back({1,{"object-query",1,1,0},"incarnation",0,0});
            pair_object.version=broadcast_version(pair_task,pair_object);
            ShuffleReadBudget reads(proof.bytes,1,1);
            auto occupied=reads.reserve_read(producer.endpoint(),[]{});
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            const auto check=[&]{require(std::chrono::steady_clock::now()<deadline,"local broadcast waited for a network permit");};
            BroadcastInputCache borrowed(directory/"broadcast-all-local",0);
            auto pair=borrowed.acquire(pair_task,pair_object,reads,memory,check,{},resolve);
            require(pair && pair->blocks.size()==2 && pair->blocks[0].local && pair->blocks[1].local &&
                !pair->blocks[0].downloaded && !pair->blocks[1].downloaded && memory->used()==0,
                "all-local broadcast did not retain every verified local block");
            require(!borrowed.destroy("object-query",pair_object.id,pair_object.version),"all-local destroy discarded active leases");
            pair.reset();require(borrowed.release_query("object-query"),"all-local broadcast did not release retired readers");
            occupied.reset();

            NetworkServer remote({"127.0.0.1",0},"127.0.0.1",directory/"broadcast-mixed-remote");
            remote.publish("remote-payload",payload);remote.start();
            pair_task.files[1].owner=remote.endpoint();pair_task.files[1].key="remote-payload";
            pair_object.version=broadcast_version(pair_task,pair_object);
            BroadcastInputCache mixed(directory/"broadcast-local-and-remote",0);
            occupied=reads.reserve_read(remote.endpoint(),[]{});
            std::atomic<bool> resolved_remote{false};
            const LocalShuffleInputResolver mixed_resolve=[&](const auto &request,const auto &poll) {
                auto block=borrow_local_shuffle_input(producer,request,poll);
                if(request.input==1)resolved_remote=true;
                return block;
            };
            auto transfer=std::async(std::launch::async,[&]{return mixed.acquire(pair_task,pair_object,reads,memory,check,{},mixed_resolve);});
            struct Unblock {std::shared_ptr<void> &permit;~Unblock(){permit.reset();}} unblock{occupied};
            while(!resolved_remote) {check();std::this_thread::sleep_for(std::chrono::milliseconds(1));}
            require(transfer.wait_for(std::chrono::milliseconds(20))!=std::future_status::ready,
                "mixed broadcast published before its remote block was verified");
            occupied.reset();auto complete=transfer.get();
            require(complete && complete->blocks[0].local && complete->blocks[1].memory &&
                std::string(complete->blocks[1].memory->memory.get(),proof.bytes)=="shared-payload",
                "mixed broadcast skipped or corrupted its remote block");
            complete.reset();require(mixed.release_query("object-query") && memory->used()==0,"mixed broadcast retained a reader or memory quota");
            remote.stop();remote.join();
        }
        auto first=local_cache.acquire(local_task,local_object,budget,memory,[]{},{},resolve);
        auto second=local_cache.acquire(local_task,local_object,budget,memory,[]{},{},resolve);
        require(first && second && first->blocks[0].local && first->blocks[0].local==second->blocks[0].local &&
            !first->blocks[0].memory && first->blocks[0].path.empty() && !first->blocks[0].downloaded && memory->used()==0,
            "same-Worker broadcast copied its immutable payload");
        require(!producer.erase_artifacts("local-payload"),"broadcast did not retain its local artifact reader");
        require(!local_cache.destroy("object-query",local_object.id,local_object.version),"broadcast destroy ignored active local readers");
        bool retired=false;
        try {local_cache.acquire(local_task,local_object,budget,memory,[]{},{},resolve);}
        catch(const std::runtime_error &error){retired=std::string(error.what())=="broadcast object version retired";}
        require(retired,"local broadcast bypassed the destroyed-version fence");
        first.reset();second.reset();require(local_cache.reap_failed() && producer.erase_artifacts("local-payload"),
            "local broadcast retained artifact readers after its final consumer");
        const auto corrupt=directory/"broadcast-local-corrupt";{std::ofstream out(corrupt);out<<"shared-payloae";}
        const auto corrupt_proof=fingerprint_local_file(corrupt);
        producer.publish_segments({{"local-bad",corrupt,0,proof.bytes,{},corrupt_proof.sha256}});
        auto bad=local_task;bad.files[0].key="local-bad";
        auto bad_object=local_object;++bad_object.blocks[0].producer.attempt_id;bad_object.version=broadcast_version(bad,bad_object);
        bool failed=false;
        try {local_cache.acquire(bad,bad_object,budget,memory,[]{},{},resolve);}
        catch(const ShuffleFetchFailure &error){failed=error.input==0;}
        require(failed,"local broadcast accepted an incorrect selected digest");
        NetworkServer mirror({"127.0.0.1",0},"127.0.0.1",directory/"broadcast-local-mirror");
        mirror.publish("good",payload);mirror.start();
        bad.files[0].fallback=mirror.endpoint();bad.files[0].fallback_key="good";
        bad_object.version=broadcast_version(bad,bad_object);
        auto fallback=local_cache.acquire(bad,bad_object,budget,memory,[]{},{},resolve);
        require(fallback && !fallback->blocks[0].local && fallback->blocks[0].memory &&
            std::string(fallback->blocks[0].memory->memory.get(),proof.bytes)=="shared-payload",
            "local broadcast failure did not preserve selected-block fallback");
        fallback.reset();require(local_cache.release_query("object-query"),"local broadcast fallback did not drain");
        mirror.stop();mirror.join();
    }
    {
        BroadcastInputCache complete(directory/"broadcast-complete",proof.bytes);
        auto multi=task;multi.files.push_back(task.files[0]);multi.input_sha256.emplace(1,std::string(64,'0'));
        auto whole=object;whole.blocks.push_back({1,{"object-query",1,1,0},"incarnation",0,0});
        whole.version=broadcast_version(multi,whole);bool failed=false;
        try {complete.acquire(multi,whole,budget,memory,[]{});}catch(const ShuffleFetchFailure &e){failed=e.input==1;}
        require(failed,"partially loaded broadcast was published");
        require(complete.reap_failed() && memory->used()==0,"partial failure leaked payload reservations");
        auto empty=object;empty.blocks.clear();empty.version=broadcast_version(task,empty);
        auto lease=complete.acquire(task,empty,budget,memory,[]{});
        require(lease && lease->blocks.empty(),"typed empty broadcast was not ready");
        require(complete.release_query("object-query"),"empty broadcast did not clean");
    }
    {
        BroadcastInputCache aliases(directory/"broadcast-array-ownership",0);
        auto lease=aliases.acquire(task,object,budget,memory,[]{});
        require(lease && lease->blocks[0].memory,"array ownership fixture did not load");
        auto bytes=lease->blocks[0].memory->memory;lease.reset();
        require(aliases.unpersist("object-query",object.id,object.version),"array fixture could not evict its cache entry");
        require(memory->used()==proof.bytes && !memory->allocate(1) && std::string(bytes.get(),proof.bytes)=="shared-payload",
            "shared byte array outlived its memory quota");
        std::weak_ptr<char[]> observer=bytes;
        bytes.reset();require(observer.expired() && memory->used()==0,
            "final shared array owner did not return memory while a weak reference remained");
    }
    {
        const auto root=directory/"broadcast-mixed-cleanup",saved=directory/"broadcast-mixed-saved";
        BroadcastInputCache mixed(root,proof.bytes);
        auto multi=task;multi.files.push_back(task.files[0]);multi.input_sha256[1]=proof.sha256;
        auto whole=object;whole.blocks.push_back({1,{"object-query",1,1,0},"incarnation",0,0});
        whole.version=broadcast_version(multi,whole);
        auto lease=mixed.acquire(multi,whole,budget,memory,[]{});
        require(lease && lease->blocks[0].memory && !lease->blocks[1].memory,"mixed budget fixture did not use both media");
        lease.reset();std::filesystem::rename(root,saved);std::filesystem::create_symlink(root.filename(),root);
        require(!mixed.release_query("object-query") && memory->used()==proof.bytes,
            "failed mixed payload deletion returned memory before disk cleanup");
        require(!mixed.acquire(task,next,budget,{},[]{}),"failed mixed deletion returned disk quota");
        std::filesystem::remove(root);std::filesystem::rename(saved,root);
        require(mixed.reap_failed() && memory->used()==0,"mixed deletion retry retained quotas");
        auto retry=mixed.acquire(task,next,budget,{},[]{});require(bool(retry),"mixed cleanup did not return disk capacity");
        retry.reset();require(mixed.release_query("object-query"),"mixed cleanup fixture did not finish");
    }
    {
        // Idle memory must be reusable even with disk caching disabled. The
        // complete admission is recomputed after eviction, not kept as disk.
        BroadcastInputCache idle(directory/"broadcast-idle-memory",0);
        auto first=idle.acquire(task,object,budget,memory,[]{});
        require(first && first->blocks[0].memory,"memory eviction fixture did not load");first.reset();
        auto second=idle.acquire(task,next,budget,memory,[]{});
        require(second && second->blocks[0].memory && memory->used()==proof.bytes,
            "idle memory was not reclaimed/reconsidered before private fallback");
        second.reset();require(idle.release_query("object-query") && memory->used()==0,"idle memory leaked quota");
    }
    {
        // The cancellation callback is outside the cache lock. After the
        // unlocked eviction another object may consume the entire disk budget.
        BroadcastInputCache racing(directory/"broadcast-admission-race",proof.bytes);
        auto first=racing.acquire(task,object,budget,{},[]{});first.reset();
        std::promise<void> evicted,resume;auto ready=evicted.get_future();auto gate=resume.get_future().share();
        auto second=std::async(std::launch::async,[&] {
            unsigned checks=0;
            return racing.acquire(task,next,budget,{},[&] {
                if(++checks==2) {
                    evicted.set_value();
                    require(gate.wait_for(std::chrono::seconds(5))==std::future_status::ready,"admission race gate deadline");
                }
            });
        });
        require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"eviction did not yield admission");
        auto third_version=next;third_version.blocks[0].producer.attempt_id++;
        third_version.version=broadcast_version(task,third_version);
        auto third=racing.acquire(task,third_version,budget,{},[]{});
        resume.set_value();auto competing=second.get();
        require(third && !competing,"admission reused stale capacity after unlocked eviction");
        third.reset();require(racing.release_query("object-query"),"racing admission retained disk quota");
    }
    {
        BroadcastInputCache racing(directory/"broadcast-retirement-race",proof.bytes);
        auto first=racing.acquire(task,object,budget,{},[]{});first.reset();
        unsigned checks=0;bool refused=false;
        try {racing.acquire(task,next,budget,{},[&] {
            if(++checks==2)racing.destroy("object-query",next.id,next.version);
        });}catch(const std::runtime_error &e){refused=std::string(e.what())=="broadcast object version retired";}
        require(refused,"retirement during unlocked eviction admitted a private fallback");
        require(racing.release_query("object-query"),"retirement race did not clean");
    }
    {
        BroadcastInputCache full(directory/"broadcast-retirement-budget",0);
        // Fill the documented identity bound, leaving one admitted empty object.
        for(unsigned i=0;i<4095;++i)
            require(full.destroy("object-query",fingerprint_bytes("retired-"+std::to_string(i)).sha256,object.version),
                "retirement fixture did not reserve identity");
        auto empty=object;empty.blocks.clear();empty.version=broadcast_version(task,empty);
        auto lease=full.acquire(task,empty,budget,{},[]{});require(bool(lease),"last identity was not admitted");
        require(full.destroy("object-query",empty.id,empty.version),"full identity budget prevented admitted object retirement");
        bool refused=false;try {full.acquire(task,empty,budget,{},[]{});}
        catch(const std::runtime_error &e){refused=std::string(e.what())=="broadcast object version retired";}
        require(refused && !full.acquire(task,object,budget,{},[]{}),"retirement lost its fence or exceeded identity budget");
        require(full.release_query("object-query"),"full retirement ledger did not clean");
    }
    {
        BroadcastInputCache idle(directory/"broadcast-idle",proof.bytes);
        auto first=idle.acquire(task,object,budget,{},[]{});const auto old_path=first->blocks[0].path;first.reset();
        auto second=idle.acquire(task,next,budget,{},[]{});
        require(second && !std::filesystem::exists(old_path),"capacity pressure did not evict idle copy");
        second.reset();require(idle.release_query("object-query"),"idle cache did not clean");
    }
    {
        BroadcastInputCache loading(directory/"broadcast-loading",proof.bytes);
        auto permit=budget.reserve_read(producer.endpoint(),[]{});
        CancellationSource first_cancel;
        std::atomic<bool> cancel{false};std::promise<void> first_waiting,second_waiting;
        auto first_ready=first_waiting.get_future(),second_ready=second_waiting.get_future();
        auto alias=task;alias.files.resize(8);alias.files[7]=task.files[0];alias.input_sha256={{7,proof.sha256}};
        auto aliased=object;aliased.blocks[0].input=7;
        require(broadcast_version(alias,aliased)==object.version,"routing index entered broadcast version");
        std::future<bool> first;
        std::future<std::optional<BroadcastObjectLease>> second;
        ReleaseReadPermit release_permit{permit};
        first=std::async(std::launch::async,[&] {
            unsigned checks=0;
            try {loading.acquire(task,object,budget,memory,CancellationContext([&] {
                if(++checks==2)first_waiting.set_value();if(cancel)throw Cancelled();
            }).with(first_cancel.token()));return false;}catch(const Cancelled &){return true;}
        });
        require(first_ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"first demand did not wait");
        second=std::async(std::launch::async,[&] {
            unsigned checks=0;return loading.acquire(alias,aliased,budget,memory,[&] {if(++checks==2)second_waiting.set_value();});
        });
        require(second_ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"second demand did not wait");
        cancel=true;first_cancel.cancel();require(first.get(),"first demand cancellation was lost");permit.reset();
        auto surviving=second.get();require(surviving && surviving->blocks[0].memory,"first cancellation killed shared loader");
        surviving.reset();require(loading.release_query("object-query"),"shared loader retained memory");
    }
    for(bool retire:{false,true}) {
        BroadcastInputCache loading(directory/(retire?"broadcast-retire-loading":"broadcast-cancel-all"),proof.bytes);
        auto permit=budget.reserve_read(producer.endpoint(),[]{});
        CancellationSource demand_cancel;
        std::atomic<bool> cancelled{false};std::promise<void> waiting;auto ready=waiting.get_future();
        std::future<bool> demand;
        ReleaseReadPermit release_permit{permit};
        demand=std::async(std::launch::async,[&] {
            unsigned checks=0;
            try {loading.acquire(task,object,budget,memory,CancellationContext([&] {
                if(++checks==2)waiting.set_value();if(cancelled)throw Cancelled();
            }).with(demand_cancel.token()));return false;}
            catch(const Cancelled &){return !retire;}
            catch(const std::runtime_error &e){return retire && std::string(e.what())=="broadcast object version retired";}
        });
        require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"last demand did not wait");
        if(retire)require(!loading.destroy("object-query",object.id,object.version),"destroy did not account for active load");
        else {cancelled=true;demand_cancel.cancel();}
        // Abandonment/retirement must cancel a loader waiting on the owner
        // permit; the test deliberately retains that permit until it exits.
        const bool exited=demand.wait_for(std::chrono::seconds(5))==std::future_status::ready;
        if(!exited)permit.reset();
        require(exited && demand.get(),"last cancellation/retirement lost its outcome");
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!loading.reap_failed()) {
            require(std::chrono::steady_clock::now()<until,"abandoned loader did not return quotas");
            std::this_thread::yield();
        }
        require(memory->used()==0,"abandoned shared loader retained memory");permit.reset();
        if(!retire) {
            auto retry=loading.acquire(task,object,budget,memory,[]{});
            require(retry && retry->blocks[0].memory,"cancelled demand invalidated broadcast");
        }
        require(loading.release_query("object-query"),"last demand did not clean");
    }
    {
        // A failed shared load reports each waiter's original input index.
        BroadcastInputCache loading(directory/"broadcast-failure",proof.bytes);
        auto bad=task;bad.files[0].key="missing";
        auto permit=budget.reserve_read(producer.endpoint(),[]{});
        std::promise<void> waiting;auto ready=waiting.get_future();
        auto alias=bad;alias.files.resize(8);alias.files[7]=bad.files[0];alias.input_sha256={{7,proof.sha256}};
        auto aliased=object;aliased.blocks[0].input=7;
        std::promise<void> joined;auto joined_ready=joined.get_future();
        std::future<uint32_t> first,second;
        ReleaseReadPermit release_permit{permit};
        first=std::async(std::launch::async,[&] {
            unsigned checks=0;try {loading.acquire(bad,object,budget,{},[&]{if(++checks==2)waiting.set_value();});}
            catch(const ShuffleFetchFailure &e){return e.input;}return UINT32_MAX;
        });
        require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"failure demand did not wait");
        second=std::async(std::launch::async,[&] {
            unsigned checks=0;try {loading.acquire(alias,aliased,budget,{},[&]{if(++checks==2)joined.set_value();});}
            catch(const ShuffleFetchFailure &e){return e.input;}return UINT32_MAX;
        });
        require(joined_ready.wait_for(std::chrono::seconds(5))==std::future_status::ready,"failure follower did not join");
        permit.reset();require(first.get()==0 && second.get()==7,"shared failure lost per-consumer input identity");
        require(loading.reap_failed(),"failed object did not clean");
    }
}

void reader_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    {
        const auto payload = directory/"retired-sparse-payload";
        { std::ofstream out(payload); out.seekp(512LL*1024*1024-1); out.put('\0'); }
        std::promise<void> drained; auto ready = drained.get_future();
        NetworkServer retiring({"127.0.0.1",0},"127.0.0.1",directory/"retiring-depot");
        retiring.set_artifact_drained_handler([&](const std::string &key) {
            require(key=="held", "wrong artifact drain notification");drained.set_value();
        });
        retiring.publish("held",payload);retiring.start();
        auto stub = wire::Transport::NewStub(grpc::CreateChannel(retiring.endpoint().str(), grpc::InsecureChannelCredentials()));
        grpc::ClientContext context;
        context.set_deadline(std::chrono::system_clock::now()+std::chrono::seconds(10));
        wire::ArtifactRequest request;request.set_key("held");request.set_expected_bytes(512ULL*1024*1024);
        auto reader=stub->Download(&context,request);
        wire::ArtifactChunk chunk;
        require(reader->Read(&chunk) && !retiring.erase_artifacts("held"),"retirement ignored an in-flight reader");
        bool rejected=false;
        try { RpcClient(retiring.endpoint(),3000).download("held",512ULL*1024*1024,directory/"revoked-download"); }
        catch(const NetworkError &){rejected=true;}
        require(rejected && std::filesystem::exists(payload),"retirement admitted a new reader or lost its payload");
        context.TryCancel();
        require(!reader->Finish().ok(),"cancelled retirement stream succeeded");
        require(ready.wait_for(std::chrono::seconds(5))==std::future_status::ready && retiring.erase_artifacts("held"),
            "disconnected reader did not release artifact lease");
        std::filesystem::remove(payload);
    }
    const auto source=directory/"reader-source";
    {std::ofstream file(source);file<<"complete-block";}
    NetworkServer depot({"127.0.0.1",0},"127.0.0.1",directory/"reader-depot");
    depot.publish("block",source);depot.start();
    RemoteFile file{depot.endpoint(),"missing",std::filesystem::file_size(source),depot.endpoint(),"block",InputOrigin::ExchangeOutput};
    ShuffleReader reader;
    ShuffleReadBudget budget(100, 1);
    const auto output=directory/"reader-fallback";
    auto fallback_lease=reader.fetch(7,file,output,[]{},budget);
    require(bool(fallback_lease),"Reader fallback did not return its read lease");
    fallback_lease.reset();
    require(fingerprint_local_file(output).sha256==fingerprint_local_file(source).sha256,"Reader fallback changed bytes");
    {
        const auto short_file=directory/"reader-short",long_file=directory/"reader-long";
        {std::ofstream bytes(short_file);bytes<<"short";}
        {std::ofstream bytes(long_file);bytes<<"complete-block-with-extra-bytes";}
        depot.publish("short",short_file);depot.publish("long",long_file);
        ShuffleReadBudget lengths(100,1,1);
        const auto until=std::chrono::steady_clock::now()+std::chrono::seconds(3);
        const auto check=[&]{require(std::chrono::steady_clock::now()<until,"length mismatch retained a read permit");};
        for(const auto &key:{"short","long"}) {
            auto mirrored=file;mirrored.key=key;
            const auto destination=directory/(std::string("length-mirror-")+key);
            auto lease=reader.fetch(41,mirrored,destination,check,lengths,fingerprint_local_file(source).sha256);
            require(bool(lease) && fingerprint_local_file(destination).sha256==fingerprint_local_file(source).sha256,
                "wrong-length primary did not recover from its intact mirror");
        }
        auto broken=file;broken.key="short";broken.fallback_key="long";bool length_rejected=false;
        const auto destination=directory/"both-wrong-length";
        try {reader.fetch(42,broken,destination,check,lengths);}
        catch(const ShuffleFetchFailure &failure){length_rejected=failure.input==42;}
        require(length_rejected && !std::filesystem::exists(destination) && !has_download_staging(destination.parent_path()),
            "wrong-length replicas lost failed input identity or retained partial files");
        auto permit=lengths.reserve_read(depot.endpoint(),check);
        require(bool(permit),"wrong-length replicas retained the owner's read permit");
        const auto corrupt=directory/"reader-corrupt";
        {std::ofstream bytes(corrupt);bytes<<"corrupt!-block";}
        require(std::filesystem::file_size(corrupt)==std::filesystem::file_size(source),"corruption fixture must retain byte count");
        depot.publish("corrupt",corrupt);
        auto mirrored=file;mirrored.key="corrupt";
        const auto expected=fingerprint_local_file(source).sha256;
        ShuffleReadBudget single_owner(100,1,1);
        auto lease=reader.fetch(31,mirrored,directory/"verified-mirror",[]{},single_owner,expected);
        require(fingerprint_local_file(directory/"verified-mirror").sha256==expected,"corrupt primary bypassed mirror verification");
        lease.reset();
        std::vector<ShuffleReadRequest> verified{{31,mirrored,directory/"verified-batch",expected}};
        unsigned successes=0;
        reader.fetch_many(verified,single_owner,[]{},[&](uint32_t input, bool ok){require(input==31 && ok,"mirror batch reported primary corruption as final failure");++successes;});
        require(successes==1 && fingerprint_local_file(verified[0].destination).sha256==expected,"verified batch did not recover mirror");
        mirrored.fallback_key="corrupt";bool rejected=false;
        try {reader.fetch(32,mirrored,directory/"both-corrupt",[]{},single_owner,expected);}
        catch(const ShuffleFetchFailure &failure){rejected=failure.input==32;}
        require(rejected && !std::filesystem::exists(directory/"both-corrupt"),"corrupt copies lost identity or retained invalid input");
        auto released=single_owner.reserve_read(depot.endpoint(),[]{});
        require(bool(released),"failed corrupt mirror retained read quota");
    }
    file.fallback_key="also-missing";bool failed=false;
    try {reader.fetch(7,file,directory/"reader-missing",[]{},budget);}
    catch (const ShuffleFetchFailure &error) {failed=error.input==7;}
    require(failed && !std::filesystem::exists(directory/"reader-missing"),"Reader lost failed input identity");
    failed=false;
    try {reader.fetch(7,file,directory/"reader-cancelled",[]{throw Cancelled();},budget);}
    catch (const Cancelled &) {failed=true;}
    require(failed && !std::filesystem::exists(directory/"reader-cancelled"),"Reader dispatched after cancellation");
    {
        NetworkServer mirror({"127.0.0.1",0},"127.0.0.1",directory/"reader-mirror");
        mirror.publish("block",source);mirror.start();
        ShuffleReadBudget owners(100,2,1);
        RemoteFile mirrored{depot.endpoint(),"missing",std::filesystem::file_size(source),mirror.endpoint(),"block",InputOrigin::ExchangeOutput};
        auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        const auto check = [&] {if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("fallback retained wrong owner quota");};
        auto fetched = reader.fetch(21,mirrored,directory/"owner-fallback",check,owners);
        require(bool(fetched) && fingerprint_local_file(directory/"owner-fallback").sha256 == fingerprint_local_file(source).sha256,
            "owner fallback changed payload");
        // The successful fallback holds B, so A must be available immediately.
        auto primary = owners.reserve_read(depot.endpoint(),check);
        primary.reset();fetched.reset();
        mirrored.fallback = depot.endpoint();
        deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto same_owner = reader.fetch(22,mirrored,directory/"same-owner-fallback",check,owners);
        require(bool(same_owner),"same-owner fallback did not release primary quota");
    }
    bool cancelled = false;
    std::vector<ShuffleReadRequest> requests;
    file.key = "block"; file.fallback_key.clear();
    for (uint32_t i = 0; i < 6; ++i) requests.push_back({i, file, directory/("prefetch-"+std::to_string(i))});
    std::mutex completion_mutex;
    std::set<uint32_t> completed;
    reader.fetch_many(requests, budget, []{}, [&](uint32_t input, bool succeeded) {
        if (succeeded) { std::lock_guard<std::mutex> lock(completion_mutex); completed.insert(input); }
    });
    require(completed.size() == requests.size(), "prefetch lost a completed logical input");
    file.key = "missing";
    failed = false;
    try { reader.fetch_many({{17, file, directory/"prefetch-missing"}}, budget, []{}, [](uint32_t, bool){}); }
    catch (const ShuffleFetchFailure &error) { failed = error.input == 17; }
    require(failed, "prefetch lost FetchFailed input identity");
    file.key = "block";
    const auto digest = fingerprint_local_file(source).sha256;
    reader.fetch_many({{19, file, directory/"digest-good", digest}}, budget, []{}, [](uint32_t, bool){});
    failed = false; bool accepted = false;
    try {
        reader.fetch_many({{20, file, directory/"digest-bad", std::string(64, 'a')}}, budget, []{},
            [&](uint32_t, bool success) { accepted |= success; });
    } catch (const ShuffleFetchFailure &error) { failed = error.input == 20; }
    require(failed && !accepted, "broadcast digest mismatch was counted as a successful input");
    // Raw transfer fixture: the cache checks selected content identity but does
    // not decode the payload. Use a complete object for each consumer query.
    const auto broadcast_task=[&](const std::string &query,uint32_t input) {
        RemoteTask task;task.spec.identity={query,2,0,0};task.files.resize(input+1);
        task.files[input]=file;task.input_sha256.emplace(input,digest);
        BroadcastObject object;object.id=std::string(64,'a');
        object.schema={{1,"payload",{StorageTypeId::Varchar},true}};
        object.blocks={{input,{query,1,0,0},"cache-source-incarnation",0,0}};
        object.version=broadcast_version(task,object);task.broadcasts={object};return task;
    };
    {
        BroadcastInputCache cache(directory/"broadcast-reuse", file.bytes*2);
        const auto task=broadcast_task("broadcast-query",21);
        const auto other_task=broadcast_task("another-query",21);
        const auto full_task=broadcast_task("full-query",21);
        std::promise<void> entered, waiting, release;
        auto entered_future = entered.get_future(); auto waiting_future = waiting.get_future();
        auto gate = release.get_future().share();
        unsigned first_checks = 0, second_checks = 0;
        auto first = std::async(std::launch::async, [&] {
            return cache.acquire(task,task.broadcasts.front(),budget,{}, [&] {
                if (++first_checks == 2) {
                    entered.set_value();
                    if (gate.wait_for(std::chrono::seconds(5)) != std::future_status::ready) throw std::runtime_error("broadcast test gate deadline");
                }
            });
        });
        require(entered_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast leader did not enter");
        auto second = std::async(std::launch::async, [&] {
            return cache.acquire(task,task.broadcasts.front(),budget,{}, [&] { if (++second_checks == 2) waiting.set_value(); });
        });
        require(waiting_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast follower did not wait");
        release.set_value();
        auto a = first.get(), b = second.get();
        require(a && b && a->blocks.at(0).downloaded && !b->blocks.at(0).downloaded && a->blocks.at(0).path == b->blocks.at(0).path, "concurrent broadcast inputs did not share one download");
        const auto shared = a->blocks.at(0).path;
        require(fingerprint_local_file(shared).sha256 == digest && !cache.release_query("broadcast-query"), "broadcast lease did not protect payload");
        auto other = cache.acquire(other_task,other_task.broadcasts.front(),budget,{}, []{});
        require(other && other->blocks.at(0).downloaded && other->blocks.at(0).path != shared, "broadcast payload crossed query isolation");
        require(!cache.acquire(full_task,full_task.broadcasts.front(),budget,{}, []{}), "broadcast cache exceeded byte budget");
        a.reset(); b.reset();
        require(cache.release_query("broadcast-query") && !std::filesystem::exists(shared), "broadcast query did not release payload");
        auto after_release = cache.acquire(full_task,full_task.broadcasts.front(),budget,{}, []{});
        require(after_release && after_release->blocks.at(0).downloaded, "broadcast release did not return capacity");
        other.reset(); after_release.reset();
        require(cache.release_query("another-query") && cache.release_query("full-query"), "broadcast leases were retained after use");
    }
    {
        const auto cache_root=directory/"broadcast-cleanup-retry";
        const auto saved_root=directory/"broadcast-cleanup-saved";
        BroadcastInputCache cache(cache_root,file.bytes);
        const auto task=broadcast_task("failed-cache-query",22);
        const auto other_task=broadcast_task("other-cache-query",22);
        auto held=cache.acquire(task,task.broadcasts.front(),budget,{},[]{});
        require(bool(held),"cleanup fixture did not load");held.reset();
        std::filesystem::rename(cache_root,saved_root);
        std::filesystem::create_symlink(cache_root.filename(),cache_root);
        require(!cache.release_query("failed-cache-query"),"failed cache deletion lost its retry owner");
        require(!cache.acquire(other_task,other_task.broadcasts.front(),budget,{},[]{}),
            "failed cache deletion prematurely returned capacity");
        std::filesystem::remove(cache_root);
        std::filesystem::rename(saved_root,cache_root);
        require(cache.reap_failed(),"failed cache load did not reclaim after deletion recovered");
        auto recovered=cache.acquire(other_task,other_task.broadcasts.front(),budget,{},[]{});
        require(bool(recovered),"cache cleanup retry did not return capacity");
        const auto payload=recovered->blocks.at(0).path;
        require(cache.reap_failed() && std::filesystem::exists(payload),"failed-load sweep deleted valid cache data");
        recovered.reset();
        require(cache.release_query("other-cache-query"),"recovered cache retained its lease");
    }
    const auto large = directory/"large-transfer";
    { std::ofstream output(large); output << std::string(200000, 'x'); }
    depot.publish("large-block", large);
    {
        const auto staging=directory/"hash-cancelled-transfer";
        std::filesystem::create_directory(staging);
        const auto destination=staging/"payload";
        RemoteFile hashed = file; hashed.key = "large-block"; hashed.bytes = 200000;
        unsigned validation_checks = 0;
        bool hash_cancelled = false, success_reported = false;
        try {
            reader.fetch_many({{23, hashed, destination, fingerprint_local_file(large).sha256}}, budget, [&] {
                // Digest now advances with incoming bytes. Cancel while the
                // private download has data, before publication or success reporting.
                for(const auto &entry:std::filesystem::directory_iterator(staging))
                    if(entry.path().filename().string().rfind(".lemo-download-",0)==0 && entry.file_size()>0) {
                        ++validation_checks;throw Cancelled();
                    }
            }, [&](uint32_t, bool success) { success_reported |= success; });
        } catch (const Cancelled &) { hash_cancelled = true; }
        require(hash_cancelled && !success_reported && validation_checks &&
            !std::filesystem::exists(destination) && std::filesystem::is_empty(staging),
            "Shuffle checksum ignored mid-stream cancellation or reported success");
        // fetch_many has joined and unwound the interrupted download's lease.
        const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto reclaimed = budget.reserve_read(depot.endpoint(), [&] {
            if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("cancelled checksum retained read quota");
        });
        require(bool(reclaimed), "cancelled checksum retained read quota");
    }
    unsigned checks = 0;
    cancelled = false;
    const auto interrupted = directory/"interrupted-transfer";
    try {
        RpcClient(depot.endpoint(), 3000).download("large-block", 200000, interrupted, [&] {
            if (++checks == 3) throw Cancelled(); // After one received chunk.
        });
    } catch (const Cancelled &) { cancelled = true; }
    require(cancelled && !std::filesystem::exists(interrupted) &&
        !has_download_staging(interrupted.parent_path()), "cancelled partial transfer leaked a file");
}

void managed_scan_input_contract(DuckDBExecutor &executor,const std::filesystem::path &directory) {
    const auto file=directory/"managed-scan-keys.parquet";
    executor.query("COPY (SELECT 42::BIGINT k) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    std::ifstream source(file,std::ios::binary);
    const std::string bytes((std::istreambuf_iterator<char>(source)),{});
    const auto proof=fingerprint_local_file(file);
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",directory/"managed-scan-source");
    producer.publish_buffer("keys",std::make_shared<MemoryManagedBuffer>(bytes),proof.sha256);producer.start();
    const StorageSchema schema{{1,"k",{StorageTypeId::BigInt},false}};
    const TableDefinition table({file},logical_scalar_schema(schema));
    RemoteTask task;task.spec.identity={"managed-scan",2,0,0};
    task.spec.native_fragment=test::fixed_task_fragment(test::scan_query_fixture("probe",table),{{"probe",table}});
    ScanKeyDomain domain;domain.target_port=task.spec.native_fragment->sources.front().port;domain.schema=schema;
    domain.blocks.push_back({{"managed-scan",1,0,0},producer.incarnation(),0,0,
        {producer.endpoint(),"keys",proof.bytes,{},{},InputOrigin::ExchangeOutput},proof.sha256});
    task.scan_keys={domain};
    auto memory=std::make_shared<worker_detail::ShuffleInputStore>(0,"managed-scan-input");
    auto runtime=std::make_shared<worker_detail::ShuffleTaskInputs>(memory);
    BroadcastInputCache cache(directory/"managed-scan-cache",0);ShuffleReadBudget budget(1024);
    worker_detail::prepare_optional_scan_inputs(task,cache,budget,runtime,[]{},{},
        [&](const auto &request,const auto &check){return borrow_local_shuffle_input(producer,request,check);});
    require(runtime->scan_keys.size()==1 && runtime->scan_keys.front().locations.size()==1,
        "managed local scan key preparation was silently skipped");
    auto adapter=worker_detail::shuffle_input_file_system(memory);
    auto handle=adapter->OpenFile(runtime->scan_keys.front().locations.front(),duckdb::FileFlags::FILE_FLAGS_READ);
    char magic[4];handle->Read(magic,4,0);
    require(std::string(magic,4)=="PAR1" && !producer.erase_artifacts("keys"),
        "optional scan wrapper lost its managed read adapter or artifact lease");
    handle.reset();runtime.reset();
    require(cache.release_query("managed-scan") && producer.erase_artifacts("keys"),
        "managed scan input did not drain its original local reader");
    producer.stop();producer.join();
}

void shuffle_contract(const std::filesystem::path &directory) {
    using namespace lemo;
    namespace fs = std::filesystem;
    const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
    DuckDBExecutor executor(instance);
    managed_scan_input_contract(executor,directory);
    broadcast_object_contract(directory);
    reader_contract(directory);
    asynchronous_query_close_contract(executor,directory);
    normal_shuffle_digest_contract(executor,directory);

}

}
