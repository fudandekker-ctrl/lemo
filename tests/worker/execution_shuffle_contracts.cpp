#include "execution_fixture.hpp"

namespace cspark::test::worker_contracts {
void normal_shuffle_digest_contract(cspark::DuckDBExecutor &executor,const std::filesystem::path &directory) {
    using namespace cspark;
    const auto selected=directory/"shuffle-selected.parquet",corrupt=directory/"shuffle-same-size.parquet";
    executor.query("COPY (SELECT 1::BIGINT k) TO "+sql_string(selected.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    executor.query("COPY (SELECT 2::BIGINT k) TO "+sql_string(corrupt.string())+" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED)");
    const auto proof=fingerprint_local_file(selected),changed=fingerprint_local_file(corrupt);
    require(proof.bytes==changed.bytes && proof.sha256!=changed.sha256,"same-length Shuffle corruption fixture invalid");
    NetworkServer producer({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-producer");
    producer.publish("selected-block",corrupt);producer.start();
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",directory/"shuffle-consumer");worker.start();
    const Schema schema{{1,"k",{},true}};
    const TableDefinition source({selected},schema);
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
            require(status.state=="fetch_failed" && status.failed_input==0 && !status.result &&
                status.detail.find("digest differs from selected output")!=std::string::npos,
                "ordinary Shuffle accepted same-length corrupt data or lost FetchFailed identity");break;
        }
        require(std::chrono::steady_clock::now()<deadline,"Shuffle digest failure did not finish");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    auto missing=task;missing.spec.identity.attempt_id=1;missing.input_sha256.clear();bool rejected=false;
    try {client.submit(worker.incarnation(),missing);}catch(const std::exception &){rejected=true;}
    require(rejected,"typed Exchange submission accepted a missing digest");
    while(!client.close_query(worker.incarnation(),task.spec.identity.query_id)) {
        require(std::chrono::steady_clock::now()<deadline,"failed Shuffle input cleanup did not drain");std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}
void reader_contract(const std::filesystem::path &directory) {
    using namespace cspark;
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
    const auto output=directory/"reader-fallback";
    reader.fetch(7,file,output,[]{});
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
            auto lease=reader.fetch(41,mirrored,destination,check,&lengths,fingerprint_local_file(source).sha256);
            require(bool(lease) && fingerprint_local_file(destination).sha256==fingerprint_local_file(source).sha256,
                "wrong-length primary did not recover from its intact mirror");
        }
        auto broken=file;broken.key="short";broken.fallback_key="long";bool length_rejected=false;
        const auto destination=directory/"both-wrong-length";
        try {reader.fetch(42,broken,destination,check,&lengths);}
        catch(const ShuffleFetchFailure &failure){length_rejected=failure.input==42;}
        require(length_rejected && !std::filesystem::exists(destination) && !std::filesystem::exists(destination.string()+".download"),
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
        auto lease=reader.fetch(31,mirrored,directory/"verified-mirror",[]{},&single_owner,expected);
        require(fingerprint_local_file(directory/"verified-mirror").sha256==expected,"corrupt primary bypassed mirror verification");
        lease.reset();
        std::vector<ShuffleReadRequest> verified{{31,mirrored,directory/"verified-batch",expected}};
        unsigned successes=0;
        reader.fetch_many(verified,single_owner,[]{},[&](uint32_t input,uint64_t,bool ok){require(input==31 && ok,"mirror batch reported primary corruption as final failure");++successes;});
        require(successes==1 && fingerprint_local_file(verified[0].destination).sha256==expected,"verified batch did not recover mirror");
        mirrored.fallback_key="corrupt";bool rejected=false;
        try {reader.fetch(32,mirrored,directory/"both-corrupt",[]{},&single_owner,expected);}
        catch(const ShuffleFetchFailure &failure){rejected=failure.input==32;}
        require(rejected && !std::filesystem::exists(directory/"both-corrupt"),"corrupt copies lost identity or retained invalid input");
        auto released=single_owner.reserve_read(depot.endpoint(),[]{});
        require(bool(released),"failed corrupt mirror retained read quota");
    }
    file.fallback_key="also-missing";bool failed=false;
    try {reader.fetch(7,file,directory/"reader-missing",[]{});}
    catch (const ShuffleFetchFailure &error) {failed=error.input==7;}
    require(failed && !std::filesystem::exists(directory/"reader-missing"),"Reader lost failed input identity");
    failed=false;
    try {reader.fetch(7,file,directory/"reader-cancelled",[]{throw Cancelled();});}
    catch (const Cancelled &) {failed=true;}
    require(failed && !std::filesystem::exists(directory/"reader-cancelled"),"Reader dispatched after cancellation");
    ShuffleReadBudget budget(100, 1);
    {
        NetworkServer mirror({"127.0.0.1",0},"127.0.0.1",directory/"reader-mirror");
        mirror.publish("block",source);mirror.start();
        ShuffleReadBudget owners(100,2,1);
        RemoteFile mirrored{depot.endpoint(),"missing",std::filesystem::file_size(source),mirror.endpoint(),"block",InputOrigin::ExchangeOutput};
        auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        const auto check = [&] {if (std::chrono::steady_clock::now()>deadline) throw std::runtime_error("fallback retained wrong owner quota");};
        auto fetched = reader.fetch(21,mirrored,directory/"owner-fallback",check,&owners);
        require(bool(fetched) && fingerprint_local_file(directory/"owner-fallback").sha256 == fingerprint_local_file(source).sha256,
            "owner fallback changed payload");
        // The successful fallback holds B, so A must be available immediately.
        auto primary = owners.reserve_read(depot.endpoint(),check);
        primary.reset();fetched.reset();
        mirrored.fallback = depot.endpoint();
        deadline = std::chrono::steady_clock::now()+std::chrono::seconds(2);
        auto same_owner = reader.fetch(22,mirrored,directory/"same-owner-fallback",check,&owners);
        require(bool(same_owner),"same-owner fallback did not release primary quota");
    }
    bool cancelled = false;
    std::vector<ShuffleReadRequest> requests;
    file.key = "block"; file.fallback_key.clear();
    for (uint32_t i = 0; i < 6; ++i) requests.push_back({i, file, directory/("prefetch-"+std::to_string(i))});
    std::mutex completion_mutex;
    std::set<uint32_t> completed;
    reader.fetch_many(requests, budget, []{}, [&](uint32_t input, uint64_t, bool succeeded) {
        if (succeeded) { std::lock_guard<std::mutex> lock(completion_mutex); completed.insert(input); }
    });
    require(completed.size() == requests.size(), "prefetch lost a completed logical input");
    file.key = "missing";
    failed = false;
    try { reader.fetch_many({{17, file, directory/"prefetch-missing"}}, budget, []{}, [](uint32_t, uint64_t, bool){}); }
    catch (const ShuffleFetchFailure &error) { failed = error.input == 17; }
    require(failed, "prefetch lost FetchFailed input identity");
    file.key = "block";
    const auto digest = fingerprint_local_file(source).sha256;
    reader.fetch_many({{19, file, directory/"digest-good", digest}}, budget, []{}, [](uint32_t, uint64_t, bool){});
    failed = false; bool accepted = false;
    try {
        reader.fetch_many({{20, file, directory/"digest-bad", std::string(64, 'a')}}, budget, []{},
            [&](uint32_t, uint64_t, bool success) { accepted |= success; });
    } catch (const ShuffleFetchFailure &error) { failed = error.input == 20; }
    require(failed && !accepted, "broadcast digest mismatch was counted as a successful input");
    {
        BroadcastInputCache cache(directory/"broadcast-reuse", file.bytes*2);
        const ShuffleReadRequest request{21, file, {}, digest};
        std::promise<void> entered, waiting, release;
        auto entered_future = entered.get_future(); auto waiting_future = waiting.get_future();
        auto gate = release.get_future().share();
        unsigned first_checks = 0, second_checks = 0;
        auto first = std::async(std::launch::async, [&] {
            return cache.acquire("broadcast-query", request, budget, [&] {
                if (++first_checks == 2) {
                    entered.set_value();
                    if (gate.wait_for(std::chrono::seconds(5)) != std::future_status::ready) throw std::runtime_error("broadcast test gate deadline");
                }
            });
        });
        require(entered_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast leader did not enter");
        auto second = std::async(std::launch::async, [&] {
            return cache.acquire("broadcast-query", request, budget, [&] { if (++second_checks == 2) waiting.set_value(); });
        });
        require(waiting_future.wait_for(std::chrono::seconds(5)) == std::future_status::ready, "broadcast follower did not wait");
        release.set_value();
        auto a = first.get(), b = second.get();
        require(a && b && a->downloaded && !b->downloaded && a->path == b->path, "concurrent broadcast inputs did not share one download");
        const auto shared = a->path;
        require(fingerprint_local_file(shared).sha256 == digest && !cache.release_query("broadcast-query"), "broadcast lease did not protect payload");
        auto other = cache.acquire("another-query", request, budget, []{});
        require(other && other->downloaded && other->path != shared, "broadcast payload crossed query isolation");
        require(!cache.acquire("full-query", request, budget, []{}), "broadcast cache exceeded byte budget");
        a.reset(); b.reset();
        require(cache.release_query("broadcast-query") && !std::filesystem::exists(shared), "broadcast query did not release payload");
        auto after_release = cache.acquire("full-query", request, budget, []{});
        require(after_release && after_release->downloaded, "broadcast release did not return capacity");
        other.reset(); after_release.reset();
        require(cache.release_query("another-query") && cache.release_query("full-query"), "broadcast leases were retained after use");
    }
    {
        const auto cache_root=directory/"broadcast-cleanup-retry";
        const auto saved_root=directory/"broadcast-cleanup-saved";
        BroadcastInputCache cache(cache_root,file.bytes);
        const ShuffleReadRequest request{22,file,{},digest};
        unsigned checks=0;
        bool cancelled=false;
        try {
            cache.acquire("failed-cache-query",request,budget,[&] {
                if(++checks==2) {
                    // The entry exists now. Block its deletion independently of
                    // user privileges, then restore access for maintenance.
                    std::filesystem::rename(cache_root,saved_root);
                    std::filesystem::create_symlink(cache_root.filename(),cache_root);
                    throw Cancelled();
                }
            });
        } catch(const Cancelled &) {cancelled=true;}
        require(cancelled && !cache.reap_failed(),"failed cache deletion lost its retry owner");
        require(!cache.acquire("other-cache-query",request,budget,[]{}),
            "failed cache deletion prematurely returned capacity");
        std::filesystem::remove(cache_root);
        std::filesystem::rename(saved_root,cache_root);
        require(cache.reap_failed(),"failed cache load did not reclaim after deletion recovered");
        auto recovered=cache.acquire("other-cache-query",request,budget,[]{});
        require(bool(recovered),"cache cleanup retry did not return capacity");
        const auto payload=recovered->path;
        require(cache.reap_failed() && std::filesystem::exists(payload),"failed-load sweep deleted valid cache data");
        recovered.reset();
        require(cache.release_query("other-cache-query"),"recovered cache retained its lease");
    }
    const auto large = directory/"large-transfer";
    { std::ofstream output(large); output << std::string(200000, 'x'); }
    depot.publish("large-block", large);
    {
        const auto destination = directory/"hash-cancelled-transfer";
        RemoteFile hashed = file; hashed.key = "large-block"; hashed.bytes = 200000;
        unsigned validation_checks = 0;
        bool hash_cancelled = false, success_reported = false;
        try {
            reader.fetch_many({{23, hashed, destination, fingerprint_local_file(large).sha256}}, budget, [&] {
                if (std::filesystem::exists(destination) && ++validation_checks == 4) throw Cancelled();
            }, [&](uint32_t, uint64_t, bool success) { success_reported |= success; });
        } catch (const Cancelled &) { hash_cancelled = true; }
        require(hash_cancelled && !success_reported && validation_checks == 4,
            "Shuffle checksum ignored mid-stream cancellation or reported success");
        // fetch_many has joined and unwound the successful download's lease.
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
        !std::filesystem::exists(interrupted.string()+".download"), "cancelled partial transfer leaked a file");
}
class TimingReply final : public cspark::wire::Worker::CallbackService {
    cspark::NetworkServer &server_;
public:
    cspark::wire::WorkerTimings value;
    explicit TimingReply(cspark::NetworkServer &server) : server_(server) { server_.add_service(this); }
    ~TimingReply() { server_.stop(); server_.join(); }
    grpc::ServerUnaryReactor *Timings(grpc::CallbackServerContext *context,
        const cspark::wire::Empty *, cspark::wire::WorkerTimings *reply) override {
        return server_.dispatch(context,[this,reply] { *reply=value; });
    }
};
void shuffle_contract(const std::filesystem::path &directory) {
    using namespace cspark;
    namespace fs = std::filesystem;
    const auto instance=std::make_shared<DuckDBInstance>((directory / "spill").string(),ExecutorResources{});
    DuckDBExecutor executor(instance);
    reader_contract(directory);
    normal_shuffle_digest_contract(executor,directory);
        // Current typed Worker RPC: parallel classified sums may exceed wall
        // time, but remain bounded by the production client's four-reader limit.
        for (unsigned scenario=0;scenario<4;++scenario) {
            NetworkServer timings({"127.0.0.1",0},"127.0.0.1",directory/("timings-"+std::to_string(scenario)));
            TimingReply reply(timings);
            reply.value.set_completed_attempts(1); reply.value.set_total_ns(10);
            reply.value.set_input_fetch_ns(2); reply.value.set_task_execute_ns(8);
            reply.value.set_source_fetch_ns(scenario==1 ? 41 : 30);
            if(scenario==2)reply.value.set_publication_ns(1);
            if(scenario==3)reply.value.set_unknown_fetch_ns(11);
            timings.start();bool accepted=false;
            try { NetworkClient(timings.endpoint()).timings(); accepted=true; } catch(const std::exception &) {}
            require(accepted==(scenario==0),"parallel fetch timing bounds validation");
        }
}

}
